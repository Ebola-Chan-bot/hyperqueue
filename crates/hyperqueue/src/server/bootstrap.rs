use std::fs::{File, OpenOptions};
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Context, anyhow};
use bincode::Options;
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::LocalSet;

use crate::HQ_VERSION;
use crate::client::globalsettings::GlobalSettings;
use crate::common::error::HqError;
use crate::common::serverdir::{
    ConnectAccessRecordPart, FullAccessRecord, SYMLINK_PATH, ServerDir, default_server_directory,
};
use crate::server::Senders;
use crate::server::autoalloc::{QueueId, create_autoalloc_service};
use crate::server::autoclean::{auto_forget_process, journal_prune_process};
use crate::server::event::journal::JournalWriter;
use crate::server::event::journal::start_event_streaming;
use crate::server::event::streamer::EventStreamer;
use crate::server::restore::StateRestorer;
use crate::server::state::StateRef;
use crate::server::tako_events::UpstreamEventProcessor;
use crate::transfer::connection::ClientSession;
use crate::transfer::messages::ServerInfo;
use chrono::Utc;
use orion::kdf::SecretKey;
use rand::RngExt;
use rand::distr::Alphanumeric;
use std::time::Duration;
use tako::control::调度交接;
use tako::{Set, WorkerId};

enum ServerStatus {
    Offline,
    Online,
}

pub struct ServerConfig {
    pub client_host: String,
    pub worker_host: String,
    pub idle_timeout: Option<Duration>,
    pub 暂停派发: bool,
    pub 计划交接: bool,
    pub client_port: Option<u16>,
    pub worker_port: Option<u16>,
    pub journal_path: Option<PathBuf>,
    pub journal_flush_period: Duration,
    pub journal_prune_period: Option<Duration>,
    pub worker_secret_key: Option<Arc<SecretKey>>,
    pub client_secret_key: Option<Arc<SecretKey>>,
    pub server_uid: Option<String>,
    /// See `tako::server::SchedulerConfig::mip_time_limit`.
    pub scheduler_mip_time_limit: Duration,
    /// Completed jobs older than this duration are automatically forgotten.
    pub auto_forget: Option<Duration>,
}

/// This function initializes the HQ server.
///
/// It takes a path to a directory and tries to find metadata of a running HQ server either directly
/// inside the directory or in a path linked to by a symlink named [`SYMLINK_PATH`].
///
/// If no metadata is found or the metadata links to a server that seems to be offline, a new
/// server will be started.
///
/// If an already running server is found, an error will be returned.
pub async fn init_hq_server(
    gsettings: &GlobalSettings,
    server_cfg: ServerConfig,
) -> anyhow::Result<()> {
    match get_server_status(gsettings.server_directory()).await {
        Err(_) | Ok(ServerStatus::Offline) => {
            log::info!("No online server found, starting a new server");
            #[cfg(all(feature = "microlp", not(feature = "highs")))]
            log::warn!(
                "HyperQueue was compiled with the microlp solver, \
                which may have an impact on scheduling performance"
            );
            start_server(gsettings, server_cfg).await
        }
        Ok(ServerStatus::Online) => anyhow::bail!(
            "Server at {0} is already online, please stop it first using \
            `hq server stop --server-dir {0}`",
            gsettings.server_directory().display()
        ),
    }
}

pub async fn get_client_session(server_directory: &Path) -> anyhow::Result<ClientSession> {
    let default_home = default_server_directory();
    let sd = ServerDir::open(server_directory).context("Invalid server directory")?;
    let server_dir_msg = if default_home != server_directory {
        format!(" --server-dir {}", server_directory.to_str().unwrap())
    } else {
        String::new()
    };
    let access_record_r = sd.read_client_access_record();

    if let Err(HqError::VersionError(msg)) = access_record_r {
        anyhow::bail!(msg);
    }
    let access_record = access_record_r.with_context(|| {
        format!(
            "No running instance of HQ found at {:?}.\n\
            Try to start the server: `hq server start{}` or use a different server directory.",
            sd.directory(),
            server_dir_msg,
        )
    })?;

    let session = ClientSession::connect_to_server(&access_record)
        .await
        .with_context(|| {
            format!(
                "Access token found but HQ server {}:{} is unreachable.\n\
                Try to (re)start the server using `hq server start{}`",
                access_record.client.host, access_record.client.port, server_dir_msg,
            )
        })?;

    Ok(session)
}

async fn get_server_status(server_directory: &Path) -> crate::Result<ServerStatus> {
    let record = ServerDir::open(server_directory).and_then(|sd| sd.read_client_access_record())?;

    if ClientSession::connect_to_server(&record).await.is_err() {
        return Ok(ServerStatus::Offline);
    }

    Ok(ServerStatus::Online)
}

pub fn generate_server_uid() -> String {
    rand::rng()
        .sample_iter(&Alphanumeric)
        .take(6)
        .map(char::from)
        .collect()
}

pub async fn initialize_server(
    gsettings: &GlobalSettings,
    mut server_cfg: ServerConfig,
    worker_id_initial_value: WorkerId,
    queue_id_initial_value: QueueId,
    truncate_log: Option<u64>,
) -> anyhow::Result<(
    impl Future<Output = anyhow::Result<()>> + use<>,
    Arc<Notify>,
    StateRef,
    Senders,
)> {
    let server_directory = gsettings.server_directory();
    let 交接账本 = if server_cfg.计划交接 {
        anyhow::ensure!(server_cfg.worker_secret_key.is_some() && server_cfg.client_secret_key.is_some(), "计划交接要求客户端和工作者都启用认证");
        Some(server_cfg.journal_path.clone().context("计划交接必须启用 journal")?)
    } else {
        None
    };

    let client_listener = TcpListener::bind(SocketAddr::new(
        Ipv4Addr::UNSPECIFIED.into(),
        server_cfg.client_port.unwrap_or(0),
    ))
    .await
    .with_context(|| "Cannot create HQ server socket".to_string())?;
    let client_port = client_listener.local_addr()?.port();

    let worker_listen_address = SocketAddr::new(
        Ipv4Addr::UNSPECIFIED.into(),
        server_cfg.worker_port.unwrap_or(0),
    );
    log::debug!("Waiting for workers on {worker_listen_address:?}");
    let worker_listener = TcpListener::bind(worker_listen_address).await?;

    let server_uid = server_cfg
        .server_uid
        .take()
        .unwrap_or_else(generate_server_uid);
    let worker_key = server_cfg.worker_secret_key.take();
    let client_key = server_cfg.client_secret_key.take();

    if worker_key.is_none() {
        log::warn!("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!");
        log::warn!("Server is started with unprotected worker connections");
        log::warn!("Anyone can connect as a worker");
        log::warn!("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!");
    }

    if client_key.is_none() {
        log::warn!("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!");
        log::warn!("Server is started with unprotected client connections");
        log::warn!("Anyone can connect as a client");
        log::warn!("!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!");
    }

    let state_ref = StateRef::new(ServerInfo {
        version: HQ_VERSION.to_string(),
        server_uid: server_uid.clone(),
        client_host: server_cfg.client_host.clone(),
        worker_host: server_cfg.worker_host.clone(),
        client_port,
        worker_port: 0, // Will be set later
        pid: std::process::id(),
        start_date: Utc::now(),
        journal_path: server_cfg.journal_path.clone(),
    });

    let (events, event_stream_fut) = prepare_event_management(&server_cfg, truncate_log).await?;

    let msd = Duration::from_millis(20);
    let (server_ref, comm_fut) = tako::server::server_start(
        worker_listener,
        worker_key.clone(),
        msd,
        false,
        server_cfg.idle_timeout,
        None,
        state_ref.get().server_info().server_uid.clone(),
        worker_id_initial_value,
        tako::server::SchedulerConfig {
            mip_time_limit: server_cfg.scheduler_mip_time_limit,
            ..Default::default()
        },
    )?;
    if server_cfg.暂停派发 {
        server_ref.设置派发暂停(true);
    }
    if server_cfg.journal_path.is_none() {
        server_ref.启用工作者重连();
    }
    if 交接账本.is_some() {
        server_ref.启用计划交接();
    }
    let (autoalloc_service, autoalloc_process) =
        create_autoalloc_service(server_ref.clone(), queue_id_initial_value, events.clone());

    let worker_port = server_ref.get_worker_listen_port();
    state_ref.get_mut().set_worker_port(worker_port);

    let record = FullAccessRecord::new(
        ConnectAccessRecordPart {
            host: server_cfg.client_host,
            port: client_port,
            secret_key: client_key.clone(),
        },
        ConnectAccessRecordPart {
            host: server_cfg.worker_host,
            port: worker_port,
            secret_key: worker_key.clone(),
        },
        server_uid.clone(),
    );

    let server_dir = ServerDir::create(server_directory, &record)?;

    gsettings
        .printer()
        .print_server_info(Some(server_directory), state_ref.get().server_info());

    let end_flag = Arc::new(Notify::new());
    let end_flag_check = end_flag.clone();
    let end_flag_ret = end_flag.clone();

    let stop_check = async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                log::info!("Received SIGINT, attempting to stop");
            }
            _ = end_flag_check.notified() => {
                log::info!("Received Stop command from client");
            }
        };
        log::info!("Stopping server");
    };

    let key = client_key;
    let state_ref2 = state_ref.clone();

    let senders = Senders {
        server_control: server_ref.clone(),
        events,
        autoalloc: autoalloc_service.clone(),
    };

    server_ref.set_client_events(Box::new(UpstreamEventProcessor::new(
        state_ref.clone(),
        senders.clone(),
    )));

    let auto_forget_fut: Pin<Box<dyn Future<Output = ()>>> = match server_cfg.auto_forget {
        Some(max_age) => Box::pin(auto_forget_process(
            state_ref.clone(),
            senders.clone(),
            max_age,
        )),
        None => Box::pin(futures::future::pending()),
    };
    let journal_prune_fut: Pin<Box<dyn Future<Output = ()>>> = match server_cfg.journal_prune_period
    {
        Some(period) => Box::pin(journal_prune_process(
            state_ref.clone(),
            senders.clone(),
            period,
            server_cfg.auto_forget.is_some(),
        )),
        None => Box::pin(futures::future::pending()),
    };

    let senders2 = senders.clone();
    let fut = async move {
        tokio::pin! {
            let autoalloc_process = autoalloc_process;
        };
        let events = senders.events.clone();
        events.on_server_start(&server_uid);

        let result: anyhow::Result<()> = tokio::select! {
            _ = stop_check => {
                Ok(())
            }
            _ = crate::server::client::handle_client_connections(
                state_ref,
                &senders,
                server_dir,
                client_listener,
                end_flag,
                key
            ) => { Ok(()) }
            _ = &mut autoalloc_process => { Ok(()) }
            _ = auto_forget_fut => { Ok(()) }
            _ = journal_prune_fut => { Ok(()) }
            r = comm_fut => { r.map_err(|e| e.into()) }
        };

        log::debug!("Shutting down auto allocation");
        autoalloc_service.quit_service();
        autoalloc_process.await;

        log::debug!("Shutting down event streaming");

        events.on_server_stop();
        event_stream_fut.await?;
        result?;
        if let Some(账本) = 交接账本 {
            let 保存 = 交接记录 { 账本摘要: 账本摘要(&账本)?, 调度: senders.server_control.导出交接() };
            写入交接记录(&账本, Some(保存))?;
            log::info!("计划交接记录已持久化");
        }
        Ok(())
    };
    Ok((fut, end_flag_ret, state_ref2, senders2))
}

async fn prepare_event_management(
    server_cfg: &ServerConfig,
    truncate_log: Option<u64>,
) -> anyhow::Result<(EventStreamer, Pin<Box<dyn Future<Output = anyhow::Result<()>>>>)> {
    Ok(if let Some(ref log_path) = server_cfg.journal_path {
        let writer = JournalWriter::create_or_append(log_path, truncate_log).map_err(|error| {
            anyhow!(
                "Cannot create event log file at `{}`: {error:?}",
                log_path.display()
            )
        })?;

        let (tx, stream_fut) =
            start_event_streaming(writer, log_path, server_cfg.journal_flush_period);
        (EventStreamer::new(Some(tx)), Box::pin(stream_fut))
    } else {
        (
            EventStreamer::new(None),
            Box::pin(futures::future::ready(Ok(()))),
        )
    })
}

#[derive(Serialize, Deserialize)]
struct 交接记录 {
    账本摘要: Vec<u8>,
    调度: 调度交接,
}

const 交接版本: u32 = 1;

fn 交接编码() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(1 << 30)
}

fn 账本摘要(路径: &Path) -> anyhow::Result<Vec<u8>> {
    let 文件 = File::open(路径).context("无法打开交接账本")?;
    let 摘要 = orion::hash::digest_from_reader(文件).map_err(|_| anyhow!("无法读取交接账本摘要"))?;
    Ok(摘要.as_ref().to_vec())
}

fn 读取交接记录(账本: &Path, 启用: bool) -> anyhow::Result<Option<调度交接>> {
    let 路径 = 账本.with_added_extension("handoff");
    let 文件 = match OpenOptions::new().read(true).custom_flags(nix::libc::O_NOFOLLOW).open(&路径) {
        Ok(文件) => 文件,
        Err(错误) if 错误.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(错误) => return Err(错误).context("无法打开交接记录"),
    };
    anyhow::ensure!(启用, "存在计划交接记录，必须通过 --handoff 启动；拒绝普通重排");
    let 属性 = 文件.metadata()?;
    anyhow::ensure!(属性.is_file() && 属性.nlink() == 1 && 属性.mode() & 0o077 == 0, "交接记录必须是私有的普通文件");
    let mut 输入 = std::io::BufReader::new(文件);
    let 版本: u32 = 交接编码().deserialize_from(&mut 输入).context("无法读取交接版本")?;
    anyhow::ensure!(版本 == 交接版本, "不支持此交接记录版本");
    let 记录: Option<交接记录> = 交接编码().deserialize_from(输入).context("无法读取交接记录")?;
    let 记录 = 记录.context("上一次服务未完成计划交接，拒绝重派可能仍在运行的任务")?;
    anyhow::ensure!(记录.账本摘要 == 账本摘要(账本)?, "交接记录与 journal 不匹配；拒绝恢复派发");
    Ok(Some(记录.调度))
}

fn 写入交接记录(账本: &Path, 内容: Option<交接记录>) -> anyhow::Result<()> {
    let 父目录 = 账本.parent().filter(|目录| !目录.as_os_str().is_empty()).unwrap_or(Path::new("."));
    let mut 临时 = tempfile::NamedTempFile::new_in(父目录).context("无法创建交接记录")?;
    交接编码().serialize_into(临时.as_file_mut(), &交接版本)?;
    交接编码().serialize_into(临时.as_file_mut(), &内容)?;
    临时.as_file().sync_all()?;
    临时.persist(账本.with_added_extension("handoff")).context("无法发布交接记录")?;
    File::open(父目录)?.sync_all()?;
    Ok(())
}

fn 独占账本(路径: &Path) -> anyhow::Result<File> {
    match std::fs::symlink_metadata(路径) {
        Ok(属性) if 属性.is_file() && 属性.nlink() == 1 => {}
        Err(错误) if 错误.kind() == std::io::ErrorKind::NotFound => {}
        Ok(_) => anyhow::bail!("HQ 账本必须是无链接的普通文件：{}", 路径.display()),
        Err(错误) => return Err(错误).context("无法检查 HQ 账本文件"),
    }
    let 锁路径 = 路径.with_added_extension("lock");
    let 锁 = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&锁路径)
        .with_context(|| format!("无法打开 HQ 账本锁：{}", 锁路径.display()))?;
    锁.try_lock()
        .with_context(|| format!("无法独占 HQ 账本：{}", 路径.display()))?;
    Ok(锁)
}

async fn start_server(
    gsettings: &GlobalSettings,
    mut server_cfg: ServerConfig,
) -> anyhow::Result<()> {
    let _账本锁 = server_cfg.journal_path.as_deref().map(独占账本).transpose()?;
    let 交接 = server_cfg.journal_path.as_deref().map(|账本| 读取交接记录(账本, server_cfg.计划交接)).transpose()?.flatten();
    let 交接账本 = server_cfg.journal_path.clone().filter(|_| server_cfg.计划交接);
    let restorer = if server_cfg.journal_path.as_ref().is_some_and(|p| p.exists()) {
        log::info!("Loading journal ...");
        let mut restorer = StateRestorer::default();
        restorer.load_event_file(server_cfg.journal_path.as_ref().unwrap())?;
        if server_cfg.计划交接 {
            anyhow::ensure!(!restorer.有自动扩容队列(), "计划交接暂不支持 HQ 原生 autoalloc 队列");
            anyhow::ensure!(交接.is_some() || !restorer.有运行任务(), "旧账本有未确认的运行任务，必须先收尾，不能直接启用计划交接");
        }
        if restorer.truncate_size().is_some() {
            log::warn!(
                "Journal contains not fully written data; they will be removed from the log"
            );
        }
        let server_uid = restorer.take_server_uid();
        if !server_uid.is_empty() {
            server_cfg.server_uid = Some(server_uid)
        }
        Some(restorer)
    } else {
        None
    };
    if 交接.is_some() {
        server_cfg.暂停派发 = true;
    }

    let (fut, _, state_ref, senders) = initialize_server(
        gsettings,
        server_cfg,
        restorer
            .as_ref()
            .map(|r| r.worker_id_counter())
            .unwrap_or(WorkerId::new(0)),
        restorer.as_ref().map(|r| r.queue_id_counter()).unwrap_or(1),
        restorer.as_ref().and_then(|r| r.truncate_size()),
    )
    .await?;
    let mut 已核实 = Set::default();
    if let Some(交接) = &交接 {
        交接.预装资源(&senders.server_control)?;
    }
    let new_tasks_and_queues = if let Some(restorer) = restorer {
        let mut state = state_ref.get_mut();
        let ra = &senders.server_control;
        state.restore_state(&restorer);
        Some(restorer.restore_jobs_and_queues(&mut state, ra, 交接.as_ref(), &mut 已核实)?)
    } else {
        None
    };
    let local_set = LocalSet::new();

    if let Some((new_tasks, new_queues)) = new_tasks_and_queues {
        for new in new_tasks {
            senders.server_control.add_new_tasks(new)?;
        }
        let server_dir = gsettings.server_directory().to_path_buf();
        local_set.spawn_local(async move {
            for queue in new_queues {
                // A queue can fail to restore e.g. when its backend is not available in this
                // build or its configuration (such as a required environment variable) is
                // missing after the restart. Skip it (it is removed from the journal) and keep
                // restoring the rest.
                let queue_id = queue.queue_id;
                if let Err(error) = senders
                    .autoalloc
                    .add_queue(
                        &server_dir,
                        *queue.params,
                        Some(queue_id),
                        queue.worker_resources,
                    )
                    .await
                {
                    log::error!(
                        "Could not restore allocation queue {queue_id} from the journal: {error:#}. The queue was removed, and allocations that it has already submitted are no longer managed by HyperQueue; you can re-create the queue with `hq alloc add`."
                    );
                }
            }
            log::debug!("Restoration of old queues is completed");
            log::info!("State restoration completed");
        });
    };
    if let Some(交接) = 交接 {
        {
            let mut state = state_ref.get_mut();
            for (编号, 配置, 排空) in 交接.工作者配置() {
                let mut 节点 = crate::server::worker::Worker::new(编号, 配置.clone());
                节点.set_drain(排空, Utc::now());
                state.add_worker(节点);
            }
        }
        交接.恢复(&senders.server_control, &已核实)?;
    }
    if let Some(账本) = 交接账本 {
        写入交接记录(&账本, None)?;
    }
    local_set.run_until(fut).await?;

    // Delete symlink to mark that the server is no longer active
    std::fs::remove_file(gsettings.server_directory().join(SYMLINK_PATH)).ok();

    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::common::serverdir::{
        ConnectAccessRecordPart, FullAccessRecord, SYMLINK_PATH, ServerDir, store_access_record,
    };
    use crate::server::bootstrap::get_server_status;

    use super::ServerStatus;
    use crate::client::server::client_stop_server;
    use crate::tests::server::run_hq_test;
    use crate::transfer::auth::generate_key;
    use std::sync::Arc;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_status_empty_directory() {
        let tmp_dir = TempDir::with_prefix("foo").unwrap();
        assert!(get_server_status(&tmp_dir.keep()).await.is_err());
    }

    #[tokio::test]
    async fn test_status_directory_with_access_file() {
        let tmp_dir = TempDir::with_prefix("foo").unwrap();
        let tmp_path = tmp_dir.keep();
        let server_dir = ServerDir::open(&tmp_path).unwrap();
        let record = FullAccessRecord::new(
            ConnectAccessRecordPart {
                host: "foo".into(),
                port: 42,
                secret_key: Some(Arc::new(generate_key())),
            },
            ConnectAccessRecordPart {
                host: "bar".into(),
                port: 42,
                secret_key: Some(Arc::new(generate_key())),
            },
            "testHQ".into(),
        );
        store_access_record(&record, server_dir.access_filename()).unwrap();

        let res = get_server_status(&tmp_path).await.unwrap();
        assert!(matches!(res, ServerStatus::Offline));
    }

    #[tokio::test]
    async fn test_status_directory_with_symlink() {
        let tmp_dir = TempDir::with_prefix("foo").unwrap().keep();
        let actual_dir = tmp_dir.join("server-dir");
        std::fs::create_dir(&actual_dir).unwrap();
        std::os::unix::fs::symlink(&actual_dir, tmp_dir.join(SYMLINK_PATH)).unwrap();

        let server_dir = ServerDir::open(&actual_dir).unwrap();
        let record = FullAccessRecord::new(
            ConnectAccessRecordPart {
                host: "foo".into(),
                port: 42,
                secret_key: Some(Arc::new(generate_key())),
            },
            ConnectAccessRecordPart {
                host: "bar".into(),
                port: 42,
                secret_key: Some(Arc::new(generate_key())),
            },
            "testHQ".into(),
        );
        store_access_record(&record, server_dir.access_filename()).unwrap();

        let res = get_server_status(&tmp_dir).await.unwrap();
        assert!(matches!(res, ServerStatus::Offline));
    }

    #[tokio::test]
    async fn test_start_stop() {
        run_hq_test(|mut server| async move {
            server.do_not_notify();
            let mut session = server.client().await;
            client_stop_server(session.connection()).await?;
            Ok(server)
        })
        .await;
    }

    // Just a no-op test to check that the notify logic works.
    #[tokio::test]
    async fn test_stop_on_end_condition() {
        run_hq_test(|server| async move { Ok(server) }).await;
    }
}
