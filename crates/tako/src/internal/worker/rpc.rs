use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::{SinkExt, Stream, StreamExt};
use orion::aead::SecretKey;
use orion::aead::streaming::StreamOpener;
use orion::util::secure_rand_bytes;
use serde::de::DeserializeOwned;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio::time::timeout;
use tokio::time::{MissedTickBehavior, sleep};

use crate::WorkerId;
use crate::comm::{ConnectionRegistration, RegisterWorker};
use crate::hwstats::{WorkerHwState, WorkerHwStateMessage};
use crate::internal::common::WrappedRcRefCell;
use crate::internal::common::resources::Allocation;
use crate::internal::common::resources::map::ResourceIdMap;
use crate::internal::messages::worker::{
    FromWorkerMessage, RetractResponseMsg, TaskResourceAllocation, TaskUpdates, ToWorkerMessage,
    WorkerOverview, WorkerRegistrationResponse, WorkerStopReason, WorkerTaskUpdate,
};
use crate::internal::server::rpc::ConnectionDescriptor;
use crate::internal::transfer::auth::{
    do_authentication, forward_queue_to_sealed_sink, open_message, seal_message, serialize,
};
use crate::internal::transfer::transport::make_protocol_builder;
use crate::internal::worker::comm::WorkerComm;
use crate::internal::worker::configuration::{
    ServerLostPolicy, WorkerConfiguration, sync_worker_configuration,
};
use crate::internal::worker::hwmonitor::HwSampler;
use crate::internal::worker::localcomm::handle_local_comm;
use crate::internal::worker::reactor::compute_tasks;
use crate::internal::worker::state::{WorkerState, WorkerStateRef};
use crate::launcher::TaskLauncher;
use futures::future::Either;
use tokio::sync::Notify;

async fn start_listener() -> crate::Result<(TcpListener, u16)> {
    let address = SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 0);
    let listener = TcpListener::bind(address).await?;
    let port = listener.local_addr()?.port();
    log::info!("Listening on port {port}");
    Ok((listener, port))
}

async fn connect_to_server(addresses: &[SocketAddr]) -> crate::Result<(TcpStream, SocketAddr)> {
    log::info!("Connecting to server (candidate addresses = {addresses:?})");

    let max_attempts = 20;
    for _ in 0..max_attempts {
        match TcpStream::connect(addresses).await {
            Ok(stream) => {
                let address = stream.peer_addr()?;
                log::debug!("Connected to server at {address:?}");
                return Ok((stream, address));
            }
            Err(e) => {
                log::error!("Could not connect to server, error: {e}");
                sleep(Duration::from_secs(2)).await;
            }
        }
    }
    Result::Err(crate::Error::GenericError(
        "Server could not be connected".into(),
    ))
}

pub async fn connect_to_server_and_authenticate(
    server_addresses: &[SocketAddr],
    secret_key: Option<Arc<SecretKey>>,
) -> crate::Result<ConnectionDescriptor> {
    let (stream, address) = connect_to_server(server_addresses).await?;
    认证工作者连接(stream, address, secret_key).await
}

async fn 认证工作者连接(stream: TcpStream, address: SocketAddr, secret_key: Option<Arc<SecretKey>>) -> crate::Result<ConnectionDescriptor> {
    if secret_key.is_none() {
        log::warn!("No worker key: Unauthenticated and unencrypted connection to server");
    }
    let (mut writer, mut reader) = make_protocol_builder().new_framed(stream).split();
    let (sealer, opener) =
        do_authentication(0, "worker", "server", secret_key, &mut writer, &mut reader).await?;
    Ok(ConnectionDescriptor {
        address,
        receiver: reader,
        sender: writer,
        sealer,
        opener,
    })
}

// A busy server (e.g. mid scheduler solve on its single-threaded executor, or
// handling a burst of other workers registering) may not poll a new worker's
// connection in time for any single attempt at the auth handshake or the
// registration round-trip below to complete within their own timeouts. Unlike
// connect_to_server's raw TCP connect (already retried), neither of those had any
// retry at all: one slow attempt used to kill the worker process outright, which
// on an autoalloc-managed SLURM pilot means the whole allocation is wasted, not
// just a delayed worker. Retried here, not by raising the handshake's own
// timeouts, since there is no fixed stall duration to size a bigger timeout
// against.
const REGISTRATION_MAX_ATTEMPTS: u32 = 8;
const REGISTRATION_RETRY_DELAY: Duration = Duration::from_secs(10);

async fn connect_and_register<回复: DeserializeOwned>(
    scheduler_addresses: &[SocketAddr],
    secret_key: Option<Arc<SecretKey>>,
    message: &ConnectionRegistration,
) -> crate::Result<(ConnectionDescriptor, 回复)> {
    let 连接 = if matches!(message, ConnectionRegistration::重连工作者 { .. }) {
        let 流 = timeout(Duration::from_secs(3), TcpStream::connect(scheduler_addresses)).await.map_err(|_| "连接当前 HQ 入口超时")??;
        let 地址 = 流.peer_addr()?;
        认证工作者连接(流, 地址, secret_key).await?
    } else {
        connect_to_server_and_authenticate(scheduler_addresses, secret_key).await?
    };
    let ConnectionDescriptor {
        address,
        mut sender,
        mut receiver,
        mut opener,
        mut sealer,
    } = 连接;

    let data = serialize(message)?.into();
    sender.send(seal_message(&mut sealer, data)).await?;

    let response = timeout(Duration::from_secs(15), receiver.next())
        .await
        .map_err(|_| {
            crate::Error::GenericError("Did not receive worker registration response".into())
        })?
        .ok_or_else(|| {
            crate::Error::GenericError(
                "Connection closed without receiving registration response".into(),
            )
        })??;
    let response = open_message(&mut opener, &response)?;

    Ok((
        ConnectionDescriptor {
            address,
            sender,
            receiver,
            opener,
            sealer,
        },
        response,
    ))
}

async fn connect_and_register_with_retry(
    scheduler_addresses: &[SocketAddr],
    secret_key: Option<Arc<SecretKey>>,
    注册: &ConnectionRegistration,
) -> crate::Result<(ConnectionDescriptor, WorkerRegistrationResponse)> {
    for attempt in 1..=REGISTRATION_MAX_ATTEMPTS {
        match connect_and_register(scheduler_addresses, secret_key.clone(), 注册).await {
            Ok(result) => return Ok(result),
            // A deterministic rejection (wrong secret key, incompatible protocol/role) will
            // reproduce identically on every attempt; retrying only delays reporting a
            // misconfiguration that will never fix itself.
            Err(e @ crate::Error::AuthenticationRejected(_)) => return Err(e),
            Err(e) if attempt < REGISTRATION_MAX_ATTEMPTS => {
                log::warn!(
                    "Worker registration attempt {attempt}/{REGISTRATION_MAX_ATTEMPTS} failed: \
                     {e}; retrying in {REGISTRATION_RETRY_DELAY:?}"
                );
                sleep(REGISTRATION_RETRY_DELAY).await;
            }
            Err(e) => return Err(e),
        }
    }
    unreachable!("loop always returns on the last attempt")
}

// Maximum time to wait for running tasks to be shutdown when worker ends.
const MAX_WAIT_FOR_RUNNING_TASKS_SHUTDOWN: Duration = Duration::from_secs(5);

/// Connects to the server and starts a message receiving loop.
/// The worker will attempt to clean up after itself once it's stopped or once stop_flag is notified.
pub async fn run_worker(
    scheduler_addresses: Vec<SocketAddr>,
    configuration: WorkerConfiguration,
    secret_key: Option<Arc<SecretKey>>,
    launcher_setup: impl Fn(&str, WorkerId) -> Box<dyn TaskLauncher>,
    stop_flag: Arc<Notify>,
) -> crate::Result<((WorkerId, WorkerConfiguration), impl Future<Output = crate::Result<()>>)> {
    运行可刷新入口工作者(move || std::future::ready(Ok((scheduler_addresses.clone(), secret_key.clone()))), configuration, launcher_setup, stop_flag).await
}

pub async fn 运行可刷新入口工作者<入口结果: Future<Output = crate::Result<(Vec<SocketAddr>, Option<Arc<SecretKey>>)>>>(
    读取入口: impl Fn() -> 入口结果,
    mut configuration: WorkerConfiguration,
    launcher_setup: impl Fn(&str, WorkerId) -> Box<dyn TaskLauncher>,
    stop_flag: Arc<Notify>,
) -> crate::Result<(
    (WorkerId, WorkerConfiguration),
    impl Future<Output = crate::Result<()>>,
)> {
    let (scheduler_addresses, secret_key) = 读取入口().await?;
    let (_listener, port) = start_listener().await?;
    configuration.listen_address = format!("{}:{}", configuration.hostname, port);
    let 重连标识 = if matches!(configuration.on_server_lost, ServerLostPolicy::Reconnect) {
        if secret_key.is_none() {
            return Err("工作者保活重连需要已认证的 HQ 服务".into());
        }
        let mut 标识 = [0; 16];
        secure_rand_bytes(&mut 标识).map_err(|_| "无法生成工作者重连标识")?;
        Some(标识)
    } else {
        None
    };
    let 注册 = RegisterWorker { configuration: configuration.clone() };
    let 注册 = if let Some(标识) = 重连标识 { ConnectionRegistration::注册可重连工作者 { 注册, 标识 } } else { ConnectionRegistration::Worker(注册) };
    let (
        初次连接,
        WorkerRegistrationResponse {
            worker_id,
            other_workers,
            resource_names,
            resource_rq_map,
            server_idle_timeout,
            server_uid,
            worker_overview_interval_override,
        },
    ) = connect_and_register_with_retry(&scheduler_addresses, secret_key.clone(), &注册)
        .await?;

    let (queue_sender, queue_receiver) = unbounded_channel::<Bytes>();
    let heartbeat_interval = configuration.heartbeat_interval;
    let retract_check_interval = configuration.retract_check_interval;
    let time_limit = configuration.time_limit;

    let (worker_id, state_ref) = {
        sync_worker_configuration(&mut configuration, server_idle_timeout);

        let comm = WorkerComm::new(queue_sender, 重连标识.is_some());
        let launcher = launcher_setup(&server_uid, worker_id);
        let state_ref = WorkerStateRef::new(
            comm,
            worker_id,
            configuration.clone(),
            ResourceIdMap::from_vec(resource_names),
            resource_rq_map,
            launcher,
            server_uid,
        );

        {
            let mut state = state_ref.get_mut();
            state.worker_overview_interval_override = worker_overview_interval_override;
            for worker_info in other_workers {
                state.new_worker(worker_info);
            }
        }

        (worker_id, state_ref)
    };

    let local_conn_listener = state_ref.get().lc_state.borrow().create_listener()?;
    let local_comm_fut = handle_local_comm(local_conn_listener, state_ref.clone());

    let retract_check_fut = retract_check_process(retract_check_interval, state_ref.clone());
    let overview_fut = send_overview_loop(state_ref.clone());

    let time_limit_fut = match time_limit {
        None => Either::Left(futures::future::pending::<()>()),
        Some(d) => Either::Right(tokio::time::sleep(d)),
    };
    let 任务边界退出 = state_ref.get().任务边界退出.clone();
    let 停止通知 = async move {
        tokio::select! {
            _ = time_limit_fut => {
                log::info!("Time limit reached");
                WorkerStopReason::TimeLimitReached
            }
            _ = stop_flag.notified() => {
                log::info!("Worker received an external stop notification");
                WorkerStopReason::Interrupted
            }
        }
    };
    let future = async move {
        let 网络 = 保持工作者连接(state_ref.clone(), (初次连接, queue_receiver), 读取入口, 重连标识, heartbeat_interval, 停止通知, 任务边界退出);
        let result = tokio::select! {
            result = 网络 => result,
            _ = retract_check_fut => { unreachable!() }
            _ = overview_fut => { unreachable!() }
            _ = local_comm_fut => { unreachable!() }
        };

        // At this point, there can still be some tasks that are running.
        // We cancel them here to make sure that we do not leak their spawned processes, if possible.
        // The futures of the tasks are scheduled onto the current tokio Runtime using spawn_local,
        // therefore we do not need to await any specific future to drive them forward.
        // try_start_tasks is not being polled, therefore no new tasks should be started.
        cancel_running_tasks_on_worker_end(state_ref).await;
        result
    };

    // Provide a local task set for spawning futures
    let future = async move {
        let set = tokio::task::LocalSet::new();
        set.run_until(future).await
    };

    Ok(((worker_id, configuration), future))
}

async fn 保持工作者连接<入口结果: Future<Output = crate::Result<(Vec<SocketAddr>, Option<Arc<SecretKey>>)>>>(
    状态: WorkerStateRef,
    初次连接: (ConnectionDescriptor, UnboundedReceiver<Bytes>),
    读取入口: impl Fn() -> 入口结果,
    重连标识: Option<[u8; 16]>,
    心跳间隔: Duration,
    停止通知: impl Future<Output = WorkerStopReason>,
    边界退出: Rc<Notify>,
) -> crate::Result<()> {
    let 工作者 = 状态.get().worker_id;
    let 读超时 = 重连标识.map(|_| (心跳间隔 * 3).max(Duration::from_secs(5)));
    let mut 连接 = 初次连接;
    let mut 停止通知 = std::pin::pin!(停止通知);
    let mut 边界待退出 = false;
    loop {
        let 错误 = {
            let (ConnectionDescriptor { sender, mut receiver, mut opener, sealer, .. }, 队列) = 连接;
            let mut 发送 = std::pin::pin!(forward_queue_to_sealed_sink(队列, sender, sealer));
            let 结果: crate::Result<Option<WorkerStopReason>> = if 边界待退出 {
                Ok(Some(WorkerStopReason::Interrupted))
            } else {
                tokio::select! {
                    结果 = worker_message_loop(状态.clone(), &mut receiver, &mut opener, 读超时) => 结果.map(|()| None),
                    结果 = &mut 发送 => Err(结果.err().map(crate::Error::from).unwrap_or_else(|| "工作者发送通道已关闭".into())),
                    原因 = &mut 停止通知 => Ok(Some(原因)),
                    _ = 边界退出.notified() => Ok(Some(WorkerStopReason::Interrupted)),
                    _ = heartbeat_process(心跳间隔, 状态.clone()) => unreachable!(),
                }
            };
            match 结果 {
                Ok(None) if 重连标识.is_none() => return Ok(()),
                Ok(原因) => {
                    if 重连标识.is_some() && !cancel_running_tasks_on_worker_end(状态.clone()).await {
                        return Err("任务未确认停止，不释放服务端任务分配".into());
                    }
                    状态.get_mut().comm().send_message_to_server(FromWorkerMessage::Stop(原因.unwrap_or(WorkerStopReason::Interrupted)));
                    if 重连标识.is_some() {
                        let 确认停止 = async {
                            while !状态.get_mut().comm().全部已确认() {
                                let 数据 = receiver.next().await.ok_or("连接关闭前未确认工作者停止")??;
                                状态.get_mut().comm().仅接收确认(&mut opener, &数据)?;
                            }
                            Ok(())
                        };
                        let 确认结果 = timeout(MAX_WAIT_FOR_RUNNING_TASKS_SHUTDOWN, async {
                            tokio::select! {
                                结果 = 确认停止 => 结果,
                                结果 = &mut 发送 => Err(结果.err().map(crate::Error::from).unwrap_or_else(|| "发送通道关闭前未确认工作者停止".into())),
                            }
                        }).await.map_err(|_| "等待工作者停止确认超时");
                        状态.get_mut().comm().drop_sender();
                        return 确认结果?;
                    }
                    状态.get_mut().comm().drop_sender();
                    return timeout(MAX_WAIT_FOR_RUNNING_TASKS_SHUTDOWN, 发送).await.map_err(|_| "发送工作者停止通知超时")?.map_err(Into::into);
                }
                Err(错误) => 错误,
            }
        };
        状态.get_mut().comm().drop_sender();
        let Some(标识) = 重连标识 else {
            finish_tasks_on_server_lost(状态.clone()).await;
            return Err(错误);
        };
        log::warn!("工作者 {工作者} 与原服务失联，保留运行任务并尝试重连：{错误}");
        let 注册 = ConnectionRegistration::重连工作者 { 工作者, 标识 };
        let 重连 = async {
            loop {
                let 尝试 = async {
                    let (服务地址, 密钥) = 读取入口().await?;
                    let 密钥 = 密钥.ok_or("新入口未提供认证密钥，拒绝重连")?;
                    connect_and_register::<WorkerId>(&服务地址, Some(密钥), &注册).await
                };
                match timeout(Duration::from_secs(20), 尝试).await {
                    Ok(Ok((连接, 编号))) if 编号 == 工作者 => break 连接,
                    Ok(Ok(_)) => log::warn!("工作者 {工作者} 拒绝与原编号不一致的重连回复"),
                    Ok(Err(错误)) => log::debug!("工作者 {工作者} 暂未重连：{错误}"),
                    Err(_) => log::debug!("工作者 {工作者} 重连超时"),
                }
                sleep(Duration::from_secs(2)).await;
            }
        };
        let mut 重连 = std::pin::pin!(重连);
        let 新连接 = loop {
            tokio::select! {
                新连接 = &mut 重连 => break 新连接,
                _ = &mut 停止通知 => return Err("工作者在重连前收到停止通知，服务端保留任务分配".into()),
                _ = 边界退出.notified(), if !边界待退出 => 边界待退出 = true,
            }
        };
        let (发送端, 接收端) = unbounded_channel();
        状态.get_mut().comm().重接(发送端)?;
        连接 = (新连接, 接收端);
        log::info!("工作者 {工作者} 已重连原服务");
    }
}

async fn finish_tasks_on_server_lost(state: WorkerStateRef) {
    let on_server_lost = state.get().configuration.on_server_lost.clone();
    match on_server_lost {
        ServerLostPolicy::Stop => {}
        ServerLostPolicy::Reconnect => unreachable!(),
        ServerLostPolicy::FinishRunning => {
            let notify = {
                let mut state = state.get_mut();
                state.drop_non_running_tasks();

                if !state.is_empty() {
                    let notify = Rc::new(Notify::new());
                    state.comm().set_idle_worker_notify(notify.clone());
                    Some(notify)
                } else {
                    None
                }
            };
            if let Some(notify) = notify {
                log::info!("Waiting for finishing running tasks");
                notify.notified().await;
                log::info!("All running tasks were finished");
            } else {
                log::info!("No running tasks remain")
            }
        }
    }
}

async fn cancel_running_tasks_on_worker_end(state: WorkerStateRef) -> bool {
    let notify = {
        let mut state = state.get_mut();
        state.drop_non_running_tasks();
        if state.running_tasks.is_empty() {
            return true;
        }
        for task in state.running_tasks.values_mut() {
            task.cancel();
        }
        let notify = Rc::new(Notify::new());
        state.comm().set_idle_worker_notify(notify.clone());
        notify
    };
    log::info!("Waiting for stopping running tasks");
    match tokio::time::timeout(MAX_WAIT_FOR_RUNNING_TASKS_SHUTDOWN, notify.notified()).await {
        Ok(_) => {
            log::info!("All running tasks were stopped");
            true
        }
        Err(_) => {
            log::info!("Timed out while waiting for running tasks to stop");
            false
        }
    }
}

/// Repeatedly sends a heartbeat message to the server.
async fn heartbeat_process(heartbeat_interval: Duration, state_ref: WrappedRcRefCell<WorkerState>) {
    let mut interval = tokio::time::interval(heartbeat_interval);
    loop {
        interval.tick().await;
        {
            let mut state = state_ref.get_mut();
            state
                .comm()
                .send_message_to_server(FromWorkerMessage::Heartbeat);
        }
        log::debug!("Heartbeat sent");
    }
}

/// Repeatedly check overdue task
async fn retract_check_process(check_interval: Duration, state_ref: WrappedRcRefCell<WorkerState>) {
    let mut interval = tokio::time::interval(check_interval);
    loop {
        interval.tick().await;
        {
            let mut state = state_ref.get_mut();
            if state
                .prefilled_tasks
                .values()
                .any(|tasks| !tasks.is_empty())
                && let Some(remaining_time) = state.remaining_time()
            {
                log::debug!("Checking tasks for retract");
                let mut to_remove = Vec::new();
                let mut updates = TaskUpdates::new();
                for (rq_id, tasks) in &state.prefilled_tasks {
                    let rqv = state.resource_rq_map.get(*rq_id);
                    if remaining_time < rqv.min_time() {
                        to_remove.push(*rq_id);
                        for task in tasks {
                            // Hard reject, we never unblock this rejection so we do not need to update blocked requests
                            updates.push(WorkerTaskUpdate::RejectRequest {
                                task_id: task.id,
                                rv_id: None,
                            });
                        }
                    }
                }
                if !updates.is_empty() {
                    state
                        .comm()
                        .send_message_to_server(FromWorkerMessage::TaskUpdate(updates));
                    for rq_id in to_remove {
                        state.prefilled_tasks.remove(&rq_id);
                    }
                }
            }
        }
    }
}

pub(crate) fn process_worker_message(state: &mut WorkerState, message: ToWorkerMessage) -> bool {
    match message {
        ToWorkerMessage::核对运行实例(轮次) => {
            let 任务 = state.running_tasks.values().map(|运行| (运行.task.id, 运行.task.instance_id, 运行.rv_id, 运行.task.node_list.clone())).collect();
            state.comm().send_message_to_server(FromWorkerMessage::运行实例 { 轮次, 任务 });
        }
        ToWorkerMessage::ComputeTasks(msg) => {
            compute_tasks(state, msg);
        }
        ToWorkerMessage::RetractTasks(msg) => {
            log::debug!("Steal {} attempts", msg.ids.len());
            let responses = state.retract_tasks(&msg.ids);
            log::debug!(
                "Retract attempt: tried: {:?}, successful: {responses:?}",
                msg.ids
            );
            if !msg.ids.is_empty() {
                let message = FromWorkerMessage::RetractResponse(RetractResponseMsg {
                    retracted: responses,
                });
                state.comm().send_message_to_server(message);
            }
        }
        ToWorkerMessage::CancelTasks(msg) => {
            state.cancel_tasks(&msg.ids);
        }
        ToWorkerMessage::NewWorker(msg) => {
            state.new_worker(msg);
        }
        ToWorkerMessage::LostWorker(worker_id) => {
            state.remove_worker(worker_id);
        }
        ToWorkerMessage::Stop => {
            log::info!("Received stop command");
            return true;
        }
        ToWorkerMessage::SetOverviewIntervalOverride(r#override) => {
            state.worker_overview_interval_override = r#override;
        }
        ToWorkerMessage::NewResourceRequest(rq_id, rqv) => {
            let new_id = state.register_resource_rq(rqv);
            assert_eq!(rq_id, new_id);
        }
    }
    false
}

/// Runs until there are messages coming from the server.
async fn worker_message_loop(
    state_ref: WorkerStateRef,
    stream: &mut (impl Stream<Item = Result<BytesMut, std::io::Error>> + Unpin),
    opener: &mut Option<StreamOpener>,
    读超时: Option<Duration>,
) -> crate::Result<()> {
    loop {
        let data = if let Some(时限) = 读超时 { timeout(时限, stream.next()).await.map_err(|_| "工作者未收到服务端响应")? } else { stream.next().await };
        let Some(data) = data else {
            return Err("Server connection closed".into());
        };
        let mut state = state_ref.get_mut();
        if let Some(message) = state.comm().接收(opener, &data?)? {
            if process_worker_message(&mut state, message) {
                return Ok(());
            }
        }
    }
}

/// This is a background overview interval loop.
///
/// If overview is enabled, the loop wakes up every <overview-interval> interval and gathers HW
/// stats.
/// If overview is disabled, the loop wakes up every second to check if it should re-enable worker
/// overviews.
///
/// This approach is used because the server can temporarily enable worker overviews even if they
/// were originally disabled, so we need to always run the loop.
/// When overviews are currently disabled, the loop will essentially do nothing.
async fn send_overview_loop(state_ref: WorkerStateRef) -> crate::Result<()> {
    // Used to send overviews from the gathering thread
    let (overview_tx, mut overview_rx) = tokio::sync::mpsc::channel::<WorkerHwState>(1);
    // Used to trigger overview collection from the main thread
    let (trigger_tx, mut trigger_rx) = tokio::sync::mpsc::channel::<()>(1);

    let initial_overview = state_ref.get().configuration.overview_configuration.clone();

    // Fetching the HW state performs blocking I/O, therefore we should do it in a separate thread.
    std::thread::spawn(move || -> crate::Result<()> {
        let mut sampler = match HwSampler::init(initial_overview.gpu_families) {
            Ok(sampler) => sampler,
            Err(error) => {
                log::error!(
                    "Cannot initialize HW monitoring, worker overviews are disabled: {error}"
                );
                return Ok(());
            }
        };
        while let Some(_trigger) = trigger_rx.blocking_recv() {
            let hw_state = sampler.fetch_hw_state();
            log::info!("Gathering HW stats");
            if let Err(error) = overview_tx.blocking_send(hw_state) {
                log::error!("Cannot send HW state to overview loop: {error:?}");
                break;
            }
        }
        Ok(())
    });

    // How often should we check if we should re-enable overview collection
    let idle_check_duration = Duration::from_secs(1);

    let create_interval = |duration| {
        let mut interval = tokio::time::interval(duration);
        // If we miss a deadline, perform the next step after `duration` is elapsed from `tick()`
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // The first tick is immediate, so skip it to avoid gathering the overview twice in a
        // row
        interval.reset();
        interval
    };

    let mut poll_interval = create_interval(
        initial_overview
            .send_interval
            .unwrap_or(idle_check_duration),
    );

    loop {
        poll_interval.tick().await;

        let current_overview_duration = {
            let state = state_ref.get();
            state
                .configuration
                .overview_configuration
                .send_interval
                .or(state.worker_overview_interval_override)
        };
        if let Some(current_duration) = current_overview_duration {
            let _ = trigger_tx.send(()).await;
            if let Some(hw_state) = overview_rx.recv().await {
                let mut worker_state = state_ref.get_mut();
                let message = FromWorkerMessage::Overview(Box::new(WorkerOverview {
                    id: worker_state.worker_id,
                    running_tasks: worker_state
                        .running_tasks
                        .values()
                        .map(|task| {
                            (
                                task.task.id,
                                resource_allocation_to_msg(
                                    &task.allocation,
                                    worker_state.get_resource_map(),
                                ),
                            )
                            // TODO: Modify this when more cpus are allowed
                        })
                        .collect(),
                    hw_state: Some(WorkerHwStateMessage { state: hw_state }),
                }));
                worker_state.comm().send_message_to_server(message);
            }
            // If the current overview interval is different from before, switch to the current one
            poll_interval = create_interval(current_duration);
        } else if poll_interval.period() != idle_check_duration {
            // The overview is disabled now, switch to idle mode duration if needed.
            poll_interval = create_interval(idle_check_duration);
        }
    }
}

fn resource_allocation_to_msg(
    allocation: &Allocation,
    resource_map: &ResourceIdMap,
) -> TaskResourceAllocation {
    TaskResourceAllocation {
        resources: allocation
            .resources
            .iter()
            .map(
                |alloc| crate::internal::messages::worker::ResourceAllocation {
                    resource: resource_map
                        .get_name(alloc.resource_id)
                        .unwrap_or("unknown")
                        .to_string(),
                    amount: alloc.amount,
                    indices: alloc
                        .indices
                        .iter()
                        .map(|i| (i.index, i.fractions))
                        .collect(),
                },
            )
            .collect(),
    }
}
