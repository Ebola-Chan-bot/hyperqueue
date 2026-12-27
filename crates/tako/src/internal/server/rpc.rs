use core::time::Duration;
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use futures::stream::{SplitSink, SplitStream};
use futures::{Stream, StreamExt};
use orion::aead::streaming::{StreamOpener, StreamSealer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::time::timeout;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::WorkerId;
use crate::comm::{ConnectionRegistration, RegisterWorker};
use crate::gateway::LostWorkerReason;
use crate::internal::common::error::DsError;
use crate::internal::common::taskgroup::TaskGroup;
use crate::internal::messages::worker::{
    FromWorkerMessage, NewWorkerMsg, ToWorkerMessage, WorkerRegistrationResponse, WorkerStopReason,
};
use crate::internal::server::comm::{Comm, CommSenderRef};
use crate::internal::server::core::{CoreRef, CoreSplitMut};
use crate::internal::server::reactor::{
    on_new_worker, on_remove_worker, on_retract_response, on_task_update, 保留失联工作者,
};
use crate::internal::server::worker::{DEFAULT_WORKER_OVERVIEW_INTERVAL, Worker};
use crate::internal::transfer::auth::{
    do_authentication, forward_queue_to_sealed_sink, open_message, serialize,
};
use crate::internal::transfer::transport::make_protocol_builder;
use crate::internal::worker::configuration::sync_worker_configuration;

pub struct ConnectionDescriptor {
    pub address: std::net::SocketAddr,
    pub receiver: SplitStream<Framed<tokio::net::TcpStream, LengthDelimitedCodec>>,
    pub sender: SplitSink<Framed<tokio::net::TcpStream, LengthDelimitedCodec>, bytes::Bytes>,
    pub sealer: Option<StreamSealer>,
    pub opener: Option<StreamOpener>,
}

pub(crate) async fn connection_initiator(
    listener: TcpListener,
    core_ref: CoreRef,
    comm_ref: CommSenderRef,
) -> crate::Result<()> {
    let group = TaskGroup::default();
    loop {
        let (socket, address) = group.run_until(listener.accept()).await?;
        socket.set_nodelay(true)?;
        let core_ref2 = core_ref.clone();
        let comm_ref = comm_ref.clone();
        group.add_task(async move {
            log::debug!("New connection: {address}");
            let (connection, message) =
                match worker_authentication(&core_ref2, socket, address).await {
                    Ok(r) => r,
                    Err(e) => {
                        log::warn!("Worker connection ended with: {e:?}");
                        return;
                    }
                };
            match message {
                ConnectionRegistration::Custom => {
                    if let Some(handler) = core_ref2.get().custom_conn_handler() {
                        handler(connection);
                    }
                }
                注册消息 => match worker_rpc_loop(&core_ref2, &comm_ref, connection, 注册消息).await {
                    Ok(_) => log::debug!("Connection ended: {address}"),
                    Err(e) => log::warn!("Worker connection ended with: {e:?}"),
                },
            }
        });
    }
}

pub(crate) async fn worker_authentication(
    core_ref: &CoreRef,
    stream: TcpStream,
    address: std::net::SocketAddr,
) -> crate::Result<(ConnectionDescriptor, ConnectionRegistration)> {
    let (mut writer, mut reader) = make_protocol_builder().new_framed(stream).split();

    let secret_key = core_ref.get().secret_key().cloned();
    let (sealer, mut opener) =
        do_authentication(0, "server", "worker", secret_key, &mut writer, &mut reader).await?;
    let message_data = timeout(Duration::from_secs(15), reader.next())
        .await
        .map_err(|_| "Worker registration did not arrive")?
        .ok_or_else(|| {
            DsError::from("The remote side closed connection without worker registration")
        })??;

    let message: ConnectionRegistration = open_message(&mut opener, &message_data)?;
    if matches!(message, ConnectionRegistration::Worker(_)) && core_ref.get().要求工作者重连 {
        return Err("此计划交接服务只接受可重连工作者".into());
    }
    if matches!(message, ConnectionRegistration::注册可重连工作者 { .. } | ConnectionRegistration::重连工作者 { .. }) {
        let core = core_ref.get();
        if core.secret_key().is_none() || !core.允许工作者重连 {
            return Err("此服务不接受可重连工作者：需要启用认证和重连".into());
        }
    }

    log::debug!("Worker registration from {address}");

    let connection = ConnectionDescriptor {
        address,
        receiver: reader,
        sender: writer,
        opener,
        sealer,
    };
    Ok((connection, message))
}

fn 注册工作者(
    core_ref: &CoreRef,
    comm_ref: &CommSenderRef,
    注册: RegisterWorker,
    标识: Option<[u8; 16]>,
    发送端: UnboundedSender<Bytes>,
) -> crate::Result<WorkerId> {
    let mut configuration = 注册.configuration;
    if configuration.heartbeat_interval.as_millis() <= 150 {
        return Err("工作者心跳间隔过短".into());
    }
    let 已注册 = 标识.and_then(|标识| core_ref.get().get_workers().find(|工作者| 工作者.重连标识 == Some(标识)).map(Worker::id));
    if let Some(工作者) = 已注册 {
        return 重接工作者(core_ref, comm_ref, 工作者, 标识.unwrap(), true, 发送端);
    }

    sync_worker_configuration(&mut configuration, *core_ref.get().idle_timeout());
    let worker_id = {
        let mut core = core_ref.get_mut();
        for item in &configuration.resources.resources {
            core.get_or_create_resource_id(&item.name);
        }
        let worker_id = core.new_worker_id();
        let mut worker = Worker::new(worker_id, configuration, &core.create_resource_map(), Instant::now());
        worker.重连标识 = 标识;
        on_new_worker(&mut core, &mut *comm_ref.get_mut(), worker);
        worker_id
    };

    /* Send registration message, this has to be after on_new_worker
    because of registration of resources */
    let message: WorkerRegistrationResponse = {
        let core = core_ref.get();
        WorkerRegistrationResponse {
            worker_id,
            resource_names: core.create_resource_map().into_vec(),
            resource_rq_map: core.get_resource_rq_map().clone(),
            other_workers: core
                .get_workers()
                .filter_map(|w| {
                    if w.id != worker_id {
                        Some(NewWorkerMsg {
                            worker_id: w.id(),
                            address: w.configuration().listen_address.clone(),
                            resources: w.resources.to_transport(),
                        })
                    } else {
                        None
                    }
                })
                .collect(),
            server_idle_timeout: *core.idle_timeout(),
            server_uid: core.server_uid().to_string(),
            worker_overview_interval_override: if core.worker_overview_listeners() > 0 {
                Some(DEFAULT_WORKER_OVERVIEW_INTERVAL)
            } else {
                None
            },
        }
    };
    let 回复: Bytes = serialize(&message).unwrap().into();
    if 标识.is_some() {
        core_ref.get_mut().find_worker_mut(worker_id).unwrap().注册回复 = Some(回复.clone());
    }
    发送端.send(回复).unwrap();
    comm_ref.get_mut().add_worker(worker_id, 发送端, 标识.is_some());
    Ok(worker_id)
}

fn 重接工作者(core_ref: &CoreRef, comm_ref: &CommSenderRef, 工作者: WorkerId, 标识: [u8; 16], 重试注册: bool, 发送端: UnboundedSender<Bytes>) -> crate::Result<WorkerId> {
    let mut core = core_ref.get_mut();
    let worker = core.find_worker_mut(工作者).ok_or("原服务未保留此工作者，不能重接")?;
    if worker.重连标识 != Some(标识) || !worker.orphaned {
        return Err("重连标识不匹配或原连接尚未退出".into());
    }
    let 回复 = if 重试注册 {
        worker.注册回复.clone().ok_or("此工作者已经完成注册")?
    } else {
        serialize(&工作者)?.into()
    };
    发送端.send(回复).map_err(|_| "重连接收端已关闭")?;
    let mut comm = comm_ref.get_mut();
    comm.重接工作者(工作者, 发送端)?;
    worker.orphaned = false;
    worker.last_heartbeat = Instant::now();
    if let Some(轮次) = core.交接待核对.get_mut(&工作者) {
        orion::util::secure_rand_bytes(轮次).map_err(|_| "无法生成交接轮次")?;
        comm.send_worker_message(工作者, &ToWorkerMessage::核对运行实例(*轮次));
    }
    comm.ask_for_scheduling();
    Ok(工作者)
}

async fn worker_rpc_loop(core_ref: &CoreRef, comm_ref: &CommSenderRef, connection: ConnectionDescriptor, 注册消息: ConnectionRegistration) -> crate::Result<()> {
    let (queue_sender, queue_receiver) = unbounded_channel::<Bytes>();
    let (worker_id, 可重连) = match 注册消息 {
        ConnectionRegistration::Worker(注册) => (注册工作者(core_ref, comm_ref, 注册, None, queue_sender)?, false),
        ConnectionRegistration::注册可重连工作者 { 注册, 标识 } => (注册工作者(core_ref, comm_ref, 注册, Some(标识), queue_sender)?, true),
        ConnectionRegistration::重连工作者 { 工作者, 标识 } => (重接工作者(core_ref, comm_ref, 工作者, 标识, false, queue_sender)?, true),
        ConnectionRegistration::Custom => unreachable!(),
    };
    let (heartbeat_interval, idle_timeout) = {
        let core = core_ref.get();
        let configuration = core.get_worker(worker_id).configuration();
        (configuration.heartbeat_interval, configuration.idle_timeout)
    };
    log::info!("工作者 {worker_id} 已连接：{}", connection.address);
    let mut snd_loop = std::pin::pin!(forward_queue_to_sealed_sink(queue_receiver, connection.sender, connection.sealer));

    let comm_ref2 = comm_ref.clone();
    let periodic_check = async move {
        let mut interval = {
            tokio::time::interval(
                // Idle timeout might be smaller than 500ms in tests.
                #[allow(clippy::manual_clamp)]
                heartbeat_interval
                    .min(idle_timeout.map(|t| t / 16).unwrap_or(heartbeat_interval))
                    .min(Duration::from_secs(60 * 5))
                    // Sanity check that interval is not too short
                    .max(Duration::from_millis(500)),
            )
        };
        loop {
            interval.tick().await;
            let mut core = core_ref.get_mut();
            let CoreSplitMut {
                task_map: _,
                worker_map,
                ..
            } = core.split_mut();
            let worker = worker_map.get_worker_mut(worker_id);
            let now = Instant::now();
            let elapsed = now - worker.last_heartbeat;
            if elapsed > heartbeat_interval * 2 {
                log::debug!("Heartbeat not arrived, worker={}", worker.id);
                break LostWorkerReason::HeartbeatLost;
            }

            if let Some(timeout) = idle_timeout
                && worker.idle_timestamp + timeout < now
                && worker.is_free()
            {
                log::debug!("Idle timeout reached, worker={}", worker.id);
                worker.set_stop(LostWorkerReason::IdleTimeout);
                let mut comm = comm_ref2.get_mut();
                comm.send_worker_message(worker_id, &ToWorkerMessage::Stop);
            }

            if !可重连 && let Some((_, stop)) = worker.stop_reason {
                let delay = Duration::from_secs(60);
                if now > stop + delay {
                    log::debug!("Stopping of worker timeout");
                    break LostWorkerReason::ConnectionLost;
                }
            }
        }
    };

    let (reason, 主动停止) = tokio::select! {
        result = worker_receive_loop(core_ref.clone(), comm_ref.clone(), worker_id, connection.receiver, connection.opener) => {
            log::debug!("Receive loop terminated ({result:?}), worker={worker_id}");
            if let Ok(Some(reason)) = result {
                (match reason {
                    WorkerStopReason::IdleTimeout => LostWorkerReason::IdleTimeout,
                    WorkerStopReason::TimeLimitReached => LostWorkerReason::TimeLimitReached,
                    WorkerStopReason::Interrupted => LostWorkerReason::ConnectionLost
                }, true)
            } else {
                (LostWorkerReason::ConnectionLost, false)
            }
        }
        e = &mut snd_loop => {
            log::debug!("Sending loop terminated: {e:?}, worker={worker_id}");
            (LostWorkerReason::ConnectionLost, false)
        }
        r = periodic_check => {
            log::debug!("Worker time check loop terminated, worker={worker_id}");
            (r, false)
        }
    };

    if 可重连 && !主动停止 {
        let mut core = core_ref.get_mut();
        let mut comm = comm_ref.get_mut();
        comm.断开工作者(worker_id);
        保留失联工作者(&mut core, &mut *comm, worker_id);
        log::warn!("工作者 {worker_id} 失联，保留原任务分配，等待重连");
        return Ok(());
    }

    log::info!(
        "Worker {} ({}) connection closed: {}",
        worker_id,
        connection.address,
        reason
    );
    {
        let mut core = core_ref.get_mut();
        let mut comm = comm_ref.get_mut();
        let reason = core.get_worker(worker_id).stop_reason.map(|(reason, _)| reason).unwrap_or(reason);
        comm.remove_worker(worker_id);
        on_remove_worker(&mut core, &mut *comm, worker_id, reason);
    }
    if 可重连 && 主动停止 {
        timeout(Duration::from_secs(5), snd_loop).await.map_err(|_| "发送工作者停止确认超时")??;
    }
    Ok(())
}

async fn worker_receive_loop<
    Reader: Stream<Item = Result<BytesMut, std::io::Error>> + Unpin,
>(
    core_ref: CoreRef,
    comm_ref: CommSenderRef,
    worker_id: WorkerId,
    mut receiver: Reader,
    mut opener: Option<StreamOpener>,
) -> crate::Result<Option<WorkerStopReason>> {
    while let Some(message) = receiver.next().await {
        let mut core = core_ref.get_mut();
        let mut comm = comm_ref.get_mut();
        let Some(message) = comm.接收工作者消息(worker_id, &mut opener, &message?)? else {
            continue;
        };
        core.find_worker_mut(worker_id).unwrap().注册回复 = None;
        match message {
            FromWorkerMessage::运行实例 { 轮次, 任务 } => {
                core.核对交接(worker_id, 轮次, 任务)?;
                comm.ask_for_scheduling();
            }
            FromWorkerMessage::TaskUpdate(updates) => {
                on_task_update(&mut core, &mut *comm, worker_id, updates);
            }
            FromWorkerMessage::RetractResponse(msg) => {
                on_retract_response(&mut core, &mut *comm, worker_id, &msg.retracted);
            }
            FromWorkerMessage::Heartbeat => {
                if let Some(worker) = core.find_worker_mut(worker_id) {
                    log::trace!("Heartbeat received, worker={worker_id}");
                    worker.last_heartbeat = Instant::now();
                };
            }
            FromWorkerMessage::Overview(overview) => {
                comm.client().on_worker_overview(overview);
            }
            FromWorkerMessage::Stop(reason) => {
                return Ok(Some(reason));
            }
            FromWorkerMessage::Notify(notify) => {
                log::debug!("Task notify received");
                comm.client()
                    .on_task_notify(notify.task_id, worker_id, notify.message);
            }
        }
    }
    Ok(None)
}
