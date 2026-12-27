use crate::internal::messages::worker::{FromWorkerMessage, ToWorkerMessage};
use crate::internal::transfer::重放::发送通道;
use bytes::Bytes;
use orion::aead::streaming::StreamOpener;
use std::rc::Rc;
use tokio::sync::Notify;
use tokio::sync::mpsc::UnboundedSender;

pub struct RealWorkerComm {
    通道: 发送通道,
    worker_is_empty_notify: Option<Rc<Notify>>,
}

pub enum WorkerComm {
    Real(RealWorkerComm),
    #[cfg(test)]
    Test(crate::internal::tests::utils::worker_comm::TestWorkerComm),
}

impl WorkerComm {
    pub fn new(sender: UnboundedSender<Bytes>, 可重连: bool) -> Self {
        WorkerComm::Real(RealWorkerComm {
            通道: 发送通道::new(sender, 可重连),
            worker_is_empty_notify: None,
        })
    }

    #[cfg(test)]
    pub fn new_test_comm() -> Self {
        WorkerComm::Test(crate::internal::tests::utils::worker_comm::TestWorkerComm::new())
    }

    #[cfg(test)]
    pub fn test(&mut self) -> &mut crate::internal::tests::utils::worker_comm::TestWorkerComm {
        match self {
            Self::Real(_) => panic!("Cannot get testing testing comm"),
            Self::Test(comm) => comm,
        }
    }

    pub fn send_message_to_server(&mut self, message: FromWorkerMessage) {
        match self {
            Self::Real(comm) => {
                if comm.通道.已连接() || !matches!(message, FromWorkerMessage::Heartbeat | FromWorkerMessage::Overview(_)) {
                    comm.通道.发送(&message);
                }
            }
            #[cfg(test)]
            WorkerComm::Test(comm) => comm.send_message_to_server(message),
        }
    }

    pub fn notify_worker_is_empty(&mut self) {
        match self {
            Self::Real(comm) => {
                if let Some(notify) = &comm.worker_is_empty_notify {
                    log::debug!("Notifying that worker is empty");
                    notify.notify_one()
                }
            }
            #[cfg(test)]
            WorkerComm::Test(comm) => comm.notify_worker_is_empty(),
        }
    }

    pub fn set_idle_worker_notify(&mut self, notify: Rc<Notify>) {
        match self {
            Self::Real(comm) => comm.worker_is_empty_notify = Some(notify),
            #[cfg(test)]
            WorkerComm::Test(_) => {}
        }
    }

    pub fn drop_sender(&mut self) {
        match self {
            Self::Real(comm) => comm.通道.断开(),
            #[cfg(test)]
            WorkerComm::Test(_) => {}
        }
    }

    pub fn 已连接(&self) -> bool {
        match self {
            Self::Real(comm) => comm.通道.已连接(),
            #[cfg(test)]
            Self::Test(_) => true,
        }
    }

    pub fn 重接(&mut self, 发送端: UnboundedSender<Bytes>) -> crate::Result<()> {
        match self {
            Self::Real(comm) => comm.通道.重接(发送端),
            #[cfg(test)]
            Self::Test(_) => unreachable!(),
        }
    }

    pub fn 接收(&mut self, 解密端: &mut Option<StreamOpener>, 数据: &[u8]) -> crate::Result<Option<ToWorkerMessage>> {
        match self {
            Self::Real(comm) => comm.通道.接收(解密端, 数据),
            #[cfg(test)]
            Self::Test(_) => unreachable!(),
        }
    }

    pub fn 全部已确认(&self) -> bool {
        match self {
            Self::Real(comm) => comm.通道.全部已确认(),
            #[cfg(test)]
            Self::Test(_) => unreachable!(),
        }
    }

    pub fn 仅接收确认(&mut self, 解密端: &mut Option<StreamOpener>, 数据: &[u8]) -> crate::Result<()> {
        match self {
            Self::Real(comm) => comm.通道.仅接收确认::<ToWorkerMessage>(解密端, 数据),
            #[cfg(test)]
            Self::Test(_) => unreachable!(),
        }
    }

    pub fn spawn_task(&mut self, future: impl Future<Output = ()> + 'static) {
        match self {
            WorkerComm::Real(_) => {
                tokio::task::spawn_local(future);
            }
            #[cfg(test)]
            WorkerComm::Test(comm) => {
                comm.start_task();
            }
        }
    }
}
