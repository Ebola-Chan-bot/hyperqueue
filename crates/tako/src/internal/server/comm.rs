use std::rc::Rc;

use bytes::Bytes;
use orion::aead::streaming::StreamOpener;
use tokio::sync::Notify;
use tokio::sync::mpsc::UnboundedSender;

use crate::WorkerId;
use crate::events::EventProcessor;
use crate::internal::common::{Map, WrappedRcRefCell};
use crate::internal::messages::worker::{FromWorkerMessage, ToWorkerMessage};
use crate::internal::transfer::重放::{发送通道, 通道交接};

pub trait Comm {
    fn send_worker_message(&mut self, worker_id: WorkerId, message: &ToWorkerMessage);
    fn broadcast_worker_message(&mut self, message: &ToWorkerMessage);
    fn ask_for_scheduling(&mut self);

    fn client(&mut self) -> &mut dyn EventProcessor;
}

pub struct CommSender {
    workers: Map<WorkerId, 发送通道>,
    need_scheduling: bool,
    scheduler_wakeup: Rc<Notify>,
    client_events: Option<Box<dyn EventProcessor>>,
    panic_on_worker_lost: bool,
}

pub type CommSenderRef = WrappedRcRefCell<CommSender>;

impl CommSenderRef {
    pub fn new(scheduler_wakeup: Rc<Notify>, panic_on_worker_lost: bool) -> Self {
        WrappedRcRefCell::wrap(CommSender {
            workers: Default::default(),
            scheduler_wakeup,
            client_events: None,
            need_scheduling: false,
            panic_on_worker_lost,
        })
    }

    pub fn set_client_events(&self, client_events: Box<dyn EventProcessor>) {
        self.get_mut().client_events = Some(client_events);
    }
}

impl CommSender {
    pub fn add_worker(&mut self, worker_id: WorkerId, sender: UnboundedSender<Bytes>, 可重连: bool) {
        assert!(self.workers.insert(worker_id, 发送通道::new(sender, 可重连)).is_none());
    }

    pub fn 断开工作者(&mut self, 工作者: WorkerId) {
        self.workers.get_mut(&工作者).unwrap().断开();
    }

    pub(crate) fn 交接通道(&self, 编号: WorkerId) -> Option<通道交接> {
        self.workers.get(&编号)?.交接()
    }

    pub(crate) fn 恢复通道(&mut self, 编号: WorkerId, 记录: Option<通道交接>) {
        self.workers.insert(编号, 发送通道::恢复(记录));
    }

    pub fn 重接工作者(&mut self, 工作者: WorkerId, 发送端: UnboundedSender<Bytes>) -> crate::Result<()> {
        self.workers.get_mut(&工作者).ok_or("未找到可重连的工作者")?.重接(发送端)
    }

    pub fn 接收工作者消息(&mut self, 工作者: WorkerId, 解密端: &mut Option<StreamOpener>, 数据: &[u8]) -> crate::Result<Option<FromWorkerMessage>> {
        self.workers.get_mut(&工作者).ok_or("未找到工作者连接")?.接收(解密端, 数据)
    }

    pub fn remove_worker(&mut self, worker_id: WorkerId) {
        if self.panic_on_worker_lost {
            panic!(
                "Worker lost while server is running in testing mode with flag '--panic-on-worker-lost'"
            );
        }
        assert!(self.workers.remove(&worker_id).is_some());
    }

    pub fn reset_scheduling_flag(&mut self) {
        self.need_scheduling = false
    }

    pub fn get_scheduling_flag(&self) -> bool {
        self.need_scheduling
    }
}

impl Comm for CommSender {
    fn send_worker_message(&mut self, worker_id: WorkerId, message: &ToWorkerMessage) {
        self.workers.get_mut(&worker_id).unwrap().发送(message);
    }

    fn broadcast_worker_message(&mut self, message: &ToWorkerMessage) {
        for 连接 in self.workers.values_mut() {
            连接.发送(message);
        }
    }

    #[inline]
    fn ask_for_scheduling(&mut self) {
        if !self.need_scheduling {
            self.need_scheduling = true;
            self.scheduler_wakeup.notify_one();
        }
    }

    #[inline]
    fn client(&mut self) -> &mut dyn EventProcessor {
        self.client_events.as_mut().unwrap().as_mut()
    }
}

