use bytes::Bytes;
use orion::aead::streaming::StreamOpener;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::VecDeque;
use tokio::sync::mpsc::UnboundedSender;

use crate::internal::transfer::auth::{open_message, serialize};

#[derive(Serialize, Deserialize)]
enum 可靠消息<消息> {
    有序 { 序号: u64, 内容: 消息 },
    确认(u64),
}

#[derive(Default)]
struct 重放状态 {
    待确认: VecDeque<Bytes>,
    已确认: u64,
    已接收: u64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct 通道交接 {
    待确认: Vec<Vec<u8>>,
    已确认: u64,
    已接收: u64,
}

impl 重放状态 {
    fn 确认(&mut self, 序号: u64) -> crate::Result<()> {
        let 数量 = 序号.saturating_sub(self.已确认);
        if 数量 > self.待确认.len() as u64 {
            return Err("收到超出发送范围的确认".into());
        }
        if 数量 != 0 {
            drop(self.待确认.drain(..数量 as usize));
            self.已确认 = 序号;
        }
        Ok(())
    }
}

pub(crate) struct 发送通道 {
    发送端: Option<UnboundedSender<Bytes>>,
    重放: Option<重放状态>,
}

impl 发送通道 {
    pub(crate) fn new(发送端: UnboundedSender<Bytes>, 可重放: bool) -> Self {
        Self { 发送端: Some(发送端), 重放: 可重放.then(重放状态::default) }
    }

    pub(crate) fn 已连接(&self) -> bool {
        self.发送端.is_some()
    }

    pub(crate) fn 断开(&mut self) {
        self.发送端 = None;
    }

    pub(crate) fn 交接(&self) -> Option<通道交接> {
        let 重放 = self.重放.as_ref()?;
        Some(通道交接 { 待确认: 重放.待确认.iter().map(|内容| 内容.to_vec()).collect(), 已确认: 重放.已确认, 已接收: 重放.已接收 })
    }

    pub(crate) fn 恢复(交接: Option<通道交接>) -> Self {
        let 重放 = 交接.map(|记录| 重放状态 { 待确认: 记录.待确认.into_iter().map(Bytes::from).collect(), 已确认: 记录.已确认, 已接收: 记录.已接收 });
        Self { 发送端: None, 重放 }
    }

    pub(crate) fn 全部已确认(&self) -> bool {
        self.重放.as_ref().is_none_or(|重放| 重放.待确认.is_empty())
    }

    pub(crate) fn 仅接收确认<消息: DeserializeOwned>(&mut self, 解密端: &mut Option<StreamOpener>, 数据: &[u8]) -> crate::Result<()> {
        if let Some(重放) = &mut self.重放 && let 可靠消息::<消息>::确认(序号) = open_message(解密端, 数据)? {
            重放.确认(序号)?;
        }
        Ok(())
    }

    pub(crate) fn 重接(&mut self, 发送端: UnboundedSender<Bytes>) -> crate::Result<()> {
        let Some(重放) = &self.重放 else {
            return Err("此连接未启用重放".into());
        };
        if self.已连接() {
            return Err("旧连接仍有效，拒绝接入".into());
        }
        for 消息 in &重放.待确认 {
            发送端.send(消息.clone()).map_err(|_| "重放连接已关闭")?;
        }
        self.发送端 = Some(发送端);
        Ok(())
    }

    pub(crate) fn 发送(&mut self, 消息: &impl Serialize) {
        let 数据: Bytes = if let Some(重放) = &mut self.重放 {
            let 序号 = 重放.已确认 + 重放.待确认.len() as u64 + 1;
            let 数据: Bytes = serialize(&可靠消息::有序 { 序号, 内容: 消息 }).unwrap().into();
            重放.待确认.push_back(数据.clone());
            数据
        } else if self.已连接() {
            serialize(消息).unwrap().into()
        } else {
            return;
        };
        if let Some(发送端) = &self.发送端 {
            let _ = 发送端.send(数据);
        }
    }

    pub(crate) fn 接收<消息: DeserializeOwned>(&mut self, 解密端: &mut Option<StreamOpener>, 数据: &[u8]) -> crate::Result<Option<消息>> {
        let Some(重放) = &mut self.重放 else {
            return open_message(解密端, 数据).map(Some);
        };
        match open_message(解密端, 数据)? {
            可靠消息::确认(序号) => {
                重放.确认(序号)?;
                Ok(None)
            }
            可靠消息::有序 { 序号, 内容 } => {
                if 序号 == 0 || 序号 > 重放.已接收 + 1 {
                    return Err("收到不连续的消息序号".into());
                }
                let 新消息 = 序号 > 重放.已接收;
                if 新消息 {
                    重放.已接收 = 序号;
                }
                if let Some(发送端) = &self.发送端 {
                    let _ = 发送端.send(serialize(&可靠消息::<()>::确认(重放.已接收))?.into());
                }
                Ok(新消息.then_some(内容))
            }
        }
    }
}

#[cfg(test)]
mod 测试 {
    use super::*;
    use tokio::sync::mpsc::unbounded_channel;

    #[test]
    fn 确认丢失时重放但不重复处理并保留离线消息() {
        let (任务发送端, mut 任务接收端) = unbounded_channel();
        let (确认发送端, 没收到的确认) = unbounded_channel();
        let mut 工作者 = 发送通道::new(任务发送端, true);
        let mut 服务端 = 发送通道::new(确认发送端, true);
        工作者.发送(&42u32);
        assert_eq!(服务端.接收(&mut None, &任务接收端.try_recv().unwrap()).unwrap(), Some(42u32));
        drop(没收到的确认);
        工作者.断开();
        服务端.发送(&81u32);
        let 交接 = serialize(&服务端.交接().unwrap()).unwrap();
        drop(服务端);
        let mut 服务端 = 发送通道::恢复(Some(crate::comm::deserialize(&交接).unwrap()));
        工作者.发送(&43u32);

        let (新任务发送端, mut 新任务接收端) = unbounded_channel();
        let (新确认发送端, mut 新确认接收端) = unbounded_channel();
        工作者.重接(新任务发送端).unwrap();
        服务端.重接(新确认发送端).unwrap();
        assert_eq!(工作者.接收(&mut None, &新确认接收端.try_recv().unwrap()).unwrap(), Some(81u32));
        assert_eq!(服务端.接收::<u32>(&mut None, &新任务接收端.try_recv().unwrap()).unwrap(), None);
        assert_eq!(服务端.接收(&mut None, &新任务接收端.try_recv().unwrap()).unwrap(), Some(43u32));
        服务端.仅接收确认::<u32>(&mut None, &新任务接收端.try_recv().unwrap()).unwrap();
        assert!(服务端.全部已确认());
        assert!(!工作者.全部已确认());
        工作者.仅接收确认::<u32>(&mut None, &新确认接收端.try_recv().unwrap()).unwrap();
        assert!(!工作者.全部已确认());
        工作者.仅接收确认::<u32>(&mut None, &新确认接收端.try_recv().unwrap()).unwrap();
        assert!(工作者.全部已确认());
        工作者.断开();
        let (再次发送端, mut 再次接收端) = unbounded_channel();
        工作者.重接(再次发送端).unwrap();
        assert!(再次接收端.try_recv().is_err());
    }
}