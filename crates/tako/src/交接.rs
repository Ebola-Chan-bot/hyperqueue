use super::ServerRef;
use crate::gateway::{DrainMode, LostWorkerReason};
use crate::internal::server::core::Core;
use crate::internal::server::task::TaskRuntimeState;
use crate::internal::server::worker::{MnRole, Worker};
use crate::internal::transfer::重放::通道交接;
use crate::resources::{ResourceRqId, ResourceRqMap};
use crate::worker::WorkerConfiguration;
use crate::{InstanceId, Map, ResourceVariantId, Set, TaskId, WorkerId};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant, SystemTime};

#[derive(Serialize, Deserialize)]
struct 工作者交接 {
    标识: Option<[u8; 16]>,
    注册回复: Option<Vec<u8>>,
    通道: Option<通道交接>,
    配置: WorkerConfiguration,
    剩余时间: Option<Duration>,
    停止: Option<LostWorkerReason>,
    排空: Option<DrainMode>,
    撤回中: Vec<TaskId>,
    保留: bool,
    屏蔽: Set<(ResourceRqId, ResourceVariantId)>,
    主节点已启动: bool,
}

#[derive(Serialize, Deserialize)]
struct 任务交接 {
    实例: InstanceId,
    失败次数: u32,
    请求: ResourceRqId,
    状态: TaskRuntimeState,
}

#[derive(Serialize, Deserialize)]
pub struct 调度交接 {
    时间: SystemTime,
    资源: Vec<String>,
    请求: ResourceRqMap,
    工作者: Map<WorkerId, 工作者交接>,
    任务: Map<TaskId, 任务交接>,
    转派: Map<TaskId, (WorkerId, ResourceVariantId)>,
}

impl 调度交接 {
    pub fn 运行实例(&self, 编号: TaskId, 实例: InstanceId, 工作者: &[WorkerId], 变体: ResourceVariantId) -> bool {
        let Some(记录) = self.任务.get(&编号) else { return false };
        if 记录.实例 != 实例 {
            return false;
        }
        match &记录.状态 {
            TaskRuntimeState::Running { worker_id, rv_id } => 工作者 == [*worker_id] && *rv_id == 变体,
            TaskRuntimeState::RunningMultiNode(节点) => 节点.as_slice() == 工作者 && 变体.as_num() == 0 && 节点.first().and_then(|主节点| self.工作者.get(主节点)).is_some_and(|记录| 记录.主节点已启动),
            _ => false,
        }
    }

    pub fn 预装资源(&self, 服务: &ServerRef) -> crate::Result<()> {
        let mut 核心 = 服务.core_ref.get_mut();
        for (序号, 名称) in self.资源.iter().enumerate() {
            if 核心.get_or_create_resource_id(名称).as_num() as usize != 序号 {
                return Err("交接资源编号冲突".into());
            }
        }
        for (序号, 请求) in self.请求.iter().enumerate() {
            let (编号, 新增) = 核心.resource_map_mut().get_or_create_rq_id(请求.clone());
            if !新增 || 编号.as_num() as usize != 序号 {
                return Err("交接请求编号冲突".into());
            }
            核心.split_mut().task_queues.add_task_queue();
        }
        Ok(())
    }

    pub fn 工作者配置(&self) -> impl Iterator<Item = (WorkerId, &WorkerConfiguration, Option<DrainMode>)> {
        self.工作者.iter().map(|(编号, 记录)| (*编号, &记录.配置, 记录.排空))
    }

    pub fn 恢复(self, 服务: &ServerRef, 已核实: &Set<TaskId>) -> crate::Result<()> {
        let mut 核心 = 服务.core_ref.get_mut();
        let mut 通信 = 服务.comm_ref.get_mut();
        let 现在 = Instant::now();
        let 间隔 = self.时间.elapsed().unwrap_or_default();
        if self.任务.len() != 核心.task_map().len() || self.请求.size() != 核心.get_resource_rq_map().size() {
            return Err("交接任务或资源请求与账本不符".into());
        }
        let 资源 = 核心.create_resource_map();
        let mut 停止原因 = Map::new();
        for (编号, 记录) in self.工作者 {
            if 记录.标识.is_none() || 记录.通道.is_none() || 记录.配置.resources.resources.iter().any(|项目| 资源.get_index(&项目.name).is_none()) {
                return Err("工作者交接配置不完整".into());
            }
            let mut 节点 = Worker::new(编号, 记录.配置, &资源, 现在);
            节点.重连标识 = 记录.标识;
            节点.注册回复 = 记录.注册回复.map(Into::into);
            节点.termination_time = 记录.剩余时间.map(|剩余| 现在 + 剩余.saturating_sub(间隔));
            节点.drain = 记录.排空;
            节点.drain_retracting = 记录.撤回中;
            节点.blocked_requests = 记录.屏蔽;
            节点.set_reservation(记录.保留);
            if let Some(原因) = 记录.停止 {
                停止原因.insert(编号, 原因);
            }
            核心.new_worker(节点);
            通信.恢复通道(编号, 记录.通道);
        }
        let 分区 = 核心.split_mut();
        for (编号, 记录) in self.任务 {
            let 任务 = 分区.task_map.find_task_mut(编号).ok_or("交接任务不在账本中")?;
            if 任务.resource_rq_id != 记录.请求 {
                return Err(format!("任务 {编号} 的资源请求与交接记录不符").into());
            }
            任务.instance_id = 记录.实例;
            任务.crash_counter = 记录.失败次数;
            if let TaskRuntimeState::Waiting { unfinished_deps: 依赖数 } = 记录.状态 {
                if !matches!(任务.state, TaskRuntimeState::Waiting { unfinished_deps } if unfinished_deps == 依赖数) {
                    return Err("交接任务的未完成依赖不一致".into());
                }
                continue;
            }
            if !任务.is_ready() {
                return Err("已分配任务仍存在未完成依赖".into());
            }
            let 队列 = 分区.task_queues.get_mut(记录.请求);
            let 请求 = 分区.request_map.get(记录.请求);
            if !matches!(记录.状态, TaskRuntimeState::Retracting { .. }) || self.转派.contains_key(&编号) {
                if !队列.remove_if_queued(编号, 任务.priority()) {
                    return Err("无法从就绪队列移除原分配".into());
                }
            }
            match &记录.状态 {
                TaskRuntimeState::Running { .. } if !已核实.contains(&编号) => return Err("账本未确认原运行实例".into()),
                TaskRuntimeState::RunningMultiNode(节点列表) => {
                    if 节点列表.is_empty() || !请求.is_multi_node() || 请求.unwrap_first().n_nodes() as usize != 节点列表.len() {
                        return Err("多节点任务的原始分配不完整".into());
                    }
                    for (位置, 节点编号) in 节点列表.iter().enumerate() {
                        let 节点 = 分区.worker_map.get_mut(节点编号).ok_or("未找到多节点任务的工作者")?;
                        if !节点.is_free() {
                            return Err("多节点任务占用冲突".into());
                        }
                        节点.set_mn_task(编号, 位置 == 0);
                        if 位置 == 0 && 已核实.contains(&编号) {
                            节点.set_mn_task_started(编号);
                        }
                    }
                }
                TaskRuntimeState::Prefilled { worker_id } => {
                    let 节点 = 分区.worker_map.get_mut(worker_id).ok_or("未找到预取任务的工作者")?;
                    节点.insert_prefill_task(编号);
                    队列.insert_prefill(编号, 任务.priority(), 分区.scheduler_state.config.proactive_filling_max as usize);
                }
                TaskRuntimeState::Retracting { worker_id } if !分区.worker_map.contains_key(worker_id) => return Err("未找到撤回任务的工作者".into()),
                TaskRuntimeState::Finished => return Err("已结束任务不能交接".into()),
                _ => {}
            }
            任务.state = 记录.状态;
            if let Some((节点编号, 变体)) = 任务.assigned_placement(&self.转派) {
                let 节点 = 分区.worker_map.get_mut(&节点编号).ok_or("任务分配的原工作者缺失")?;
                let 资源请求 = 请求.requests().get(变体.as_num() as usize).ok_or("任务资源变体不存在")?;
                if !节点.have_immediate_resources_for_rq(资源请求) {
                    return Err("交接任务资源占用冲突".into());
                }
                节点.insert_sn_task(编号, 资源请求);
            }
        }
        分区.scheduler_state.redirects = self.转派;
        let mut 待核对 = Map::new();
        for 节点 in 分区.worker_map.get_workers_mut() {
            if let Some(原因) = 停止原因.remove(&节点.id) {
                节点.set_stop(原因);
            }
            待核对.insert(节点.id, [0; 16]);
            节点.orphaned = true;
        }
        核心.交接待核对 = 待核对;
        Ok(())
    }
}

impl Core {
    pub(crate) fn 核对交接(&mut self, 工作者: WorkerId, 轮次: [u8; 16], 回报: Vec<(TaskId, InstanceId, ResourceVariantId, Vec<WorkerId>)>) -> crate::Result<()> {
        if self.交接待核对.get(&工作者) != Some(&轮次) {
            return Ok(());
        }
        let mut 应有任务 = Set::default();
        for 任务 in self.task_map().tasks() {
            match &任务.state {
                TaskRuntimeState::Running { worker_id, .. } if *worker_id == 工作者 => { 应有任务.insert(任务.id); }
                TaskRuntimeState::RunningMultiNode(节点) if 节点.first() == Some(&工作者) => { 应有任务.insert(任务.id); }
                _ => {}
            }
        }
        for (编号, 实例, 变体, 节点列表) in 回报 {
            if !应有任务.remove(&编号) {
                return Err(format!("工作者 {工作者} 回报了未知或重复运行任务 {编号}").into());
            }
            let 任务 = self.get_task(编号);
            let 匹配 = match &任务.state {
                TaskRuntimeState::Running { rv_id, .. } => *rv_id == 变体 && 节点列表.is_empty(),
                TaskRuntimeState::RunningMultiNode(节点) => 节点.as_slice() == 节点列表.as_slice() && 变体.as_num() == 0,
                _ => false,
            };
            if 任务.instance_id != 实例 || !匹配 {
                return Err(format!("任务 {编号} 的实例或分配与原工作者不符").into());
            }
        }
        if !应有任务.is_empty() {
            return Err(format!("工作者 {工作者} 缺少原运行实例").into());
        }
        self.交接待核对.remove(&工作者);
        log::info!("工作者 {工作者} 已确认原运行实例，尚待核对 {} 个工作者", self.交接待核对.len());
        Ok(())
    }
}

impl ServerRef {
    pub fn 导出交接(&self) -> 调度交接 {
        let 核心 = self.core_ref.get();
        let 通信 = self.comm_ref.get();
        let 现在 = Instant::now();
        let 工作者 = 核心.get_workers().map(|节点| (节点.id, 工作者交接 {
            标识: 节点.重连标识,
            注册回复: 节点.注册回复.as_ref().map(|回复| 回复.to_vec()),
            通道: 通信.交接通道(节点.id),
            配置: 节点.configuration.clone(),
            剩余时间: 节点.remaining_time(现在),
            停止: 节点.stop_reason.map(|(原因, _)| 原因),
            排空: 节点.drain,
            撤回中: 节点.drain_retracting.clone(),
            保留: 节点.is_reserved(),
            屏蔽: 节点.blocked_requests.clone(),
            主节点已启动: 节点.mn_assignment().is_some_and(|分配| matches!(分配.role, MnRole::Root { started: true })),
        })).collect();
        let 任务 = 核心.task_map().tasks().map(|任务| (任务.id, 任务交接 { 实例: 任务.instance_id, 失败次数: 任务.crash_counter, 请求: 任务.resource_rq_id, 状态: 任务.state.clone() })).collect();
        调度交接 { 时间: SystemTime::now(), 资源: 核心.create_resource_map().into_vec(), 请求: 核心.get_resource_rq_map().clone(), 工作者, 任务, 转派: 核心.split().scheduler_state.redirects.clone() }
    }
}