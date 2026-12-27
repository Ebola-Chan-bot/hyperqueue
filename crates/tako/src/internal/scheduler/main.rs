use crate::internal::scheduler::mapping::create_task_mapping;
use crate::internal::scheduler::solver::SchedulingSolution;
use crate::internal::scheduler::{create_task_batches, run_scheduling_solver};
use crate::internal::server::comm::{Comm, CommSender, CommSenderRef};
use crate::internal::server::core::{Core, CoreRef};
use std::rc::Rc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio::time::sleep;

fn 调度显存妥协(core: &mut Core, comm: &mut impl Comm, now: Instant) {
    let 显存资源 = core.resource_map().create_resource_id_map().get_index("gpumem");
    let 有妥协 = {
        let 部分 = core.split();
        部分.task_queues.iter().filter(|队列| !队列.is_empty()).any(|队列| {
            let 请求 = 部分.request_map.get(队列.resource_rq_id);
            !请求.is_multi_node() && 部分.worker_map.get_workers().any(|节点| 节点.is_capable_to_run_rqv(请求, now) && 请求.requests().iter().any(|变体| 变体.显存妥协(&节点.resources)))
        })
    };
    if !有妥协 {
        return;
    }
    let mut 节点列表: Vec<_> = core.split().worker_map.get_workers().map(|节点| (std::cmp::Reverse(显存资源.map(|资源| 节点.resources.get(资源))), 节点.id)).collect();
    节点列表.sort_unstable();
    for (_, 节点编号) in 节点列表 {
        loop {
            let 选择 = {
                let 部分 = core.split();
                let 节点 = 部分.worker_map.get_worker(节点编号);
                let Some(分配) = 节点.sn_assignment() else { break; };
                部分.task_queues.iter().filter_map(|队列| {
                    let 优先级 = 队列.top_priority()?;
                    let 请求 = 部分.request_map.get(队列.resource_rq_id);
                    if 请求.is_multi_node() || !节点.is_capable_to_run_rqv(请求, now) {
                        return None;
                    }
                    请求.requests_with_ids().find(|(变体编号, 变体)| !节点.blocked_requests.contains(&(队列.resource_rq_id, *变体编号)) && 分配.free_resources.is_capable_to_run_request(变体)).map(|(变体编号, 变体)| (优先级.显存排序键(变体.显存妥协(&节点.resources)), 队列.resource_rq_id, 变体编号))
                }).max_by_key(|候选| 候选.0)
            };
            let Some((_, 请求编号, 变体编号)) = 选择 else { break; };
            let mut 方案 = SchedulingSolution::default();
            方案.sn_counts.entry((请求编号, 变体编号)).or_default().insert(节点编号, 1);
            create_task_mapping(core, 方案).send_messages(core, comm);
        }
    }
}

pub(crate) async fn scheduler_loop(
    core_ref: CoreRef,
    comm_ref: CommSenderRef,
    scheduler_wakeup: Rc<Notify>,
    minimum_delay: Duration,
) {
    let mut last_schedule = Instant::now().checked_sub(minimum_delay * 2).unwrap();
    loop {
        scheduler_wakeup.notified().await;
        let mut now = Instant::now();
        if !comm_ref.get().get_scheduling_flag() {
            last_schedule = now;
            continue;
        }
        let since_last_schedule = now - last_schedule;
        if minimum_delay > since_last_schedule {
            sleep(minimum_delay - since_last_schedule).await;
            now = Instant::now();
        }
        if !comm_ref.get_mut().get_scheduling_flag() {
            last_schedule = now;
            continue;
        }
        while matches!(
            run_scheduling(&mut core_ref.get_mut(), &mut comm_ref.get_mut(), now),
            SchedulerResult::NeedMoreCompute
        ) {
            sleep(minimum_delay).await;
            now = Instant::now();
        }
        comm_ref.get_mut().reset_scheduling_flag();
        last_schedule = Instant::now();
    }
}

pub(crate) enum SchedulerResult {
    Done,
    NeedMoreCompute,
    NoProgress,
}

pub(crate) fn run_scheduling_inner(
    core: &mut Core,
    comm: &mut impl Comm,
    now: Instant,
) -> SchedulerResult {
    调度显存妥协(core, comm, now);
    let batches = create_task_batches(core, now, None);
    let solution = run_scheduling_solver(core, now, &batches, None);
    let need_more_compute = if !solution.is_optimal {
        if solution.is_empty() {
            log::error!("Scheduler made no progress within given time limit");
            SchedulerResult::NoProgress
        } else {
            log::debug!("Scheduler dispatched a non-optimal placement this round");
            SchedulerResult::NeedMoreCompute
        }
    } else {
        SchedulerResult::Done
    };
    let mapping = create_task_mapping(core, solution);
    mapping.send_messages(core, comm);
    need_more_compute
}

pub(crate) fn run_scheduling(
    core: &mut Core,
    comm: &mut CommSender,
    now: Instant,
) -> SchedulerResult {
    if core.禁止派发() {
        return SchedulerResult::NoProgress;
    }
    trace_time!(
        "scheduler",
        "run_scheduling_inner",
        run_scheduling_inner(core, comm, now)
    )
}
