use serde::{Deserialize, Serialize};
use std::fmt;

use crate::internal::common::error::DsError;
use crate::internal::common::resources::{NumOfNodes, ResourceAmount, ResourceId};

use crate::ResourceVariantId;
use crate::internal::server::workerload::WorkerResources;
use crate::resources::ResourceIdMap;
use smallvec::{SmallVec, smallvec};
use std::time::Duration;

#[derive(Serialize, Deserialize, Debug, Clone, Hash, Eq, PartialEq)]
pub enum AllocationRequest {
    Compact(ResourceAmount),
    Tight(ResourceAmount),
    Scatter(ResourceAmount),
    ForceCompact(ResourceAmount),
    ForceTight(ResourceAmount),
    All,
    显存范围(ResourceAmount, ResourceAmount),
}

impl AllocationRequest {
    pub fn validate(&self) -> crate::Result<()> {
        if let Self::显存范围(下限, 上限) = self && (下限.is_zero() || 下限 > 上限) {
            return Err(DsError::GenericError("显存范围必须满足 0 < 下限 <= 上限".into()));
        }
        if self.amount_or_none_if_all().is_some_and(|a| a.is_zero()) {
            Err(DsError::GenericError(
                "Zero resources cannot be requested".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    pub fn min_amount(&self) -> ResourceAmount {
        self.amount(ResourceAmount::ONE)
    }

    pub fn amount_or_none_if_all(&self) -> Option<ResourceAmount> {
        match self {
            AllocationRequest::Compact(amount)
            | AllocationRequest::ForceCompact(amount)
            | AllocationRequest::Tight(amount)
            | AllocationRequest::ForceTight(amount)
            | AllocationRequest::Scatter(amount) => Some(*amount),
            AllocationRequest::显存范围(下限, _) => Some(*下限),
            AllocationRequest::All => None,
        }
    }

    pub fn amount_is_all(&self) -> bool {
        matches!(self, AllocationRequest::All)
    }

    pub fn amount(&self, all: ResourceAmount) -> ResourceAmount {
        match self {
            AllocationRequest::Compact(amount)
            | AllocationRequest::ForceCompact(amount)
            | AllocationRequest::Tight(amount)
            | AllocationRequest::ForceTight(amount)
            | AllocationRequest::Scatter(amount) => *amount,
            AllocationRequest::显存范围(下限, _) => *下限,
            AllocationRequest::All => all,
        }
    }

    pub fn is_relevant_for_coupling(&self) -> bool {
        match self {
            AllocationRequest::Compact(_)
            | AllocationRequest::ForceCompact(_)
            | AllocationRequest::Tight(_)
            | AllocationRequest::ForceTight(_) => true,
            AllocationRequest::Scatter(_) | AllocationRequest::All | AllocationRequest::显存范围(_, _) => false,
        }
    }

    pub fn is_forced(&self) -> bool {
        match self {
            AllocationRequest::ForceCompact(_) | AllocationRequest::ForceTight(_) => true,
            AllocationRequest::Compact(_)
            | AllocationRequest::Tight(_)
            | AllocationRequest::Scatter(_)
            | AllocationRequest::显存范围(_, _)
            | AllocationRequest::All => false,
        }
    }
}

impl fmt::Display for AllocationRequest {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AllocationRequest::Compact(amount) => write!(f, "{amount} compact"),
            AllocationRequest::ForceCompact(amount) => write!(f, "{amount} compact!"),
            AllocationRequest::Tight(amount) => write!(f, "{amount} tight"),
            AllocationRequest::ForceTight(amount) => write!(f, "{amount} tight!"),
            AllocationRequest::Scatter(amount) => write!(f, "{amount} scatter"),
            AllocationRequest::All => write!(f, "all"),
            AllocationRequest::显存范围(下限, 上限) => write!(f, "{下限}:{上限}"),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Hash, Eq, PartialEq)]
pub struct ResourceAllocRequest {
    pub resource_id: ResourceId,
    pub request: AllocationRequest,
}

pub type ResourceRequestEntries = SmallVec<[ResourceAllocRequest; 3]>;
pub type TimeRequest = Duration;

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Hash, Eq, PartialEq)]
pub struct ResourceWeight(u32);

impl ResourceWeight {
    pub fn try_from(value: f32) -> crate::Result<Self> {
        if value <= 0.0 {
            return Err(crate::Error::GenericError(
                "Resource weight has to be positive number".into(),
            ));
        }
        Ok(ResourceWeight((value * 10_000f32).round() as u32))
    }
    pub fn is_default(&self) -> bool {
        self.0 == 10_000
    }
    pub fn as_f64(&self) -> f64 {
        self.0 as f64 / 10_000.0
    }
    pub fn as_f32(&self) -> f32 {
        self.0 as f32 / 10_000.0
    }
}

impl Default for ResourceWeight {
    fn default() -> Self {
        ResourceWeight(10_000)
    }
}

#[derive(Default, Serialize, Deserialize, Debug, Clone, Hash, Eq, PartialEq)]
pub struct ResourceRequest {
    n_nodes: NumOfNodes,

    resources: ResourceRequestEntries,

    /// Minimal remaining time of the worker lifetime needed to START the task
    /// !!! Do not confuse with time_limit.
    /// If task is started and task is running, it is not stopped if
    /// it consumes more. If you need this, see time_limit in task configuration
    /// On worker with not defined lifetime, this resource is always satisfied.
    #[serde(default)]
    min_time: TimeRequest,

    weight: ResourceWeight,
    #[serde(default)]
    显卡资源: Option<ResourceId>,
}

impl ResourceRequest {
    pub fn new(
        n_nodes: NumOfNodes,
        time: TimeRequest,
        mut resources: ResourceRequestEntries,
        weight: ResourceWeight,
    ) -> ResourceRequest {
        resources.sort_unstable_by_key(|r| r.resource_id);
        ResourceRequest {
            n_nodes,
            resources,
            min_time: time,
            weight,
            显卡资源: None,
        }
    }

    pub fn weight(&self) -> ResourceWeight {
        self.weight
    }

    pub(crate) fn 设置显卡资源(&mut self, 显卡资源: Option<ResourceId>) {
        self.显卡资源 = 显卡资源;
    }

    fn 显存低于边界(&self, 节点资源: &WorkerResources, 检查上限: bool) -> bool {
        let 任务卡数 = self.显卡资源.and_then(|资源| self.get_amount(资源)).map(|数量| 数量.total_fractions() as u128).unwrap_or(1).max(1);
        let 节点卡数 = self.显卡资源.map(|资源| 节点资源.get(资源).total_fractions() as u128).unwrap_or(1).max(1);
        self.resources.iter().any(|资源| {
            if let AllocationRequest::显存范围(下限, 上限) = 资源.request {
                let 边界 = if 检查上限 { 上限 } else { 下限 };
                return 节点资源.get(资源.resource_id).total_fractions() as u128 * 任务卡数 < 边界.total_fractions() as u128 * 节点卡数;
            }
            false
        })
    }

    pub(crate) fn 显存妥协(&self, 节点资源: &WorkerResources) -> bool {
        self.显存低于边界(节点资源, true)
    }

    pub(crate) fn 显存不足(&self, 节点资源: &WorkerResources) -> bool {
        self.显存低于边界(节点资源, false)
    }

    pub fn is_multi_node(&self) -> bool {
        self.n_nodes > 0
    }

    pub fn n_nodes(&self) -> NumOfNodes {
        self.n_nodes
    }

    pub fn min_time(&self) -> TimeRequest {
        self.min_time
    }

    pub fn entries(&self) -> &ResourceRequestEntries {
        &self.resources
    }

    pub fn get_amount(&self, r_id: ResourceId) -> Option<ResourceAmount> {
        self.resources
            .iter()
            .find(|r| r.resource_id == r_id)
            .map(|e| e.request.amount_or_none_if_all())
            .unwrap_or(Some(ResourceAmount::ZERO))
    }

    pub fn validate(&self) -> crate::Result<()> {
        if self.resources.is_empty() && self.n_nodes == 0 {
            return Err("Resource request is empty".into());
        }
        for entry in &self.resources {
            entry.request.validate()?;
        }
        for pair in self.resources.windows(2) {
            if pair[0].resource_id >= pair[1].resource_id {
                return Err("Request are not sorted or unique".into());
            }
        }
        Ok(())
    }

    pub fn to_gateway(&self, resource_map: &ResourceIdMap) -> crate::gateway::ResourceRequest {
        crate::gateway::ResourceRequest {
            n_nodes: self.n_nodes,
            resources: self
                .resources
                .iter()
                .map(|r| crate::gateway::ResourceRequestEntry {
                    resource: resource_map.get_name(r.resource_id).unwrap().to_string(),
                    policy: r.request.clone(),
                })
                .collect(),
            min_time: self.min_time,
            weight: self.weight,
        }
    }
}

#[derive(Default, Serialize, Deserialize, Debug, Clone, PartialEq, Eq, Hash)]
pub struct ResourceRequestVariants {
    variants: SmallVec<[ResourceRequest; 1]>,
}

impl ResourceRequestVariants {
    pub fn new(variants: SmallVec<[ResourceRequest; 1]>) -> Self {
        ResourceRequestVariants { variants }
    }

    pub fn new_simple(rq: ResourceRequest) -> ResourceRequestVariants {
        ResourceRequestVariants::new(smallvec![rq])
    }

    pub fn new_cpu1() -> ResourceRequestVariants {
        Self::new_simple(ResourceRequest::new(
            0,
            TimeRequest::new(0, 0),
            smallvec![ResourceAllocRequest {
                resource_id: crate::resources::CPU_RESOURCE_ID,
                request: AllocationRequest::Compact(ResourceAmount::ONE),
            }],
            ResourceWeight::default(),
        ))
    }

    pub fn find_index(&self, rq: &ResourceRequest) -> Option<usize> {
        if self.variants.len() == 1 {
            Some(0)
        } else {
            self.variants.iter().position(|r| r == rq)
        }
    }

    pub fn is_trivial(&self) -> bool {
        self.variants.len() == 1
    }

    pub fn trivial_request(&self) -> Option<&ResourceRequest> {
        if self.variants.len() == 1 {
            Some(&self.variants[0])
        } else {
            None
        }
    }

    // Temporary code for migration, eventually this should be removed from the code base
    pub fn unwrap_first(&self) -> &ResourceRequest {
        assert_eq!(self.variants.len(), 1);
        &self.variants[0]
    }

    pub fn requests(&self) -> &[ResourceRequest] {
        &self.variants
    }

    #[inline]
    pub fn get(&self, variant: ResourceVariantId) -> &ResourceRequest {
        &self.variants[variant.as_usize()]
    }

    pub fn requests_with_ids(&self) -> impl Iterator<Item = (ResourceVariantId, &ResourceRequest)> {
        self.variants
            .iter()
            .enumerate()
            .map(|(i, rq)| (ResourceVariantId::new(i as u8), rq))
    }

    pub fn variant_ids(&self) -> impl Iterator<Item = ResourceVariantId> {
        (0u8..self.variants.len() as u8).map(ResourceVariantId::new)
    }

    pub fn validate(&self) -> crate::Result<()> {
        if self.variants.is_empty() {
            return Err("Resource are empty".into());
        }
        if self.variants.len() > 32 {
            return Err("Too many resource variants".into());
        }
        let is_multi_node = self.variants[0].is_multi_node();
        for rq in &self.variants {
            rq.validate()?;
            if is_multi_node != rq.is_multi_node() {
                return Err("Resources mixes multi-node and non-multi-node requests".into());
            }
        }
        Ok(())
    }

    pub fn is_multi_node(&self) -> bool {
        self.variants[0].is_multi_node()
    }

    pub fn filter_runnable(&self, resources: &WorkerResources) -> Self {
        let variants: SmallVec<[ResourceRequest; 1]> = self
            .variants
            .iter()
            .filter(|rq| resources.is_capable_to_run_request(rq))
            .cloned()
            .collect();
        assert!(!variants.is_empty()); // Valid variants are non empty
        ResourceRequestVariants { variants }
    }

    pub fn min_time(&self) -> TimeRequest {
        self.variants
            .iter()
            .map(|v| v.min_time)
            .min()
            .unwrap_or(Duration::new(0, 0))
    }

    pub fn to_gateway(
        &self,
        resource_map: &ResourceIdMap,
    ) -> crate::gateway::ResourceRequestVariants {
        crate::gateway::ResourceRequestVariants {
            variants: self
                .variants
                .iter()
                .map(|r| r.to_gateway(resource_map))
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::internal::tests::utils::resources::ResBuilder;
    use crate::resources::ResourceRequestVariants;

    impl ResourceRequestVariants {
        pub fn add_varint(&mut self, builder: ResBuilder) {
            self.variants.push(builder.finish())
        }
    }

    #[test]
    fn test_resource_request_validate() {
        let rq = ResBuilder::default()
            .add_all(0)
            .add(10, 4)
            .add(7, 6)
            .add(10, 6)
            .finish();
        assert!(rq.validate().is_err())
    }
}
