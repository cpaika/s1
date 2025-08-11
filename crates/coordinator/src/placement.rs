use common::{
    BlobId, EdgeObjectError, NodeId, PlacementStrategy, ShardIndex,
};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use tracing::{debug, warn};

pub struct PlacementEngine {
    strategy: PlacementStrategy,
    storage_nodes: Vec<NodeId>,
    node_health: HashMap<NodeId, bool>,
}

impl PlacementEngine {
    pub fn new(strategy: PlacementStrategy, storage_nodes: Vec<NodeId>) -> Self {
        let node_health = storage_nodes.iter()
            .map(|node| (node.clone(), true))
            .collect();

        Self {
            strategy,
            storage_nodes,
            node_health,
        }
    }

    pub fn update_node_health(&mut self, node_id: &NodeId, healthy: bool) {
        if let Some(health) = self.node_health.get_mut(node_id) {
            if *health != healthy {
                debug!(node_id = %node_id, healthy = %healthy, "Node health changed");
                *health = healthy;
            }
        } else {
            warn!(node_id = %node_id, "Unknown node reported health status");
        }
    }

    pub fn get_healthy_nodes(&self) -> Vec<NodeId> {
        self.storage_nodes.iter()
            .filter(|node| *self.node_health.get(*node).unwrap_or(&false))
            .cloned()
            .collect()
    }

    pub fn can_satisfy_placement(&self) -> bool {
        let healthy_count = self.get_healthy_nodes().len();
        healthy_count >= (self.strategy.k + self.strategy.m) as usize
    }

    pub fn select_nodes_for_object(&self, blob_id: &BlobId) -> Result<HashMap<ShardIndex, NodeId>, EdgeObjectError> {
        let healthy_nodes = self.get_healthy_nodes();
        let required_nodes = (self.strategy.k + self.strategy.m) as usize;

        if healthy_nodes.len() < required_nodes {
            return Err(EdgeObjectError::InsufficientNodes {
                k: self.strategy.k,
                m: self.strategy.m,
                available: healthy_nodes.len(),
            });
        }

        // Use deterministic placement based on blob_id to ensure consistent placement
        // even if coordinator restarts
        let mut hasher = Sha256::new();
        hasher.update(blob_id.as_bytes());
        hasher.update(b"placement_seed");
        let hash = hasher.finalize();
        
        // Convert hash to seed for deterministic shuffling
        let seed = u64::from_be_bytes([
            hash[0], hash[1], hash[2], hash[3],
            hash[4], hash[5], hash[6], hash[7],
        ]);

        // Select nodes deterministically using the hash
        let mut selected_nodes = Vec::new();
        let mut available_nodes = healthy_nodes;
        
        for i in 0..required_nodes {
            let index = ((seed.wrapping_mul(i as u64 + 1)) as usize) % available_nodes.len();
            selected_nodes.push(available_nodes.remove(index));
        }

        // Map shards to nodes
        let mut shard_map = HashMap::new();
        for (shard_index, node_id) in selected_nodes.into_iter().enumerate() {
            shard_map.insert(shard_index as ShardIndex, node_id);
        }

        debug!(
            blob_id = %blob_id,
            shard_count = %shard_map.len(),
            "Selected nodes for object placement"
        );

        Ok(shard_map)
    }

    pub fn get_nodes_for_read(&self, shard_map: &HashMap<ShardIndex, NodeId>) -> HashMap<ShardIndex, NodeId> {
        // Return all healthy nodes that have shards
        shard_map.iter()
            .filter(|(_, node_id)| *self.node_health.get(*node_id).unwrap_or(&false))
            .map(|(shard_index, node_id)| (*shard_index, node_id.clone()))
            .collect()
    }

    pub fn identify_missing_shards(
        &self,
        shard_map: &HashMap<ShardIndex, NodeId>,
        available_shards: &[ShardIndex],
    ) -> Vec<ShardIndex> {
        let available_set: HashSet<ShardIndex> = available_shards.iter().cloned().collect();
        let total_shards = self.strategy.k + self.strategy.m;
        
        (0..total_shards)
            .filter(|shard_index| !available_set.contains(shard_index))
            .collect()
    }

    pub fn can_reconstruct(&self, available_shards: &[ShardIndex]) -> bool {
        available_shards.len() >= self.strategy.k as usize
    }

    pub fn select_repair_targets(
        &self,
        missing_shards: &[ShardIndex],
        exclude_nodes: &HashSet<NodeId>,
    ) -> Result<HashMap<ShardIndex, NodeId>, EdgeObjectError> {
        let healthy_nodes: Vec<NodeId> = self.get_healthy_nodes()
            .into_iter()
            .filter(|node| !exclude_nodes.contains(node))
            .collect();

        if healthy_nodes.len() < missing_shards.len() {
            return Err(EdgeObjectError::InsufficientNodes {
                k: self.strategy.k,
                m: self.strategy.m,
                available: healthy_nodes.len(),
            });
        }

        let mut repair_map = HashMap::new();
        for (i, &shard_index) in missing_shards.iter().enumerate() {
            if i < healthy_nodes.len() {
                repair_map.insert(shard_index, healthy_nodes[i].clone());
            }
        }

        debug!(
            missing_shards = ?missing_shards,
            repair_targets = ?repair_map,
            "Selected repair targets"
        );

        Ok(repair_map)
    }

    pub fn get_strategy(&self) -> &PlacementStrategy {
        &self.strategy
    }

    pub fn get_storage_nodes(&self) -> &[NodeId] {
        &self.storage_nodes
    }

    pub fn add_storage_node(&mut self, node_id: NodeId) {
        if !self.storage_nodes.contains(&node_id) {
            self.storage_nodes.push(node_id.clone());
            self.node_health.insert(node_id.clone(), true);
            debug!(node_id = %node_id, "Added storage node");
        }
    }

    pub fn remove_storage_node(&mut self, node_id: &NodeId) {
        self.storage_nodes.retain(|n| n != node_id);
        self.node_health.remove(node_id);
        debug!(node_id = %node_id, "Removed storage node");
    }

    // Calculate optimal data/parity ratio for available nodes
    pub fn recommend_placement(node_count: usize) -> PlacementStrategy {
        match node_count {
            3 => PlacementStrategy { k: 2, m: 1 },
            4 => PlacementStrategy { k: 2, m: 2 },
            5 => PlacementStrategy { k: 3, m: 2 },
            6 => PlacementStrategy { k: 4, m: 2 },
            n if n >= 7 => PlacementStrategy { k: (n / 2) as u16, m: (n / 3).max(2) as u16 },
            _ => PlacementStrategy { k: 1, m: 1 }, // Minimum viable configuration
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_placement_engine_creation() {
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec!["node1".to_string(), "node2".to_string(), "node3".to_string()];
        let engine = PlacementEngine::new(strategy, nodes.clone());

        assert_eq!(engine.get_strategy().k, 2);
        assert_eq!(engine.get_strategy().m, 1);
        assert_eq!(engine.get_storage_nodes(), &nodes);
        assert!(engine.can_satisfy_placement());
    }

    #[test]
    fn test_node_health_management() {
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec!["node1".to_string(), "node2".to_string(), "node3".to_string()];
        let mut engine = PlacementEngine::new(strategy, nodes);

        // All nodes should start healthy
        assert_eq!(engine.get_healthy_nodes().len(), 3);
        assert!(engine.can_satisfy_placement());

        // Mark one node unhealthy
        engine.update_node_health(&"node1".to_string(), false);
        assert_eq!(engine.get_healthy_nodes().len(), 2);
        assert!(!engine.can_satisfy_placement()); // Need 3 for k=2, m=1

        // Mark node healthy again
        engine.update_node_health(&"node1".to_string(), true);
        assert_eq!(engine.get_healthy_nodes().len(), 3);
        assert!(engine.can_satisfy_placement());
    }

    #[test]
    fn test_object_placement() {
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec!["node1".to_string(), "node2".to_string(), "node3".to_string()];
        let engine = PlacementEngine::new(strategy, nodes);

        let blob_id = "test_blob_id".to_string();
        let shard_map = engine.select_nodes_for_object(&blob_id).unwrap();

        // Should have exactly 3 shards (k=2 + m=1)
        assert_eq!(shard_map.len(), 3);

        // Should have shards 0, 1, 2
        for shard_index in 0..3 {
            assert!(shard_map.contains_key(&shard_index));
        }

        // All selected nodes should be different
        let mut selected_nodes: Vec<_> = shard_map.values().collect();
        selected_nodes.sort();
        selected_nodes.dedup();
        assert_eq!(selected_nodes.len(), 3);
    }

    #[test]
    fn test_deterministic_placement() {
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec!["node1".to_string(), "node2".to_string(), "node3".to_string()];
        let engine = PlacementEngine::new(strategy, nodes);

        let blob_id = "test_blob_id".to_string();
        
        // Multiple calls should return the same placement
        let shard_map1 = engine.select_nodes_for_object(&blob_id).unwrap();
        let shard_map2 = engine.select_nodes_for_object(&blob_id).unwrap();
        
        assert_eq!(shard_map1, shard_map2);
    }

    #[test]
    fn test_insufficient_nodes() {
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec!["node1".to_string(), "node2".to_string()]; // Only 2 nodes, need 3
        let engine = PlacementEngine::new(strategy, nodes);

        let blob_id = "test_blob_id".to_string();
        let result = engine.select_nodes_for_object(&blob_id);
        assert!(result.is_err());
        assert!(matches!(result, Err(EdgeObjectError::InsufficientNodes { .. })));
    }

    #[test]
    fn test_missing_shard_identification() {
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec!["node1".to_string(), "node2".to_string(), "node3".to_string()];
        let engine = PlacementEngine::new(strategy, nodes);

        let shard_map: HashMap<ShardIndex, NodeId> = [
            (0, "node1".to_string()),
            (1, "node2".to_string()),
            (2, "node3".to_string()),
        ].iter().cloned().collect();

        // All shards available
        let available_shards = vec![0, 1, 2];
        let missing = engine.identify_missing_shards(&shard_map, &available_shards);
        assert!(missing.is_empty());

        // One shard missing
        let available_shards = vec![0, 2];
        let missing = engine.identify_missing_shards(&shard_map, &available_shards);
        assert_eq!(missing, vec![1]);

        // Multiple shards missing
        let available_shards = vec![0];
        let missing = engine.identify_missing_shards(&shard_map, &available_shards);
        assert_eq!(missing, vec![1, 2]);
    }

    #[test]
    fn test_can_reconstruct() {
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec!["node1".to_string(), "node2".to_string(), "node3".to_string()];
        let engine = PlacementEngine::new(strategy, nodes);

        // With k=2, need at least 2 shards
        assert!(engine.can_reconstruct(&[0, 1, 2])); // All shards
        assert!(engine.can_reconstruct(&[0, 1])); // Exactly k shards
        assert!(engine.can_reconstruct(&[0, 2])); // k shards, different combination
        assert!(!engine.can_reconstruct(&[0])); // Only 1 shard, need 2
        assert!(!engine.can_reconstruct(&[])); // No shards
    }

    #[test]
    fn test_repair_target_selection() {
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec!["node1".to_string(), "node2".to_string(), "node3".to_string(), "node4".to_string()];
        let engine = PlacementEngine::new(strategy, nodes);

        let missing_shards = vec![1, 2];
        let exclude_nodes = ["node1".to_string()].iter().cloned().collect();

        let repair_map = engine.select_repair_targets(&missing_shards, &exclude_nodes).unwrap();
        
        assert_eq!(repair_map.len(), 2);
        assert!(repair_map.contains_key(&1));
        assert!(repair_map.contains_key(&2));
        
        // Should not include excluded node
        for node_id in repair_map.values() {
            assert_ne!(node_id, "node1");
        }
    }

    #[test]
    fn test_placement_recommendations() {
        assert_eq!(PlacementEngine::recommend_placement(3), PlacementStrategy { k: 2, m: 1 });
        assert_eq!(PlacementEngine::recommend_placement(4), PlacementStrategy { k: 2, m: 2 });
        assert_eq!(PlacementEngine::recommend_placement(5), PlacementStrategy { k: 3, m: 2 });
        assert_eq!(PlacementEngine::recommend_placement(6), PlacementStrategy { k: 4, m: 2 });
        assert_eq!(PlacementEngine::recommend_placement(9), PlacementStrategy { k: 4, m: 3 });
    }

    #[test]
    fn test_node_management() {
        let strategy = PlacementStrategy { k: 2, m: 1 };
        let nodes = vec!["node1".to_string(), "node2".to_string()];
        let mut engine = PlacementEngine::new(strategy, nodes);

        assert_eq!(engine.get_storage_nodes().len(), 2);
        assert!(!engine.can_satisfy_placement());

        // Add a node
        engine.add_storage_node("node3".to_string());
        assert_eq!(engine.get_storage_nodes().len(), 3);
        assert!(engine.can_satisfy_placement());

        // Remove a node
        engine.remove_storage_node(&"node1".to_string());
        assert_eq!(engine.get_storage_nodes().len(), 2);
        assert!(!engine.can_satisfy_placement());
    }
}