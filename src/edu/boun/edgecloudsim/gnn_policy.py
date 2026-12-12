"""
gnn_policy.py

GNN feature extractor for SB3 MaskablePPO.

Graph structure:
  Node 0: task node for the current task being scheduled
  Next nodes: one node per edge/cloud datacenter
  Last node: global system state

Each node has NUM_NODE_FEATURES=18 features: 15 content features and 3 role features.
Observation is flattened as node features followed by the adjacency matrix.
"""

import numpy as np
import torch
import torch.nn as nn
from stable_baselines3.common.torch_layers import BaseFeaturesExtractor
import gymnasium as gym


# ── Constants ──────────────────────────────────────────────────────────────────
NUM_TASK_TYPES = 7
TASK_TYPES = {
    "vae_encode": 0,
    "unet_denoise": 1,
    "sampler": 2,
    "vae_decode": 3,
    "lora_load": 4,
    "controlnet_load": 5,
    "base_model_load": 6,
}

NUM_NODE_CONTENT_FEATURES = 15
NUM_ROLE_FEATURES = 3
NUM_NODE_FEATURES = NUM_NODE_CONTENT_FEATURES + NUM_ROLE_FEATURES

ROLE_TASK = np.array([1.0, 0.0, 0.0], dtype=np.float32)
ROLE_DC = np.array([0.0, 1.0, 0.0], dtype=np.float32)
ROLE_GLOBAL = np.array([0.0, 0.0, 1.0], dtype=np.float32)

DC_EDGE = 3
DC_CLOUD = 4
DC_ID = 5
DC_ESTIMATED_LATENCY = 13
DC_ESTIMATED_COST = 14

TASK_MI_REFERENCE = 14_000.0

GLOBAL_EDGE_UTILIZATION = 0
GLOBAL_CLOUD_UTILIZATION = 1
GLOBAL_BUDGET_USED = 2
GLOBAL_REMAINING_BUDGET = 3
GLOBAL_ACTIVE_DAGS = 4


# Normalization helper functions
def clip_norm(value: float, divisor: float) -> float:
    return float(np.clip(value / divisor, 0.0, 1.0))


def reference_norm(value: float, reference: float) -> float:
    value = max(0.0, float(value))
    return value / (value + reference)


def safe_hash(value: str) -> float:
    return (abs(hash(value)) % 10000) / 10000.0


# Node features
def task_node_features(task: dict, budget: dict) -> np.ndarray:
    """15 content features for the task node."""
    task_type_str = task.get("taskType", "vae_encode")
    task_type_idx = TASK_TYPES.get(task_type_str, 0)
    task_type_onehot = np.zeros(NUM_TASK_TYPES, dtype=np.float32)
    task_type_onehot[task_type_idx] = 1.0

    features = np.zeros(NUM_NODE_CONTENT_FEATURES, dtype=np.float32)
    features[0] = reference_norm(task.get("mi", 0.0), TASK_MI_REFERENCE)
    features[1] = clip_norm(task.get("dataSizeBytes", 0.0), 1_073_741_824.0)
    features[2:9] = task_type_onehot  # 7 values
    features[9] = float(np.clip(budget.get("budgetFractionUsed", 0.0), 0.0, 1.0))
    features[10] = safe_hash(task.get("dagId", ""))
    return features


def dc_node_features(dc_id: int, is_edge: bool, candidate: dict = None,
                     latency_reference_ms: float = 10_000.0,
                     cost_reference: float = 0.001) -> np.ndarray:
    """DC identity and task-specific estimates; unused content slots stay zero."""
    features = np.zeros(NUM_NODE_CONTENT_FEATURES, dtype=np.float32)
    features[DC_EDGE] = 1.0 if is_edge else 0.0
    features[DC_CLOUD] = 0.0 if is_edge else 1.0
    features[DC_ID] = dc_id / 8.0
    if candidate is not None:
        features[DC_ESTIMATED_LATENCY] = reference_norm(candidate["estimatedLatencyMs"], latency_reference_ms)
        features[DC_ESTIMATED_COST] = reference_norm(candidate["estimatedCost"], cost_reference)
    return features


def global_node_features(cluster: dict, budget: dict, queue: dict) -> np.ndarray:
    """15 content features for the global node."""
    edge = cluster.get("edge", {})
    cloud = cluster.get("cloud", {})

    features = np.zeros(NUM_NODE_CONTENT_FEATURES, dtype=np.float32)
    features[GLOBAL_EDGE_UTILIZATION] = float(np.clip(edge.get("utilization", 0.0), 0.0, 1.0))
    features[GLOBAL_CLOUD_UTILIZATION] = float(np.clip(cloud.get("utilization", 0.0), 0.0, 1.0))
    features[GLOBAL_BUDGET_USED] = float(
        np.clip(budget.get("budgetFractionUsed", 0.0), 0.0, 1.0)
    )
    features[GLOBAL_REMAINING_BUDGET] = clip_norm(budget.get("remainingBudget", 0.0), 1800.0)
    features[GLOBAL_ACTIVE_DAGS] = clip_norm(queue.get("activeDagCount", 0), 1000.0)
    return features


def build_graph_obs(state: dict, num_edge_dc: int = 8, num_cloud_dc: int = 1) -> np.ndarray:
    """
    Build flattened graph observation from state dict.
    Returns array of shape (obs_dim,) = (num_nodes * 18 + num_nodes * num_nodes,)
    """
    num_dc = num_edge_dc + num_cloud_dc
    num_nodes = num_dc + 2          # DCs + task node + global node
    task_idx = 0
    global_idx = num_nodes - 1

    task = state.get("task", {})
    cluster = state.get("cluster", {})
    budget = state.get("budget", {})
    queue = state.get("queue", {})

    candidates = {(int(dc["tier"]), int(dc["dcId"])): dc
                  for dc in state.get("candidateDcs", [])}
    latency_reference_ms = float(budget.get("latencyReferenceMs", 0.0)) or 10_000.0
    cost_reference = float(budget.get("costReference", 0.0)) or 0.001

    node_features = np.zeros((num_nodes, NUM_NODE_FEATURES), dtype=np.float32)
    adjacency = np.eye(num_nodes, dtype=np.float32)  # self-loops

    node_features[task_idx, :NUM_NODE_CONTENT_FEATURES] = task_node_features(task, budget)
    node_features[task_idx, NUM_NODE_CONTENT_FEATURES:] = ROLE_TASK

    for dc_id in range(num_edge_dc):
        node_idx = dc_id + 1
        node_features[node_idx, :NUM_NODE_CONTENT_FEATURES] = dc_node_features(
            dc_id, is_edge=True, candidate=candidates.get((0, dc_id)),
            latency_reference_ms=latency_reference_ms,
            cost_reference=cost_reference)
        node_features[node_idx, NUM_NODE_CONTENT_FEATURES:] = ROLE_DC
        adjacency[task_idx, node_idx] = 1.0
        adjacency[node_idx, task_idx] = 1.0
        adjacency[global_idx, node_idx] = 1.0
        adjacency[node_idx, global_idx] = 1.0

    cloud_node_idx = num_edge_dc + 1
    node_features[cloud_node_idx, :NUM_NODE_CONTENT_FEATURES] = dc_node_features(
        0, is_edge=False, candidate=candidates.get((1, 0)),
        latency_reference_ms=latency_reference_ms,
        cost_reference=cost_reference)
    node_features[cloud_node_idx, NUM_NODE_CONTENT_FEATURES:] = ROLE_DC
    adjacency[task_idx, cloud_node_idx] = 1.0
    adjacency[cloud_node_idx, task_idx] = 1.0
    adjacency[global_idx, cloud_node_idx] = 1.0
    adjacency[cloud_node_idx, global_idx] = 1.0

    node_features[global_idx, :NUM_NODE_CONTENT_FEATURES] = global_node_features(cluster, budget, queue)
    node_features[global_idx, NUM_NODE_CONTENT_FEATURES:] = ROLE_GLOBAL
    adjacency[task_idx, global_idx] = 1.0
    adjacency[global_idx, task_idx] = 1.0

    return np.concatenate([node_features.flatten(), adjacency.flatten()])


def graph_obs_dim(num_edge_dc: int = 8, num_cloud_dc: int = 1) -> int:
    num_nodes = num_edge_dc + num_cloud_dc + 2
    return (num_nodes * NUM_NODE_FEATURES) + (num_nodes * num_nodes)


# GNN layers
class MessagePassingBlock(nn.Module):
    """Single GNN message passing layer with residual connection."""

    def __init__(self, hidden_dim: int) -> None:
        super().__init__()
        self.self_projection = nn.Linear(hidden_dim, hidden_dim)
        self.neighbor_projection = nn.Linear(hidden_dim, hidden_dim)
        self.layer_norm = nn.LayerNorm(hidden_dim)

    def forward(self, node_embeddings: torch.Tensor, normalized_adjacency: torch.Tensor) -> torch.Tensor:
        neighbor_embeddings = torch.bmm(normalized_adjacency, node_embeddings)
        updated_embeddings = torch.relu(
            self.self_projection(node_embeddings)
            + self.neighbor_projection(neighbor_embeddings)
        )
        return self.layer_norm(node_embeddings + updated_embeddings)


# ── SB3 feature extractor ──────────────────────────────────────────────────────
class GNNExtractor(BaseFeaturesExtractor):
    """
    GNN-based feature extractor for SB3 MaskablePPO.

    Takes flattened graph observation (node_features + adjacency) and returns
    task, individual DC, and global node embeddings.

    Usage in rl_agent.py:
        policy_kwargs = dict(
            features_extractor_class=GNNExtractor,
            features_extractor_kwargs=dict(
                num_edge_dc=8,
                num_cloud_dc=1,
                hidden_dim=128,
                n_layers=2,
            ),
        )
        model = MaskablePPO("MlpPolicy", env, policy_kwargs=policy_kwargs, verbose=1)
    """

    def __init__(
        self,
        observation_space: gym.Space,
        num_edge_dc: int = 8,
        num_cloud_dc: int = 1,
        hidden_dim: int = 128,
        n_layers: int = 2,
    ) -> None:
        self.num_edge_dc = num_edge_dc
        self.num_cloud_dc = num_cloud_dc
        self.num_dc = num_edge_dc + num_cloud_dc
        self.num_nodes = self.num_dc + 2
        self.hidden_dim = hidden_dim

        # Output: [task_h | dc_0_h | ... | dc_8_h | global_h]
        features_dim = hidden_dim * self.num_nodes
        super().__init__(observation_space, features_dim=features_dim)

        self.input_proj = nn.Linear(NUM_NODE_FEATURES, hidden_dim)
        self.gnn_layers = nn.ModuleList([
            MessagePassingBlock(hidden_dim) for _ in range(max(1, n_layers))
        ])

    @staticmethod
    def _normalize_adjacency(adjacency: torch.Tensor) -> torch.Tensor:
        node_degrees = adjacency.sum(dim=-1)
        inverse_sqrt_degrees = torch.rsqrt(node_degrees.clamp(min=1.0))
        return adjacency * inverse_sqrt_degrees.unsqueeze(-1) * inverse_sqrt_degrees.unsqueeze(-2)

    def forward(self, obs: torch.Tensor) -> torch.Tensor:
        #[# of samples in batch, # of task nodes, # of hidden features]
        batch_size = obs.shape[0]
        feat_size = self.num_nodes * NUM_NODE_FEATURES
        adj_size = self.num_nodes * self.num_nodes

        node_features = obs[:, :feat_size].reshape(batch_size, self.num_nodes, NUM_NODE_FEATURES)
        adjacency = obs[:, feat_size: feat_size + adj_size].reshape(batch_size, self.num_nodes, self.num_nodes)

        # GNN encoding
        node_embeddings = torch.relu(self.input_proj(node_features))
        normalized_adjacency = self._normalize_adjacency(adjacency)
        for layer in self.gnn_layers:
            node_embeddings = layer(node_embeddings, normalized_adjacency)

        task_embedding = node_embeddings[:, 0, :]  # task node
        global_embedding = node_embeddings[:, -1, :]  # global node

        dc_embeddings = node_embeddings[:, 1:self.num_dc + 1, :].flatten(start_dim=1)
        return torch.cat([task_embedding, dc_embeddings, global_embedding], dim=-1)
