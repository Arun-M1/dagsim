import numpy as np
import gymnasium as gym
from gymnasium import spaces
from redis_bridge import redis_bridge
from gnn_policy import build_graph_obs, graph_obs_dim

class SchedulingEnvironment(gym.Env):
    def __init__(
        self,
        num_edge_dc=8,
        num_cloud_dc=1,
        timeout_seconds=120,
    ):
        super().__init__()

        self.num_edge_dc = num_edge_dc
        self.num_cloud_dc = num_cloud_dc
        self.total_dc = self.num_edge_dc + self.num_cloud_dc

        # OBSERVATION_SIZE = 2 + 4 + (6 * self.total_dc)
        OBSERVATION_SIZE = graph_obs_dim(num_edge_dc, num_cloud_dc)
        
        #action space: pick type, data center
        self.total_actions = self.num_edge_dc + self.num_cloud_dc
        self.action_space = spaces.Discrete(self.total_actions)

        #observation/state space: receive task information + data center information
        self.observation_space = spaces.Box(low = 0, high = 1, shape=(OBSERVATION_SIZE, ), dtype=np.float32)

        self.current_state = None
        self.current_action_mask = None
        self.current_reward = 0.0
        self.current_done = False
        self.current_info = {}
        self.timeout_seconds = timeout_seconds
        self.reward_bounds = None
        self.decision_source = "ppo"
        self.continue_from_current_state_on_next_reset = False

    def reset(self, *, seed=None, options=None):
        super().reset(seed=seed)

        if self.continue_from_current_state_on_next_reset and self.current_state is not None:
            self.continue_from_current_state_on_next_reset = False
            obs = self._get_obs(self.current_state)
            action_mask = self._resolve_action_mask()

            info = {
                "action_mask": np.asarray(action_mask, dtype=bool),
                "raw_state": self.current_state,
            }
            return obs, info

        # Signal batch script that training.py is ready for next episode
        redis_bridge.set_episode_ready()

        try:
            payload = redis_bridge.pop_act_request(self.timeout_seconds)
        except TimeoutError:
            raise RuntimeError("[ENV] Timed out waiting for initial state — simulation may have ended")
        
        self.current_state = payload["state"]
        self.current_action_mask = payload.get("action_mask")
        self.current_reward = 0.0
        self.current_done = False
        self.current_info = {}

        obs = self._get_obs(self.current_state)
        action_mask = self._resolve_action_mask()

        info = {
            "action_mask": np.asarray(action_mask, dtype=bool),
            "raw_state": self.current_state,
        }
        return obs, info

    def step(self, action):
        if self.current_state is None:
            raise RuntimeError("step() called before reset() or without a current state")

        action_json = self.action_to_json(action, self.current_state)

        # submit chosen action so /act can return it to EdgeCloudSim
        redis_bridge.push_action(action_json)

        # wait for /observe to publish reward, next_state, done
        try:
            transition = redis_bridge.pop_observe(self.timeout_seconds)
        except TimeoutError:
            print("[ENV] Timeout waiting for /observe — treating episode as done")

            obs = self._get_obs(self.current_state)

            return obs, 0.0, True, False, {
                "action_mask": np.asarray(self._resolve_action_mask(), dtype=bool),
                "raw_state": self.current_state,
            }

        reward = float(transition["reward"])
        next_state = transition["next_state"]
        done = bool(transition["done"])
        info = transition.get("info", {})
        
        self.current_reward = reward
        self.current_done = done
        self.current_info = info

        if not done:
            try:
                next_payload = redis_bridge.pop_act_request(self.timeout_seconds)
                self.current_state = next_payload["state"]
                self.current_action_mask = next_payload.get("action_mask")
            except TimeoutError:
                print("[ENV] Timeout waiting for next /act — treating episode as done")
                self.current_state = next_state
                self.current_action_mask = None
                obs = self._get_obs(self.current_state)

                return obs, reward, True, False, {
                    **self._get_info(),
                    "action_mask": np.asarray(self._resolve_action_mask(), dtype=bool),
                    "raw_state": self.current_state,
                }
        else:
            self.current_state = next_state
            self.current_action_mask = None

        obs = self._get_obs(self.current_state)
        terminated = done
        truncated = False

        info = {
            **self._get_info(),
            "action_mask": np.asarray(self._resolve_action_mask(), dtype=bool),
            "raw_state": self.current_state,
        }

        return obs, reward, terminated, truncated, info

    def _get_obs(self, state=None):
        #internal state to observation state representation, do not concern about vms within data center, return gnn
        if state is None:
            return np.zeros(self.observation_space.shape, dtype=np.float32)
        return build_graph_obs(state, self.num_edge_dc, self.num_cloud_dc)
        
        # task = state["task"]
        # clusterState = state["cluster"]
        # budget = state["budget"]
        # queue_length = state["queue"]
        
        # #global features
        # #number of tasks in queue for vms on dc, amount of money used, active dags
        # global_features = [
        #     self.normalize(budget.get("budgetFractionUsed", 0.0)),        # how much budget used
        #     self.normalize(budget.get("remainingBudget", 0.0) / 100.0),   # remaining budget
        #     self.normalize(queue_length.get("activeDagCount", 0) / 100.0), # active dags
        #     self.normalize(queue_length.get("totalQueueLen", 0) / 500.0),  # total queue
        # ]

        # #features of current task
        # #mips, size of task
        # #need to normalize
        # task_features = [
        #     self.normalize(task.get("mi", 0.0) / 1000.0),
        #     self.normalize(task.get("dataSizeBytes", 0.0) / (10 * 1024 * 1024)),
        # ]

        # #features of data center
        # dc_features = []
        # edge_dc_vms = clusterState.get("edgeVms", [])
        # cloud_dc_vms = clusterState.get("cloudVms", [])

        # #get features of each tier dc based on vm info
        # for dc_id in range(self.num_edge_dc):
        #     features = self._get_data_center_features(edge_dc_vms, dc_id)
        #     dc_features.extend(features)
        
        # for dc_id in range(self.num_cloud_dc):
        #     features = self._get_data_center_features(cloud_dc_vms, dc_id)
        #     dc_features.extend(features)

        # obs = np.array(task_features + global_features + dc_features, dtype=np.float32)
        
        # return obs
    
    def _resolve_action_mask(self):
        if self.current_action_mask is not None:
            return self.current_action_mask
        return self._get_action_mask(self.current_state)

    #action masking, edge/cloud -> data center
    def _get_action_mask(self, state=None):
        #initial state
        mask = np.zeros(self.total_actions, dtype=bool)

        if state is None:
            mask[:] = True
            return mask

        #in current state, get edge and cloud vms
        edge_vms = state["cluster"].get("edgeVms", [])
        cloud_vms = state["cluster"].get("cloudVms", [])

        #debug, check if receiving index or raw id
        if not hasattr(self, "_printed_dc_ids"):
            print("EDGE DC IDS:", sorted(set(int(vm["dcId"]) for vm in edge_vms)))
            print("CLOUD DC IDS:", sorted(set(int(vm["dcId"]) for vm in cloud_vms)))
            self._printed_dc_ids = True
        
        #get data center id from vm and check
        for vm in edge_vms:
            dc_id = int(vm["dcId"])
            if 0 <= dc_id < self.num_edge_dc:
                mask[dc_id] = True
        
        for vm in cloud_vms:
            dc_id = int(vm["dcId"])
            if 0 <= dc_id < self.num_cloud_dc:
                mask[self.num_edge_dc + dc_id] = True
        
        return mask
    
    def action_masks(self):
        return np.asarray(self._resolve_action_mask(), dtype=bool)
    
    def action_to_json(self, action, state=None):
        action = int(action)

        if state is None:
            state = self.current_state
        if state is None:
            raise ValueError("No state available for action_to_json")
        
        cluster = state["cluster"]

        #translate action back to json for edgecloudsim
        if action < self.num_edge_dc:
            tier_name = "EDGE"
            dc_idx = int(action)
            vm_list = cluster.get("edgeVms", [])
        else:
            tier_name = "CLOUD"
            dc_idx = int(action - self.num_edge_dc)
            vm_list = cluster.get("cloudVms", [])
        
        dc_vms = [vm for vm in vm_list if int(vm["dcId"]) == int(dc_idx)]

        if not dc_vms:
            raise ValueError(f"No VM available for {tier_name} datacenter {dc_idx}")
        
        best_vm = min(
            dc_vms,
            key=lambda vm: (int(vm["runningTaskCount"]), -float(vm["availableMips"]))
        )
        vm_id = int(best_vm["vmId"])
        task = state["task"]
        time_info = state["time"]

        print(
            f"[ACT] simTime={time_info.get('simTime', 0.0):.2f} "
            f"dag={task.get('dagId', 'NA')} "
            f"task={task.get('taskId', 'NA')} "
            f"tier={tier_name} dc={dc_idx} vm={vm_id}"
        )

        # Include warm-up reward bounds after calibration so Java can use the
        # same normalization constants that PPO trains on.
        action_json = {
            "tier": tier_name,
            "datacenterId": int(dc_idx),
            "vmId": int(vm_id), 
            "actionIndex": int(action),
            "decisionSource": self.decision_source,
        }

        if self.reward_bounds is not None:
            action_json["rewardBounds"] = {
                "normalization": self.reward_bounds["normalization"],
                "latencyMinMs": self.reward_bounds["latency_low"],
                "latencyMaxMs": self.reward_bounds["latency_high"],
                "latencyMeanMs": self.reward_bounds["latency_mean"],
                "latencyStdMs": self.reward_bounds["latency_std"],
                "costMin": self.reward_bounds["cost_low"],
                "costMax": self.reward_bounds["cost_high"],
                "costMean": self.reward_bounds["cost_mean"],
                "costStd": self.reward_bounds["cost_std"],
            }

        return action_json
    
    def _get_info(self):
        return self.current_info

    def set_reward_bounds(
        self,
        latency_low,
        latency_high,
        cost_low,
        cost_high,
        normalization="minmax",
        latency_mean=0.0,
        latency_std=1.0,
        cost_mean=0.0,
        cost_std=1.0,
    ):
        self.reward_bounds = {
            "normalization": normalization,
            "latency_low": float(latency_low),
            "latency_high": float(latency_high),
            "latency_mean": float(latency_mean),
            "latency_std": float(latency_std),
            "cost_low": float(cost_low),
            "cost_high": float(cost_high),
            "cost_mean": float(cost_mean),
            "cost_std": float(cost_std),
        }
    
    def render(self):
        pass
    
    def get_obs(self):
        return self._get_obs(self.current_state)
