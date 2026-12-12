import json
from contextlib import nullcontext
from pathlib import Path

import torch
from sb3_contrib import MaskablePPO
from stable_baselines3.common.callbacks import CheckpointCallback
from gnn_policy import GNNExtractor


class SchedulingAgent:
    def __init__(self, env, load_model=None):
        self.env = env
        self.load_model = None
        if load_model is not None:
            source = Path(load_model).expanduser()
            if not source.is_file() and Path(str(source) + ".zip").is_file():
                source = Path(str(source) + ".zip")
            self.load_model = source.resolve()

        if self.load_model is not None:
            self.model = MaskablePPO.load(
                str(self.load_model),
                env=env,
                force_reset=True,
                tensorboard_log="./tensorboard_logs/",
            )
            print(f"Loaded agent: {self.load_model} ({self.model.num_timesteps} previous PPO steps)")
            return

        print("Creating a new agent from scratch")
        # GNN feature extractor configuration
        policy_kwargs = dict(
            features_extractor_class=GNNExtractor,
            features_extractor_kwargs=dict(
                num_edge_dc=8,
                num_cloud_dc=1,
                hidden_dim=128,
                n_layers=2,
            ),
            net_arch=dict(pi=[128, 64], vf=[128, 64]),
        )

        self.model = MaskablePPO(
            "MlpPolicy",
            env,
            policy_kwargs=policy_kwargs,
            verbose=1,
            tensorboard_log="./tensorboard_logs/",
        )

    # Get action from agent
    def act(self, obs, action_mask, deterministic=False):
        action, _ = self.model.predict(
            obs,
            action_masks=action_mask,
            deterministic=deterministic
        )
        return int(action)

    def _logged_action(self, obs, mask, state, num_edge_dc, step, deterministic, stream):
        policy = self.model.policy
        with torch.no_grad():
            obs_tensor, _ = policy.obs_to_tensor(obs)
            distribution = policy.get_distribution(obs_tensor, action_masks=mask)
            action = int(distribution.get_actions(deterministic=deterministic).item())
            probabilities = distribution.distribution.probs[0].tolist()

        candidates = []
        for candidate in state.get("candidateDcs", []):
            index = int(candidate["dcId"]) + (num_edge_dc if int(candidate["tier"]) == 1 else 0)
            if 0 <= index < len(mask) and mask[index]:
                candidates.append({**candidate, "action_index": index})
        task = state.get("task", {})
        fastest = min(candidates, key=lambda c: c["estimatedLatencyMs"], default=None)
        stream.write(json.dumps({
            "evaluation_step": step,
            "dag_id": task.get("dagId"),
            "task_id": task.get("taskId"),
            "task_type": task.get("taskType"),
            "action_mask": mask.tolist(),
            "action_probabilities": probabilities,
            "selected_action": action,
            "top_action": max((i for i, valid in enumerate(mask) if valid), key=probabilities.__getitem__),
            "fastest_action": fastest["action_index"] if fastest is not None else None,
            "candidates": candidates,
        }, allow_nan=False) + "\n")
        return action

    def evaluate(self, deterministic=False, action_log=None):
        if self.load_model is None:
            raise ValueError("Evaluation requires a loaded checkpoint")
        self.model.policy.requires_grad_(False)
        self.model.policy.set_training_mode(False)
        raw_env = self.env.unwrapped
        raw_env.decision_source = "evaluation"
        obs, info = self.env.reset()
        steps = 0
        total_reward = 0.0
        with (action_log.open("w", encoding="utf-8") if action_log is not None else nullcontext()) as stream:
            while True:
                mask = raw_env.action_masks()
                if stream is None:
                    action = self.act(obs, mask, deterministic=deterministic)
                else:
                    action = self._logged_action(obs, mask, info["raw_state"], raw_env.num_edge_dc,
                                                 steps + 1, deterministic, stream)
                obs, reward, terminated, truncated, info = self.env.step(action)
                steps += 1
                total_reward += float(reward)
                if steps % 1000 == 0:
                    print(f"[EVAL] decisions={steps} reward_sum={total_reward:.6f}")
                if terminated or truncated:
                    break
        return {"steps": steps, "reward_sum": total_reward}

    def train(self, total_timesteps=100000, checkpoint_freq=0, checkpoint_dir="checkpoints"):
        callback = None
        if checkpoint_freq > 0:
            callback = CheckpointCallback(
                save_freq=checkpoint_freq,
                save_path=str(checkpoint_dir),
                name_prefix="ppo_model",
                verbose=2,
            )
        self.model.learn(
            total_timesteps=total_timesteps,
            reset_num_timesteps=self.load_model is None,
            callback=callback,
        )

    def save(self, path="ppo_model"):
        destination = Path(path).expanduser()
        if not destination.suffix:
            destination = destination.with_suffix(".zip")
        if self.load_model is not None and destination.resolve() == self.load_model:
            raise ValueError("The output model must not overwrite the loaded checkpoint")
        self.model.save(str(destination))
