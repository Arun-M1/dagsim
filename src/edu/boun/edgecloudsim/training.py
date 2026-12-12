import argparse
import json
import math
from pathlib import Path
import numpy as np

from stable_baselines3.common.monitor import Monitor

from rl_environment import SchedulingEnvironment
from rl_agent import SchedulingAgent
from preload_random import PreloadRandom

def read_config_properties(config_path):
    properties = {}
    if config_path is None:
        return properties

    with open(config_path, "r", encoding="utf-8") as config_file:
        for raw_line in config_file:
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            properties[key.strip()] = value.strip()
    return properties


def require_positive_float(properties, key):
    if key not in properties:
        raise ValueError(f"Missing required reward normalization setting: {key}")

    value = float(properties[key])
    if not math.isfinite(value) or value <= 0.0:
        raise ValueError(f"Reward normalization setting {key} must be finite and positive")
    return value


def configure_reward_normalization(env, properties, command_line_mode):
    normalization = (
        command_line_mode.strip().lower()
        if command_line_mode is not None
        else properties.get("rl_reward_normalization", "minmax").strip().lower()
    )

    if normalization in ("soft_saturation", "linear"):
        latency_reference = require_positive_float(properties, "latency_reference_ms")
        cost_reference = require_positive_float(properties, "cost_reference")
        env.set_reward_bounds(
            0.0,
            latency_reference,
            0.0,
            cost_reference,
            normalization=normalization,
        )
        print(f"Fixed reward normalization: {normalization}")
        print(f"  latency reference: {latency_reference:.6f} ms")
        print(f"  cost reference: {cost_reference:.12f}")
        return normalization

    if normalization == "minmax":
        latency_low = float(properties.get("latency_min_ms", "0.0"))
        latency_high = float(properties.get("latency_max_ms", properties.get("l_hat", "1000.0")))
        cost_low = float(properties.get("cost_min", "0.0"))
        cost_high = float(properties.get("cost_max", properties.get("c_hat", "1.0")))
        if latency_high <= latency_low or cost_high <= cost_low:
            raise ValueError("Fixed minmax high values must be greater than low values")
        env.set_reward_bounds(
            latency_low,
            latency_high,
            cost_low,
            cost_high,
            normalization=normalization,
        )
        print("Fixed reward normalization: minmax")
        print(f"  latency range: {latency_low:.6f}..{latency_high:.6f} ms")
        print(f"  cost range: {cost_low:.12f}..{cost_high:.12f}")
        return normalization

    if normalization == "zscore":
        latency_mean = float(properties.get("latency_mean_ms", "0.0"))
        latency_std = require_positive_float(properties, "latency_std_ms")
        cost_mean = float(properties.get("cost_mean", "0.0"))
        cost_std = require_positive_float(properties, "cost_std")
        env.set_reward_bounds(
            0.0,
            0.0,
            0.0,
            0.0,
            normalization=normalization,
            latency_mean=latency_mean,
            latency_std=latency_std,
            cost_mean=cost_mean,
            cost_std=cost_std,
        )
        print("Fixed reward normalization: zscore")
        print(f"  latency mean/std: {latency_mean:.6f} / {latency_std:.6f}")
        print(f"  cost mean/std: {cost_mean:.12f} / {cost_std:.12f}")
        return normalization

    raise ValueError(f"Unsupported reward normalization mode: {normalization}")


def choose_preload_action(env, rng):
    mask = np.asarray(env.action_masks(), dtype=bool)
    valid_actions = np.flatnonzero(mask)
    if len(valid_actions) == 0:
        return int(env.action_space.sample())

    edge_actions = valid_actions[valid_actions < env.num_edge_dc].tolist()
    cloud_actions = valid_actions[valid_actions >= env.num_edge_dc].tolist()
    return rng.choose(edge_actions, cloud_actions)


def run_system_preload(env, warmup_steps, seed=0):
    done = False
    if warmup_steps <= 0:
        return False

    print(f"System preload: scheduling {warmup_steps} random tasks before PPO scheduling; seed={seed}")
    rng = PreloadRandom(seed)
    env.reset()
    env.decision_source = "warmup"
    try:
        for _ in range(warmup_steps):
            action = choose_preload_action(env, rng)
            _, _, terminated, truncated, _ = env.step(action)
            done = terminated or truncated
            if done:
                print("System preload ended because the simulation finished")
                break
    finally:
        env.decision_source = "ppo"

    env.continue_from_current_state_on_next_reset = not done
    return done


def parse_args(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=str, default=None)
    parser.add_argument("--total-timesteps", type=int, default=1000000)
    parser.add_argument("--warmup-steps", type=int, default=0)
    parser.add_argument("--load-model", type=Path, help="Load a trusted PPO checkpoint; continues learning unless --eval-only")
    parser.add_argument("--eval-only", action="store_true", help="Evaluate one simulation with frozen checkpoint weights")
    parser.add_argument("--log-action-probabilities", action="store_true",
                        help="Write action_probabilities.jsonl beside the evaluation metadata")
    parser.add_argument("--deterministic", action="store_true",
                        help="With --eval-only, choose the highest-probability valid action instead of sampling")
    parser.add_argument("--save-model", type=Path, default=Path("ppo_model.zip"))
    parser.add_argument("--checkpoint-freq", type=int, default=0,
                        help="Save every N PPO decisions (excluding warm start); 0 disables periodic saves")
    # Retained so existing launch commands still work; preload no longer derives percentiles.
    parser.add_argument("--warmup-low-pct", type=float, default=None, help=argparse.SUPPRESS)
    parser.add_argument("--warmup-high-pct", type=float, default=None, help=argparse.SUPPRESS)
    parser.add_argument(
        "--reward-normalization",
        "--warmup-normalization",
        dest="reward_normalization",
        default=None,
    )
    args = parser.parse_args(argv)
    if args.total_timesteps < 1 or args.warmup_steps < 0 or args.checkpoint_freq < 0:
        parser.error("total-timesteps must be positive; warmup-steps and checkpoint-freq must be nonnegative")
    if args.eval_only and args.load_model is None:
        parser.error("--eval-only requires --load-model")
    if args.deterministic and not args.eval_only:
        parser.error("--deterministic requires --eval-only")
    if args.log_action_probabilities and not args.eval_only:
        parser.error("--log-action-probabilities requires --eval-only")
    if args.eval_only and args.checkpoint_freq:
        parser.error("--checkpoint-freq is not used with --eval-only")
    args.save_model = args.save_model.expanduser().resolve()
    if not args.save_model.suffix:
        args.save_model = args.save_model.with_suffix(".zip")
    if args.load_model is not None:
        path = args.load_model.expanduser()
        if not path.is_file():
            path = Path(str(path) + ".zip")
        if not path.is_file():
            parser.error("Checkpoint not found: " + str(args.load_model))
        args.load_model = path.resolve()
        if args.load_model == args.save_model:
            parser.error("Use --save-model to choose an output different from --load-model")
    return args


def save_training_metadata(agent, args, raw_env, initial_timesteps, status):
    metadata = {
        "status": status,
        "eval_only": args.eval_only,
        "deterministic": args.deterministic,
        "load_model": str(args.load_model) if args.load_model is not None else None,
        "save_model": None if args.eval_only else str(args.save_model),
        "config": str(Path(args.config).resolve()) if args.config is not None else None,
        "initial_timesteps": initial_timesteps,
        "current_timesteps": agent.model.num_timesteps,
        "ppo_updates": agent.model._n_updates,
        "initial_ppo_updates": args.initial_ppo_updates,
        "requested_additional_timesteps": 0 if args.eval_only else args.total_timesteps,
        "evaluation": getattr(args, "evaluation", None),
        "warmup_steps": args.warmup_steps,
        "preload_seed": getattr(args, "preload_seed", None),
        "checkpoint_freq": args.checkpoint_freq,
        "reward_bounds": raw_env.reward_bounds,
    }
    args.save_model.parent.mkdir(parents=True, exist_ok=True)
    args.save_model.with_suffix(".metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")


def main(argv=None):
    args = parse_args(argv)

    properties = read_config_properties(args.config)

    print(("Evaluation start" if args.eval_only else "Training start")
          + ", make sure redis server and edgecloudsim server are active")
    if args.config is not None:
        print(f"Training config: {args.config}")

    raw_env = SchedulingEnvironment()
    reward_normalization = configure_reward_normalization(
        raw_env,
        properties,
        args.reward_normalization,
    )
    print(f"Reward normalization mode: {reward_normalization}")
    if args.warmup_low_pct is not None or args.warmup_high_pct is not None:
        print("Warm-up percentile arguments are ignored; fixed config references are used")

    args.preload_seed = int(properties.get("preload_seed", properties.get("dag_order_seed", properties.get("rng_seed", "0"))))
    preload_done = run_system_preload(raw_env, args.warmup_steps, args.preload_seed)
    if preload_done:
        print("Simulation finished during system preload; skipping PPO training")
        raw_env.close()
        return

    # Monitor wraps the same environment after preload, then PPO starts from the current state.
    env = Monitor(raw_env)
    agent = SchedulingAgent(env, load_model=args.load_model)
    initial_timesteps = agent.model.num_timesteps
    args.initial_ppo_updates = agent.model._n_updates
    status = "finished"
    save_training_metadata(agent, args, raw_env, initial_timesteps, "running")

    try:
        if args.eval_only:
            print("Start frozen evaluation; deterministic=" + str(args.deterministic)
                  + "; total-timesteps does not limit evaluation")
            eval_options = {}
            if args.log_action_probabilities:
                eval_options["action_log"] = args.save_model.parent / "action_probabilities.jsonl"
            args.evaluation = agent.evaluate(deterministic=args.deterministic, **eval_options)
            print("Evaluation finished: " + str(args.evaluation))
        else:
            print("Start training")
            agent.train(total_timesteps=args.total_timesteps, checkpoint_freq=args.checkpoint_freq,
                        checkpoint_dir=args.save_model.parent / "checkpoints")
    except KeyboardInterrupt:
        status = "interrupted"
        print("Evaluation stop requested" if args.eval_only else "Training stop requested; saving the current agent")
    except RuntimeError as e:
        if args.eval_only:
            status = "failed"
            raise
        status = "simulation_ended"
        print(f"Training ended (simulation finished): {e}")
    except Exception as e:
        status = "failed"
        print(f"Training exception: {e}")
        raise
    finally:
        if args.eval_only:
            print("Frozen evaluation finished; no model checkpoint written")
        else:
            print("Training finished, saving model")
            agent.save(args.save_model)
        save_training_metadata(agent, args, raw_env, initial_timesteps, status)
        logger = getattr(agent.model, "_logger", None)
        if logger is not None:
            logger.close()
        env.close()
        print("Shutting down")

if __name__ == "__main__":
    main()
