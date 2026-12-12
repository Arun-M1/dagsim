package edu.boun.edgecloudsim.dagsim.scheduling;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import edu.boun.edgecloudsim.core.SimSettings;
import edu.boun.edgecloudsim.dagsim.DagRuntimeManager;

/**
 * Local, non-learning baseline: maximize the immediate estimated reward over
 * the same tier/datacenter actions and candidate VM estimates as RemoteRLPolicy.
 * No HTTP requests, PPO, GNN, or additional random choices are involved.
 */
public class GreedyRewardPolicy implements SchedulingPolicy {
    private static final int DEBUG_TASK_LIMIT = 5;
    private int debugTaskCount = 0;

    @Override
    public PlacementDecision decide(TaskContext task, ClusterState state) {
        DagRuntimeManager drm = DagRuntimeManager.getInstance();
        if (drm == null) {
            throw new IllegalStateException("GREEDY_REWARD requires DagRuntimeManager");
        }

        double costSoFar = task.dagId != null ? drm.getDagCostSoFar(task.dagId) : 0.0;
        // This is the same pre-action candidate list sent to the RL agent.
        // buildStateJson is a local calculation; it does not contact Python.
        JsonObject stateJson = RemoteRLPolicy.buildStateJson(task, state,
                costSoFar, SimSettings.getInstance().getRlBudgetCost(),
                drm.getActiveDagsCount());
        JsonArray candidates = stateJson.getAsJsonArray("candidateDcs");

        PlacementDecision best = null;
        double bestReward = Double.NEGATIVE_INFINITY;
        double bestLatency = Double.POSITIVE_INFINITY;
        double bestCost = Double.NaN;
        boolean debug = debugTaskCount < DEBUG_TASK_LIMIT;

        for (JsonElement element : candidates) {
            JsonObject candidate = element.getAsJsonObject();
            int tier = candidate.get("tier").getAsInt();
            int dc = candidate.get("dcId").getAsInt();
            int vm = candidate.get("vmId").getAsInt();
            double latency = candidate.get("estimatedLatencyMs").getAsDouble();
            double cost = candidate.get("estimatedCost").getAsDouble();
            if (!Double.isFinite(latency) || latency < 0.0
                    || !Double.isFinite(cost) || cost < 0.0) {
                throw new IllegalStateException("Invalid candidate estimate for task "
                        + task.taskId + " tier=" + tier + " dc=" + dc);
            }

            // Reuse the simulator's active reward normalization and alpha weights.
            double reward = drm.evaluateEstimatedReward(latency, cost, costSoFar);
            if (!Double.isFinite(reward)) {
                throw new IllegalStateException("Nonfinite candidate reward for task " + task.taskId);
            }

            if (debug) {
                System.out.printf(java.util.Locale.ROOT,
                        "[GREEDY_REWARD_DEBUG] task=%s tier=%d dc=%d vm=%d latencyMs=%.6f cost=%.12f reward=%.12f%n",
                        task.taskId, tier, dc, vm, latency, cost, reward);
            }

            // On equal rewards prefer lower latency; remaining ties use the
            // fixed candidate order (edge tier before cloud, ascending DC ID).
            if (best == null || reward > bestReward
                    || (reward == bestReward && latency < bestLatency)) {
                best = new PlacementDecision(tier, dc, vm);
                best.estimatedFinishTimeMs = state.currentTimeMs + latency;
                bestReward = reward;
                bestLatency = latency;
                bestCost = cost;
                // Match the actual candidate VM ID, not its array index.
                for (ClusterState.VMInfo info : state.vms[tier][dc]) {
                    if (info != null && info.vmId == vm) {
                        best.estimatedNetworkDelayMs = Math.max(0.0, info.estimatedUploadDelayMs)
                                + Math.max(0.0, info.estimatedDownloadDelayMs);
                        break;
                    }
                }
            }
        }

        // Fail rather than silently switching to a different scheduling policy.
        if (best == null) {
            throw new IllegalStateException("No candidate DC for task " + task.taskId);
        }

        // Local logging only: do not register an RL transition or call /observe.
        drm.recordDecisionSource(task.dagId, task.taskId, getPolicyName());
        if (debug) {
            System.out.printf(java.util.Locale.ROOT,
                    "[GREEDY_REWARD_DEBUG] selected task=%s tier=%d dc=%d vm=%d latencyMs=%.6f cost=%.12f reward=%.12f%n",
                    task.taskId, best.destTier, best.destDatacenterId, best.destVmId,
                    bestLatency, bestCost, bestReward);
            debugTaskCount++;
        }
        return best;
    }

    @Override
    public String getPolicyName() {
        return "GREEDY_REWARD";
    }
}

