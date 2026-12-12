package edu.boun.edgecloudsim.dagsim.scheduling;

import java.util.HashMap;
import java.util.Map;

/** Queue counts at a scheduling decision, shared by all placement policies. */
public class QueueSnapshot {
    public static class TierStats {
        public int vmCount;
        public int totalWaiting;
        public int maxWaiting;

        public double averageWaitingPerVm() {
            return vmCount > 0 ? totalWaiting / (double) vmCount : 0.0;
        }
    }

    public final TierStats edge = new TierStats();
    public final TierStats cloud = new TierStats();
    private final Map<Integer, int[]> countsByVm = new HashMap<>();
    private final Map<Integer, ClusterState.VMInfo> inputsByVm = new HashMap<>();

    public QueueSnapshot(ClusterState state) {
        collect(state, PlacementDecision.TIER_EDGE, edge);
        collect(state, PlacementDecision.TIER_CLOUD, cloud);
    }

    private void collect(ClusterState state, int tier, TierStats stats) {
        if (state == null || state.vms == null || tier >= state.vms.length
                || state.vms[tier] == null) {
            return;
        }
        for (ClusterState.VMInfo[] dcVms : state.vms[tier]) {
            if (dcVms == null) {
                continue;
            }
            for (ClusterState.VMInfo vm : dcVms) {
                if (vm == null) {
                    continue;
                }
                stats.vmCount++;
                stats.totalWaiting += vm.waitingTaskCount;
                stats.maxWaiting = Math.max(stats.maxWaiting, vm.waitingTaskCount);
                countsByVm.put(vm.vmId, new int[] { vm.waitingTaskCount, vm.totalTaskCount });
                inputsByVm.put(vm.vmId, vm);
            }
        }
    }

    public int waitingTasks(int vmId) {
        int[] counts = countsByVm.get(vmId);
        return counts != null ? counts[0] : -1;
    }

    public int totalTasks(int vmId) {
        int[] counts = countsByVm.get(vmId);
        return counts != null ? counts[1] : -1;
    }

    public ClusterState.VMInfo inputForVm(int vmId) {
        return inputsByVm.get(vmId);
    }
}
