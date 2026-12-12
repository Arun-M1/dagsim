package edu.boun.edgecloudsim.dagsim.scheduling;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Random scheduling baseline.
 *
 * The policy gives edge and cloud equal probability when both tiers are
 * available, then samples uniformly from the valid datacenters in the selected
 * tier. It intentionally does not choose a VM. DagAwareOrchestrator performs
 * the existing VM selection after this policy chooses the destination.
 */
public class RandomPolicy implements SchedulingPolicy {
    private final Random random;

    public RandomPolicy() {
        this.random = new Random();
    }

    public RandomPolicy(long seed) {
        this.random = new Random(seed);
    }

    @Override
    public PlacementDecision decide(TaskContext task, ClusterState state) {
        List<Candidate> edgeCandidates = new ArrayList<>();
        List<Candidate> cloudCandidates = new ArrayList<>();

        if (state != null && state.vms != null) {
            addDatacenterCandidates(edgeCandidates, state, PlacementDecision.TIER_EDGE);
            addDatacenterCandidates(cloudCandidates, state, PlacementDecision.TIER_CLOUD);
        }

        if (edgeCandidates.isEmpty() && cloudCandidates.isEmpty()) {
            // Match the existing policies' safe default when cluster state is
            // unavailable. The orchestrator will return null if no VM exists.
            return new PlacementDecision(PlacementDecision.TIER_EDGE, 0, 0);
        }

        List<Candidate> tierCandidates;
        if (!edgeCandidates.isEmpty() && !cloudCandidates.isEmpty()) {
            tierCandidates = random.nextBoolean() ? edgeCandidates : cloudCandidates;
        } else {
            tierCandidates = edgeCandidates.isEmpty() ? cloudCandidates : edgeCandidates;
        }

        Candidate selected = tierCandidates.get(random.nextInt(tierCandidates.size()));

        // destVmId is only a placeholder. DagAwareOrchestrator deliberately
        // ignores it and selects a VM inside the chosen datacenter.
        return new PlacementDecision(selected.tier, selected.datacenterId, 0);
    }

    private void addDatacenterCandidates(List<Candidate> candidates, ClusterState state, int tier) {
        if (tier < 0 || tier >= state.vms.length || state.vms[tier] == null) {
            return;
        }

        for (int dc = 0; dc < state.vms[tier].length; dc++) {
            ClusterState.VMInfo[] dcVms = state.vms[tier][dc];
            if (hasAvailableVmEntry(dcVms)) {
                candidates.add(new Candidate(tier, dc));
            }
        }
    }

    private boolean hasAvailableVmEntry(ClusterState.VMInfo[] dcVms) {
        if (dcVms == null || dcVms.length == 0) {
            return false;
        }

        for (ClusterState.VMInfo vm : dcVms) {
            if (vm != null) {
                return true;
            }
        }
        return false;
    }

    @Override
    public String getPolicyName() {
        return "Random";
    }

    private static class Candidate {
        private final int tier;
        private final int datacenterId;

        private Candidate(int tier, int datacenterId) {
            this.tier = tier;
            this.datacenterId = datacenterId;
        }
    }
}
