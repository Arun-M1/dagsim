package edu.boun.edgecloudsim.dagsim.scheduling;

import edu.boun.edgecloudsim.dagsim.DagRuntimeManager;

/** Apply a reproducible random preload before the configured local policy. */
public class PreloadPolicy implements SchedulingPolicy {
    private final SchedulingPolicy policy;
    private final RandomPolicy preload;
    private int remaining;

    public PreloadPolicy(SchedulingPolicy policy, int tasks, long seed) {
        if (tasks < 0) {
            throw new IllegalArgumentException("preload_tasks must be nonnegative");
        }
        this.policy = policy;
        this.preload = new RandomPolicy(seed);
        this.remaining = tasks;
        if (tasks > 0) {
            System.out.println("System preload: scheduling " + tasks + " random tasks before "
                    + policy.getPolicyName() + "; seed=" + seed);
        }
    }

    @Override
    public PlacementDecision decide(TaskContext task, ClusterState state) {
        if (remaining == 0) {
            return policy.decide(task, state);
        }
        PlacementDecision decision = preload.decide(task, state);
        remaining--;
        DagRuntimeManager runtime = DagRuntimeManager.getInstance();
        if (runtime != null) {
            runtime.recordDecisionSource(task.dagId, task.taskId, "warmup");
        }
        if (remaining == 0) {
            System.out.println("System preload complete; switching to " + policy.getPolicyName());
        }
        return decision;
    }

    @Override
    public String getPolicyName() {
        return policy.getPolicyName();
    }
}
