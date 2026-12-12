package edu.boun.edgecloudsim.dagsim.scheduling;

import org.cloudbus.cloudsim.Cloudlet;
import org.cloudbus.cloudsim.CloudletSchedulerSpaceShared;
import org.cloudbus.cloudsim.ResCloudlet;
import org.cloudbus.cloudsim.core.CloudSim;

import edu.boun.edgecloudsim.edge_client.Task;

/**
 * A FIFO cloudlet scheduler that allows at most one task to execute on a VM.
 * Additional tasks remain in CloudSim's waiting list until the running task
 * finishes.
 */
public class SingleTaskCloudletScheduler extends CloudletSchedulerSpaceShared {
    private final boolean exactCompletion;
    private ResCloudlet running;
    private double remainingMi;
    private long creditedInstructions;
    private double allocatedMips;

    public SingleTaskCloudletScheduler() {
        this(false);
    }

    public SingleTaskCloudletScheduler(boolean exactCompletion) {
        this.exactCompletion = exactCompletion;
    }

    @Override
    public double cloudletSubmit(Cloudlet cloudlet, double fileTransferTime) {
        if (cloudlet instanceof Task) {
            ((Task) cloudlet).setVmQueueArrivalTimeMs(CloudSim.clock() * 1000.0);
        }

        if (!getCloudletExecList().isEmpty() || !getCloudletWaitingList().isEmpty()) {
            ResCloudlet waitingCloudlet = new ResCloudlet(cloudlet);
            waitingCloudlet.setCloudletStatus(Cloudlet.QUEUED);
            getCloudletWaitingList().add(waitingCloudlet);
            return 0.0;
        }

        double completionDelay = super.cloudletSubmit(cloudlet, fileTransferTime);
        if (exactCompletion) {
            refreshRunningTask();
            return 0.0; // The datacenter schedules a check from precise remaining work.
        }
        if (completionDelay > 0.0 && !Double.isInfinite(completionDelay)) {
            return Math.max(completionDelay, CloudSim.getMinTimeBetweenEvents());
        }
        return completionDelay;
    }

    /** Exact-mode completion checks use the work actually left on this VM. */
    public double nextExactCompletionTime(double now) {
        if (!exactCompletion) return Double.MAX_VALUE;
        refreshRunningTask();
        if (running == null || allocatedMips <= 0.0) return Double.MAX_VALUE;
        return Math.nextUp(now + remainingMi / allocatedMips + 1e-9);
    }

    public int runningCloudletId() {
        refreshRunningTask();
        return running == null ? -1 : running.getCloudletId();
    }

    @Override
    public double updateVmProcessing(double now, java.util.List<Double> mipsShare) {
        if (!exactCompletion) return super.updateVmProcessing(now, mipsShare);

        double previousRate = allocatedMips;
        setCurrentMipsShare(mipsShare);
        currentCpus = (int) mipsShare.stream().filter(share -> share > 0.0).count();
        refreshRunningTask();
        double elapsed = Math.max(0.0, now - getPreviousTime());
        if (running != null && previousRate > 0.0) {
            remainingMi -= elapsed * previousRate;
            long total = running.getCloudletTotalLength() * 1_000_000L;
            long progress = Math.min(total - creditedInstructions,
                    Math.max(0L, (long) (elapsed * previousRate * 1_000_000.0)));
            if (progress > 0) {
                running.updateCloudletFinishedSoFar(progress);
                creditedInstructions += progress;
            }
            if (remainingMi <= previousRate * 1e-9) {
                if (creditedInstructions < total) {
                    running.updateCloudletFinishedSoFar(total - creditedInstructions);
                }
                cloudletFinish(running);
                getCloudletExecList().remove(running);
                running = null;
                startNextWaitingTask();
            }
        }
        if (getCloudletExecList().isEmpty() && currentCpus > 0 && !getCloudletWaitingList().isEmpty()) {
            startNextWaitingTask();
        }
        setPreviousTime(now);
        refreshRunningTask();
        allocatedMips = allocatedRate(mipsShare);
        return nextExactCompletionTime(now);
    }

    private void refreshRunningTask() {
        java.util.List<ResCloudlet> executing = getCloudletExecList();
        if (executing.size() > 1) {
            throw new IllegalStateException("SingleTaskCloudletScheduler has multiple running tasks");
        }
        ResCloudlet current = executing.isEmpty() ? null : executing.get(0);
        if (current != running) {
            running = current;
            remainingMi = current == null ? 0.0 : current.getCloudletTotalLength();
            creditedInstructions = 0;
            allocatedMips = allocatedRate(getCurrentMipsShare());
        }
    }

    private double allocatedRate(java.util.List<Double> shares) {
        if (shares == null) return 0.0;
        double total = 0.0;
        int positive = 0;
        for (double share : shares) {
            if (share > 0.0) {
                total += share;
                positive++;
            }
        }
        return running == null || positive == 0 ? 0.0
                : total / positive * running.getNumberOfPes();
    }

    private void startNextWaitingTask() {
        java.util.List<ResCloudlet> waiting = getCloudletWaitingList();
        if (waiting.isEmpty()) return;
        ResCloudlet next = waiting.remove(0);
        next.setCloudletStatus(Cloudlet.INEXEC);
        for (int pe = 0; pe < next.getNumberOfPes(); pe++) {
            next.setMachineAndPeId(0, pe);
        }
        getCloudletExecList().add(next);
        usedPes += next.getNumberOfPes();
    }
}
