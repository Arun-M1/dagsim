package edu.boun.edgecloudsim.dagsim;

import java.util.List;
import java.util.HashMap;
import java.util.Map;
import org.cloudbus.cloudsim.Datacenter;
import org.cloudbus.cloudsim.DatacenterCharacteristics;
import org.cloudbus.cloudsim.Host;
import org.cloudbus.cloudsim.Storage;
import org.cloudbus.cloudsim.VmAllocationPolicy;
import org.cloudbus.cloudsim.Vm;
import org.cloudbus.cloudsim.core.CloudSim;
import org.cloudbus.cloudsim.core.CloudSimTags;
import org.cloudbus.cloudsim.core.SimEvent;
import edu.boun.edgecloudsim.dagsim.scheduling.SingleTaskCloudletScheduler;

/** Selectable stock, ungated, and exact CloudSim processing checks. */
public class ProcessingDatacenter extends Datacenter {
    private final boolean ungated;
    private final boolean exactCompletion;
    private double nextProcessingEventTime = Double.MAX_VALUE;
    private long processingGeneration;
    private final Map<Integer, ExactTick> exactChecks = new HashMap<>();
    private final ProcessingTrace processingTrace = new ProcessingTrace(this);
    private int processingEventTag;

    private static final class ProcessingTick {
        final long generation;

        ProcessingTick(long generation) {
            this.generation = generation;
        }
    }

    private static final class ExactTick {
        final int vmId;
        final int cloudletId;
        final double when;

        ExactTick(int vmId, int cloudletId, double when) {
            this.vmId = vmId;
            this.cloudletId = cloudletId;
            this.when = when;
        }
    }

    public ProcessingDatacenter(String name, DatacenterCharacteristics characteristics,
            VmAllocationPolicy allocationPolicy, List<Storage> storage, double schedulingInterval,
            boolean ungated) throws Exception {
        this(name, characteristics, allocationPolicy, storage, schedulingInterval,
                ungated ? "ungated" : "stock");
    }

    public ProcessingDatacenter(String name, DatacenterCharacteristics characteristics,
            VmAllocationPolicy allocationPolicy, List<Storage> storage, double schedulingInterval,
            String mode) throws Exception {
        super(name, characteristics, allocationPolicy, storage, schedulingInterval);
        this.ungated = "ungated".equals(mode);
        this.exactCompletion = "exact_completion".equals(mode);
        if (!ungated && !exactCompletion && !"stock".equals(mode)) {
            throw new IllegalArgumentException("Unknown datacenter processing mode: " + mode);
        }
    }

    @Override
    public void schedule(int destination, double delay, int tag, Object data) {
        if (ungated && CloudSim.running() && destination == getId()
                && tag == CloudSimTags.VM_DATACENTER_EVENT && data == null) {
            double when = CloudSim.clock() + delay;
            if (when >= nextProcessingEventTime) {
                processingTrace.record("check_request", processingEventTag, when,
                        nextProcessingEventTime, "kept_existing_earlier_check");
                return;
            }
            processingTrace.record("check_request", processingEventTag, when, when,
                    "scheduled_earlier_check");
            nextProcessingEventTime = when;
            data = new ProcessingTick(++processingGeneration);
        }
        super.schedule(destination, delay, tag, data);
    }

    @Override
    public void processEvent(SimEvent event) {
        processingEventTag = event.getTag();
        if (exactCompletion && event.getTag() == CloudSimTags.VM_DATACENTER_EVENT
                && event.getData() instanceof ExactTick) {
            ExactTick tick = (ExactTick) event.getData();
            if (exactChecks.get(tick.vmId) != tick) return;
            exactChecks.remove(tick.vmId);
        }
        if (ungated && event.getSource() == getId()
                && event.getTag() == CloudSimTags.VM_DATACENTER_EVENT
                && event.getData() instanceof ProcessingTick) {
            // An earlier check supersedes a later one; never discard arrivals or transfers.
            if (((ProcessingTick) event.getData()).generation != processingGeneration) {
                return;
            }
            nextProcessingEventTime = Double.MAX_VALUE;
        }
        super.processEvent(event);
        if (exactCompletion) refreshExactChecks();
    }

    @Override
    protected void updateCloudletProcessing() {
        processingTrace.record("before_update", processingEventTag, Double.NaN, Double.NaN, "");
        if (exactCompletion) {
            double now = CloudSim.clock();
            for (Host host : getVmAllocationPolicy().<Host>getHostList()) {
                host.updateVmsProcessing(now);
            }
            setLastProcessTime(now);
            processingTrace.record("after_update", processingEventTag, Double.NaN, Double.NaN, "exact_completion");
            return;
        }
        if (!ungated) {
            super.updateCloudletProcessing();
            processingTrace.record("after_update", processingEventTag, Double.NaN, Double.NaN, "stock");
            return;
        }

        double now = CloudSim.clock();
        double next = Double.MAX_VALUE;
        for (Host host : getVmAllocationPolicy().<Host>getHostList()) {
            next = Math.min(next, host.updateVmsProcessing(now));
        }
        if (next < Double.MAX_VALUE) {
            // Preserve CloudSim's existing self-event floor; only the update gate is removed.
            double candidate = next;
            next = Math.max(next, now + CloudSim.getMinTimeBetweenEvents() + 0.01);
            processingTrace.record("next_check", processingEventTag, candidate, next,
                    next > candidate ? "minimum_check_delay_applied" : "candidate_unchanged");
            schedule(getId(), next - now, CloudSimTags.VM_DATACENTER_EVENT);
        }
        setLastProcessTime(now);
        processingTrace.record("after_update", processingEventTag, Double.NaN, Double.NaN, "ungated");
    }

    private void refreshExactChecks() {
        double now = CloudSim.clock();
        for (Host host : getVmAllocationPolicy().<Host>getHostList()) {
            host.updateVmsProcessing(now);
        }
        for (Host host : getVmAllocationPolicy().<Host>getHostList()) {
            for (Vm vm : host.<Vm>getVmList()) {
                if (!(vm.getCloudletScheduler() instanceof SingleTaskCloudletScheduler)) {
                    throw new IllegalStateException("Exact completion needs SingleTaskCloudletScheduler");
                }
                SingleTaskCloudletScheduler scheduler =
                        (SingleTaskCloudletScheduler) vm.getCloudletScheduler();
                double due = scheduler.nextExactCompletionTime(now);
                ExactTick prior = exactChecks.get(vm.getId());
                if (due == Double.MAX_VALUE) {
                    exactChecks.remove(vm.getId());
                    continue;
                }
                int cloudletId = scheduler.runningCloudletId();
                if (prior != null && prior.cloudletId == cloudletId
                        && Math.abs(prior.when - due) <= 1e-9) {
                    continue;
                }
                ExactTick tick = new ExactTick(vm.getId(), cloudletId, due);
                exactChecks.put(vm.getId(), tick);
                processingTrace.record("next_check", processingEventTag, due, due,
                        "exact_completion");
                super.schedule(getId(), due - now, CloudSimTags.VM_DATACENTER_EVENT, tick);
            }
        }
    }

    @Override
    public void shutdownEntity() {
        try {
            super.shutdownEntity();
        } finally {
            processingTrace.close();
        }
    }
}
