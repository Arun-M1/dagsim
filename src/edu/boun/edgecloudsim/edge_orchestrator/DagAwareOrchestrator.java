package edu.boun.edgecloudsim.edge_orchestrator;

import org.cloudbus.cloudsim.Vm;
import edu.boun.edgecloudsim.core.SimManager;
import edu.boun.edgecloudsim.core.SimSettings;
import edu.boun.edgecloudsim.edge_client.Task;
import edu.boun.edgecloudsim.dagsim.DagRuntimeManager;
import edu.boun.edgecloudsim.dagsim.scheduling.*;
import edu.boun.edgecloudsim.cloud_server.CloudVM;
import edu.boun.edgecloudsim.edge_server.EdgeVM;
import edu.boun.edgecloudsim.network.MM1Queue;
import edu.boun.edgecloudsim.network.NetworkModel;
import edu.boun.edgecloudsim.utils.Location;
import org.cloudbus.cloudsim.core.CloudSim;

import java.util.List;

/**
 * An EdgeOrchestrator that delegates decisions to a pluggable SchedulingPolicy.
 * This allows using the new DAG-sim policies (EFT, RL, etc.) within the
 * standard EdgeCloudSim execution flow.
 */
public class DagAwareOrchestrator extends EdgeOrchestrator {
    private final SchedulingPolicy schedulingPolicy;
    private final java.util.Map<Long, PlacementDecision> decisionCache = new java.util.HashMap<>();

    public DagAwareOrchestrator(String policyName, String simScenario, SchedulingPolicy schedulingPolicy) {
        super(policyName, simScenario);
        this.schedulingPolicy = schedulingPolicy;
    }

    @Override
    public void initialize() {
        // Initialization if needed
    }

    @Override
    public int getDeviceToOffload(Task task) {
        PlacementDecision decision = getOrCreatePolicyDecision(task);

        if (decision.destTier == PlacementDecision.TIER_CLOUD) {
            task.setEdgeDcIndex(-1);
            return SimSettings.CLOUD_DATACENTER_ID;
        } else {
            task.setEdgeDcIndex(decision.destDatacenterId);
            return SimSettings.GENERIC_EDGE_DEVICE_ID;
        }
    }

    @Override
    public Vm getVmToOffload(Task task, int deviceId) {
        PlacementDecision decision = getOrCreatePolicyDecision(task);

        try {
            if (decision.destTier == PlacementDecision.TIER_CLOUD) {
                List<CloudVM> vms = SimManager.getInstance().getCloudServerManager().getVmList(decision.destDatacenterId);

                Vm selected = selectVmForDatacenter(vms, true);
                return selected;
            } else {
                List<EdgeVM> vms = SimManager.getInstance().getEdgeServerManager().getVmList(decision.destDatacenterId);

                Vm selected = selectVmForDatacenter(vms, false);
                return selected;
            }
        } finally {
            decisionCache.remove(task.getCloudletId());
        }
    }

    private PlacementDecision getOrCreatePolicyDecision(Task task) {
        long taskKey = task.getCloudletId();
        PlacementDecision cached = decisionCache.get(taskKey);
        if (cached != null) {
            return cached;
        }

        PlacementDecision fresh = getPolicyDecision(task);
        decisionCache.put(taskKey, fresh);
        return fresh;
    }

    private Vm selectVmForDatacenter(List<? extends Vm> vms, boolean cloudTier) {
        if (vms == null || vms.isEmpty()) {
            return null;
        }

        Vm best = null;
        double bestEstimatedAvailableTimeMs = Double.POSITIVE_INFINITY;

        for (Vm vm : vms) {
            int vmDatacenterId = cloudTier ? SimSettings.CLOUD_DATACENTER_ID : vm.getHost().getDatacenter().getId();
            double estimatedAvailableTimeMs = 0.0;
            DagRuntimeManager drm = DagRuntimeManager.getInstance();
            if (drm != null) {
                estimatedAvailableTimeMs = drm.getEstimatedAvailableVmTimeMs(vmDatacenterId, vm.getId());
            }
            if (best == null
                || estimatedAvailableTimeMs < bestEstimatedAvailableTimeMs
                || (estimatedAvailableTimeMs == bestEstimatedAvailableTimeMs && vm.getId() < best.getId())) {
                best = vm;
                bestEstimatedAvailableTimeMs = estimatedAvailableTimeMs;
            }
        }

        return best;
    }

    private PlacementDecision getPolicyDecision(Task task) {
        // Convert Task to TaskContext
        TaskContext context = new TaskContext();
        context.taskId = (task.getDagTaskId() != null) ? task.getDagTaskId() : String.valueOf(task.getCloudletId());
        context.dagId = task.getDagId();
        context.taskType = SimSettings.getInstance().getTaskName(task.getTaskType());
        context.lengthMI = task.getCloudletLength();
        context.cpuMemoryMb = SimSettings.getInstance().getRamForMobileVM(); // Approximation
        context.inputBytes = task.getCloudletFileSize();
        context.outputBytes = task.getCloudletOutputSize();
        context.gpuMemoryMb = 0; // Default
        context.gpuUtilizationPercent = 0;
        context.readyTimeMs = task.getSubmissionTime() * 1000.0;
        context.currentTimeMs = CloudSim.clock() * 1000.0;

        // Build Cluster State snippet
        ClusterState state = buildClusterStateSnapshot(task);

        DagRuntimeManager drm = DagRuntimeManager.getInstance();
        if (drm != null) {
            drm.recordQueueSnapshot(context.dagId, context.taskId, state);
        }

        return schedulingPolicy.decide(context, state);
    }

    public static ClusterState buildClusterStateSnapshot() {
        return buildClusterStateSnapshot(null);
    }

    //take in task, 
    public static ClusterState buildClusterStateSnapshot(Task task) {
        ClusterState state = new ClusterState(CloudSim.clock() * 1000.0);
        DagRuntimeManager drm = DagRuntimeManager.getInstance();
        NetworkModel networkModel = SimManager.getInstance().getNetworkModel();

        // Populate VMs based on EdgeServerManager and CloudServerManager
        int numEdgeDcs = SimSettings.getInstance().getNumOfEdgeDatacenters();
        state.vms = new ClusterState.VMInfo[2][][];

        // Edge Tier
        state.vms[PlacementDecision.TIER_EDGE] = new ClusterState.VMInfo[numEdgeDcs][];
        for (int dc = 0; dc < numEdgeDcs; dc++) {
            List<EdgeVM> edgeVms = SimManager.getInstance().getEdgeServerManager().getVmList(dc);
            state.vms[PlacementDecision.TIER_EDGE][dc] = new ClusterState.VMInfo[edgeVms.size()];
            for (int vmIdx = 0; vmIdx < edgeVms.size(); vmIdx++) {
                EdgeVM curEdgeVm = edgeVms.get(vmIdx);
                ClusterState.VMInfo vmInfo = new ClusterState.VMInfo(curEdgeVm.getId(), dc, PlacementDecision.TIER_EDGE, curEdgeVm.getMips());
                vmInfo.ramMb = curEdgeVm.getRam();
                vmInfo.queuedTaskCount = curEdgeVm.getCloudletScheduler().getCloudletExecList().size();
                vmInfo.waitingTaskCount = curEdgeVm.getCloudletScheduler().getCloudletWaitingList().size();
                vmInfo.totalTaskCount = vmInfo.queuedTaskCount + vmInfo.waitingTaskCount;
                int dcId = curEdgeVm.getHost().getDatacenter().getId();
                if (drm != null) {
                    vmInfo.estimatedAvailableTimeMs = drm.getEstimatedAvailableVmTimeMs(dcId, curEdgeVm.getId());
                    vmInfo.estimatedWaitTimeMs = Math.max(0.0, vmInfo.estimatedAvailableTimeMs - state.currentTimeMs);
                }
                applyNetworkDelays(vmInfo, task, networkModel, dc, dc);
                applyProcessingTime(vmInfo, task);
                applyDatacenterCosts(vmInfo, dcId);
                state.vms[PlacementDecision.TIER_EDGE][dc][vmIdx] = vmInfo;
            }
        }

        // Cloud Tier
        state.vms[PlacementDecision.TIER_CLOUD] = new ClusterState.VMInfo[1][];
        List<CloudVM> cloudVms = SimManager.getInstance().getCloudServerManager().getVmList(0);
        state.vms[PlacementDecision.TIER_CLOUD][0] = new ClusterState.VMInfo[cloudVms.size()];
        for (int vmIdx = 0; vmIdx < cloudVms.size(); vmIdx++) {
            CloudVM curCloudVm = cloudVms.get(vmIdx);
            ClusterState.VMInfo vmInfo = new ClusterState.VMInfo(curCloudVm.getId(), 0, PlacementDecision.TIER_CLOUD, curCloudVm.getMips());
            vmInfo.ramMb = curCloudVm.getRam();
            vmInfo.queuedTaskCount = curCloudVm.getCloudletScheduler().getCloudletExecList().size();
            vmInfo.waitingTaskCount = curCloudVm.getCloudletScheduler().getCloudletWaitingList().size();
            vmInfo.totalTaskCount = vmInfo.queuedTaskCount + vmInfo.waitingTaskCount;
            if (drm != null) {
                vmInfo.estimatedAvailableTimeMs = drm.getEstimatedAvailableVmTimeMs(SimSettings.CLOUD_DATACENTER_ID, curCloudVm.getId());
                vmInfo.estimatedWaitTimeMs = Math.max(0.0, vmInfo.estimatedAvailableTimeMs - state.currentTimeMs);
            }
            applyNetworkDelays(vmInfo, task, networkModel, SimSettings.CLOUD_DATACENTER_ID, SimSettings.CLOUD_DATACENTER_ID);
            applyProcessingTime(vmInfo, task);
            applyDatacenterCosts(vmInfo, curCloudVm.getHost().getDatacenter().getId());
            state.vms[PlacementDecision.TIER_CLOUD][0][vmIdx] = vmInfo;
        }

        return state;
    }

    //helper to get estimated delays of vm at current sim time
    private static void applyNetworkDelays(ClusterState.VMInfo vmInfo, Task task, NetworkModel networkModel, int uploadDestId, int downloadSourceId) {
        if (task == null || networkModel == null) {
            return;
        }

        vmInfo.estimatedUploadDelayMs = networkModel.getUploadDelay(task.getMobileDeviceId(), uploadDestId, task) * 1000.0;
        vmInfo.estimatedDownloadDelayMs = networkModel.getDownloadDelay(downloadSourceId, task.getMobileDeviceId(), task) * 1000.0;

        if (vmInfo.tier == PlacementDecision.TIER_EDGE && networkModel instanceof MM1Queue) {
            Location curLocation = SimManager.getInstance().getMobilityModel()
                    .getLocation(task.getMobileDeviceId(), CloudSim.clock());
            MM1Queue queue = (MM1Queue) networkModel;
            vmInfo.sourceLocationId = curLocation.getServingWlanId();
            vmInfo.targetLocationId = queue.getEdgeDcLocationId(uploadDestId);
            vmInfo.interDcHops = queue.getEdgeRouteHops(curLocation, uploadDestId);
        }
    }

    private static void applyProcessingTime(ClusterState.VMInfo vmInfo, Task task) {
        if (task == null) {
            return;
        }

        double maxMips = Math.max(1e-9, vmInfo.mips);
        vmInfo.estimatedProcessingTimeMs = (task.getCloudletLength() / maxMips) * 1000.0;
    }

    //helper to fill in the cost values of vm at the time of schedule
    private static void applyDatacenterCosts(ClusterState.VMInfo vmInfo, int datacenterId) {
        Double[] costs = SimSettings.datacenterCosts.get(datacenterId);
        if (costs == null) {
            return;
        }
        vmInfo.costPerBw = costs.length > 0 && costs[0] != null ? costs[0] : 0.0;
        vmInfo.costPerSec = costs.length > 1 && costs[1] != null ? costs[1] : 0.0;
        vmInfo.costPerMem = costs.length > 2 && costs[2] != null ? costs[2] : 0.0;
        vmInfo.costPerStorage = costs.length > 3 && costs[3] != null ? costs[3] : 0.0;
    }

    @Override
    public void processEvent(org.cloudbus.cloudsim.core.SimEvent arg0) {
    }

    @Override
    public void shutdownEntity() {
    }

    @Override
    public void startEntity() {
    }
}
