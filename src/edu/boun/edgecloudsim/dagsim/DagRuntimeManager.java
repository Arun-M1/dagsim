package edu.boun.edgecloudsim.dagsim;

import com.google.gson.JsonObject;
import org.cloudbus.cloudsim.Datacenter;
import org.cloudbus.cloudsim.Host;
import org.cloudbus.cloudsim.Vm;
import org.cloudbus.cloudsim.core.CloudSim;
import org.cloudbus.cloudsim.core.SimEntity;
import org.cloudbus.cloudsim.core.SimEvent;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import edu.boun.edgecloudsim.core.SimManager;
import edu.boun.edgecloudsim.core.SimSettings;
import edu.boun.edgecloudsim.dagsim.scheduling.ClusterState;
import edu.boun.edgecloudsim.dagsim.scheduling.QueueSnapshot;
import edu.boun.edgecloudsim.dagsim.scheduling.RemoteRLPolicy;
import edu.boun.edgecloudsim.dagsim.scheduling.TaskContext;
import edu.boun.edgecloudsim.edge_orchestrator.DagAwareOrchestrator;
import edu.boun.edgecloudsim.utils.TaskProperty;
import edu.boun.edgecloudsim.utils.SimLogger;
import edu.boun.edgecloudsim.edge_client.Task;

/**
 * Concrete DagRuntimeManager that integrates DAG tasks into EdgeCloudSim
 * by converting ready tasks to `TaskProperty` and sending them to `SimManager`.
 */
public class DagRuntimeManager extends SimEntity {

    public static final int DAG_SUBMIT = 7001;
    public static final int TASK_READY = 7002;
    public static final int TASK_FINISHED = 7003;

    private List<DagRecord> allDags;
    private Map<String, DagRecord> activeDags;

    // Registry to track which DAG tasks we've sent to SimManager
    // Maps (dagId, taskId) -> (lengthMi, mobileDeviceId, startTime) for reverse
    // lookup
    private Map<String, Map<String, long[]>> dagTaskRegistry = new HashMap<>();
    // Map from CloudSim cloudlet id -> { dagId, taskId }
    private Map<Long, String[]> cloudletToDagMap = new HashMap<>();
    private Map<String, Double> dagCostSoFar = new HashMap<>();
    private Map<String, EstimatedReward> estimatedRewardsByTask = new HashMap<>();
    private final Map<String, QueueSnapshot> queueSnapshots = new HashMap<>();
    private final Map<String, String> decisionSources = new HashMap<>();
    private Map<String, Double> estimatedAvailableVmTimes = new HashMap<>();

    // Singleton instance for global callbacks
    private static DagRuntimeManager instance = null;

    private PrintWriter taskLogWriter;
    private PrintWriter dagLogWriter;
    private PrintWriter rewardLogWriter;
    private PrintWriter comparisonLogWriter;
    private long totalDagRunTimeMs = 0; // Track total runtime across all DAGs
    private int dagsArrivedCount = 0; // DAG_SUBMIT events actually processed
    private long schedulingDecisionCount = 0;
    private int successfullyCompletedDagsCount = 0; // DAGs where all tasks completed without any failure
    private Set<String> failedDagIds = new HashSet<>(); // DAGs that had at least one task failure
    private final Set<String> dagsWithScheduledTasks = new HashSet<>(); // DAGs that reached scheduling path

    private long rewardSampleCount = 0;
    private double minLatencyTerm = Double.POSITIVE_INFINITY;
    private double maxLatencyTerm = Double.NEGATIVE_INFINITY;
    private double sumLatencyTerm = 0.0;
    private double minCostTerm = Double.POSITIVE_INFINITY;
    private double maxCostTerm = Double.NEGATIVE_INFINITY;
    private double sumCostTerm = 0.0;
    private double minReward = Double.POSITIVE_INFINITY;
    private double maxReward = Double.NEGATIVE_INFINITY;
    private double sumReward = 0.0;
    private RewardBounds runtimeRewardBounds = null;

    private boolean rlDecisionInFlight = false;
    private final java.util.Queue<TaskRecord> pendingReadyTasks = new java.util.LinkedList<>();
    private EstimatedReward terminalEstimate;
    private TaskRecord terminalTask;

    private static class RewardBounds {
        String normalization;
        double latencyMinMs;
        double latencyMaxMs;
        double latencyMeanMs;
        double latencyStdMs;
        double costMin;
        double costMax;
        double costMean;
        double costStd;

        boolean matches(String normalization, double latencyMinMs, double latencyMaxMs,
                double latencyMeanMs, double latencyStdMs, double costMin, double costMax,
                double costMean, double costStd) {
            return this.normalization.equals(normalization)
                    && Double.compare(this.latencyMinMs, latencyMinMs) == 0
                    && Double.compare(this.latencyMaxMs, latencyMaxMs) == 0
                    && Double.compare(this.latencyMeanMs, latencyMeanMs) == 0
                    && Double.compare(this.latencyStdMs, latencyStdMs) == 0
                    && Double.compare(this.costMin, costMin) == 0
                    && Double.compare(this.costMax, costMax) == 0
                    && Double.compare(this.costMean, costMean) == 0
                    && Double.compare(this.costStd, costStd) == 0;
        }
    }

    private static class ExecutionTimeStats {
        long count;
        long edgeCount;
        long cloudCount;
        double totalMs;
        double edgeTotalMs;
        double cloudTotalMs;

        void add(double executionTimeMs, int tier) {
            count++;
            totalMs += executionTimeMs;
            if (tier == SimSettings.VM_TYPES.EDGE_VM.ordinal()) {
                edgeCount++;
                edgeTotalMs += executionTimeMs;
            } else if (tier == SimSettings.VM_TYPES.CLOUD_VM.ordinal()) {
                cloudCount++;
                cloudTotalMs += executionTimeMs;
            }
        }
    }

    // Extra estimate fields are logged to explain how the immediate reward was produced.
    private static class EstimatedReward {
        double latencyMs;
        double cost;
        double latencyTerm;
        double costTerm;
        double reward;
        double uploadDelayMs;
        double processingTimeMs;
        double downloadDelayMs;
        int activeCloudlets;
        double taskReadyAtDcMs;
        int vmId;
        double vmAvailableMs;
        double vmStartMs;
        double vmFinishMs;
        double dcWaitMs;
        double responseDoneMs;
        double endToEndLatencyMs;
        boolean feedbackRecorded;
        boolean budgetViolated;
        RemoteRLPolicy.DecisionTrace trace;
        JsonObject comparisonLog;
    }

    public DagRuntimeManager(String name, List<DagRecord> dags) {
        super(name);
        this.allDags = dags;
        this.activeDags = new HashMap<>();

        try {
            this.taskLogWriter = new PrintWriter(new FileWriter("task_log.csv"));
            this.dagLogWriter = new PrintWriter(new FileWriter("dag_summary.csv"));
            this.rewardLogWriter = new PrintWriter(new FileWriter("reward_log.csv"));
            if ("1".equals(System.getenv("DAGSIM_ESTIMATE_ACTUAL_LOG"))) {
                this.comparisonLogWriter = new PrintWriter(new FileWriter("estimate_actual.log"));
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to open DAG log files", e);
        }
        writeTaskLogHeader();
        writeDagLogHeader();
        writeRewardLogHeader();
        instance = this;
        // Local policies have no Python /act response to initialize reward normalization.
        SimSettings ss = SimSettings.getInstance();
        boolean usesReference = usesRewardReference(ss.getRlRewardNormalization());
        setRuntimeRewardNormalization(ss.getRlRewardNormalization(),
                usesReference ? 0.0 : ss.getRlLatencyMinMs(),
                usesReference ? ss.getRlLatencyReferenceMs() : ss.getRlLatencyMaxMs(),
                ss.getRlLatencyMeanMs(), ss.getRlLatencyStdMs(),
                usesReference ? 0.0 : ss.getRlCostMin(),
                usesReference ? ss.getRlCostReference() : ss.getRlCostMax(),
                ss.getRlCostMean(), ss.getRlCostStd());
    }

    public static DagRuntimeManager getInstance() {
        return instance;
    }

    public void recordDecisionSource(String dagId, String taskId, String source) {
        if (dagId != null && taskId != null) {
            decisionSources.put(taskKey(dagId, taskId), source);
        }
    }

    public void recordQueueSnapshot(String dagId, String taskId, ClusterState state) {
        if (dagId != null && taskId != null && state != null && state.vms != null) {
            queueSnapshots.put(taskKey(dagId, taskId), new QueueSnapshot(state));
        }
    }

    @Override
    public void startEntity() {
        // No initialization actions required at start; entity ready to receive events.
    }

    public int getActiveDagsCount() {
        return activeDags.size();
    }

    public Map<String, DagRecord> getActiveDags() {
        return activeDags;
    }

    public double getDagCostSoFar(String dagId) {
        return dagCostSoFar.getOrDefault(dagId, 0.0);
    }

    public double getEstimatedAvailableVmTimeMs(int datacenterId, int vmId) {
        return estimatedAvailableVmTimes.getOrDefault(getVmKey(datacenterId, vmId), 0.0);
    }

    public void setRuntimeRewardBounds(double latencyMinMs, double latencyMaxMs, double costMin, double costMax) {
        setRuntimeRewardNormalization("minmax", latencyMinMs, latencyMaxMs, 0.0, 1.0, costMin, costMax, 0.0, 1.0);
    }

    private static boolean usesRewardReference(String mode) {
        return "soft_saturation".equals(mode) || "linear".equals(mode);
    }

    public void setRuntimeRewardNormalization(String normalization, double latencyMinMs, double latencyMaxMs,
            double latencyMeanMs, double latencyStdMs, double costMin, double costMax,
            double costMean, double costStd) {
        String mode = "minmax";
        if (normalization != null) {
            mode = normalization.trim().toLowerCase();
        }

        if (!"minmax".equals(mode) && !"zscore".equals(mode) && !usesRewardReference(mode)) {
            throw new IllegalArgumentException("Unsupported reward normalization mode: " + normalization);
        }
        if ("linear".equals(mode) && (!Double.isFinite(latencyMaxMs) || latencyMaxMs <= 0.0
                || !Double.isFinite(costMax) || costMax <= 0.0)) {
            throw new IllegalArgumentException("Linear reward references must be finite and positive");
        }

        if (runtimeRewardBounds != null
                && runtimeRewardBounds.matches(mode, latencyMinMs, latencyMaxMs, latencyMeanMs,
                        latencyStdMs, costMin, costMax, costMean, costStd)) {
            return;
        }

        RewardBounds bounds = new RewardBounds();
        bounds.normalization = mode;
        bounds.latencyMinMs = latencyMinMs;
        bounds.latencyMaxMs = latencyMaxMs;
        bounds.latencyMeanMs = latencyMeanMs;
        bounds.latencyStdMs = latencyStdMs;
        bounds.costMin = costMin;
        bounds.costMax = costMax;
        bounds.costMean = costMean;
        bounds.costStd = costStd;
        runtimeRewardBounds = bounds;

        if (usesRewardReference(mode)) {
            System.out.println(String.format(
                    "[RL] Runtime reward normalization set: mode=%s latency_reference_ms %.6f, cost_reference %.12f",
                    mode,
                    latencyMaxMs,
                    costMax));
        } else {
            System.out.println(String.format(
                    "[RL] Runtime reward normalization set: mode=%s latency_ms %.6f..%.6f mean/std %.6f/%.6f, cost %.12f..%.12f mean/std %.12f/%.12f",
                    mode,
                    latencyMinMs,
                    latencyMaxMs,
                    latencyMeanMs,
                    latencyStdMs,
                    costMin,
                    costMax,
                    costMean,
                    costStd));
        }
    }

    public void scheduleAllDagSubmissions() {
        for (DagRecord dag : allDags) {
            double submitTimeSeconds = dag.getSubmitAtSimMs() / 1000.0;
            CloudSim.send(getId(), this.getId(), submitTimeSeconds, DAG_SUBMIT, dag);
        }
    }

    @Override
    public void processEvent(SimEvent ev) {
        switch (ev.getTag()) {
            case DAG_SUBMIT:
                processDagSubmit((DagRecord) ev.getData());
                break;
            case TASK_READY:
                processTaskReady((TaskRecord) ev.getData());
                break;
            case TASK_FINISHED:
                processTaskFinished((TaskRecord) ev.getData());
                break;
            default:
                break;
        }
    }

    private void processDagSubmit(DagRecord dag) {
        double submitTime = CloudSim.clock() * 1000.0;
        dag.setState(DagRecord.DagState.SUBMITTED);
        activeDags.put(dag.getDagId(), dag);
        dagCostSoFar.put(dag.getDagId(), 0.0);
        dagsArrivedCount++;

        System.out.println(String.format("[%s] [%.2f] DAG submitted: %s with %d tasks",
                dag.getApplicationName(),
                CloudSim.clock(),
                dag.getDagId(),
                dag.getTotalTasks()));

        // Queue only root tasks (no remaining dependencies) as READY
        for (TaskRecord task : dag.getTasksById().values()) {
            if (task.getRemainingDeps() == 0) {
                task.setReadyTimeMs(submitTime);
                task.setState(TaskRecord.TaskState.READY);
                // Use zero delay for task readiness to avoid nondeterministic jitter
                // (ordering differences cause different queueing outcomes).
                CloudSim.send(getId(), this.getId(), 0.0, TASK_READY, task);
            }
        }
    }
    //task is ready and is now being scheduled
    private void processTaskReady(TaskRecord task) {
        if (task == null) {
            if (usesRemoteRlPolicy() && !rlDecisionInFlight && !pendingReadyTasks.isEmpty()) {
                TaskRecord nextTask = pendingReadyTasks.poll();
                processTaskReady(nextTask);
            }
            return;
        }
        String dagId = findDagIdForTask(task);
        DagRecord dag = activeDags.get(dagId);

        if (dag == null) {
            System.err.println("ERROR: DAG not found for task " + task.getTaskId());
            return;
        }

        // Remote RL has a Gymnasium step handshake. Other policies should not
        // block scheduling and can dispatch ready tasks immediately.
        if (usesRemoteRlPolicy() && rlDecisionInFlight) {
            boolean wasEmpty = pendingReadyTasks.isEmpty();
            pendingReadyTasks.add(task);

            if (wasEmpty) {
                CloudSim.send(getId(), this.getId(), 0.01, TASK_READY, null);
            }
            return;
        }

        if (usesRemoteRlPolicy()) {
            rlDecisionInFlight = true;
        }

        double readyTime = CloudSim.clock();
        task.setState(TaskRecord.TaskState.SCHEDULED);
        task.setScheduledTimeMs(readyTime * 1000.0);
        task.setSchedulingOrder(++schedulingDecisionCount);

        SimSettings ss = SimSettings.getInstance();

        long lengthMi = (long) (task.getDurationMs() * ss.getAlibabaMips() / 1000.0);
        if (lengthMi <= 0) {
            lengthMi = 1;
        }

        int taskTypeIdx = ss.getTaskTypeIndex(task.getTaskType());
        if (taskTypeIdx == -1) {
            taskTypeIdx = 0;
        }

        double[] appProps = ss.getTaskLookUpTable()[taskTypeIdx];
        long inputBytes = (long) (appProps[5] * 1024.0);
        long outputBytes = (long) (appProps[6] * 1024.0);

        if (inputBytes <= 0) {
            inputBytes = 1024;
        }
        if (outputBytes <= 0) {
            outputBytes = 1024;
        }

        int numDevices = ss.getMaxNumOfMobileDev();
        int mobileDeviceId = Math.abs(task.getTaskId().hashCode()) % numDevices;

        TaskProperty tp = new TaskProperty(
            readyTime, mobileDeviceId, taskTypeIdx, 1,
            lengthMi, inputBytes, outputBytes,
            dagId, task.getTaskId()
        );

        // Send to SimManager AFTER RL decision is triggered via /act
        CloudSim.send(getId(), SimManager.getInstance().getId(), 0.0, 0, tp);

        dagsWithScheduledTasks.add(dagId);
    }

    /**
     * Register mapping from CloudSim cloudlet id to DAG identifiers so we can
     * find the corresponding TaskRecord when the cloudlet finishes.
     */
    public void registerCloudletMapping(long cloudletId, String dagId, String taskId) {
        if (dagId != null && taskId != null) {
            cloudletToDagMap.put(cloudletId, new String[] { dagId, taskId });
        }
    }

    /** Estimate after upload, using the current simulation time as DC arrival. */
    public double recordRewardAtArrival(Task cloudlet, double vmMips, int activeCloudlets, double uploadDelaySec, double downloadDelaySec) {
        return recordEstimatedReward(cloudlet, vmMips, activeCloudlets, uploadDelaySec,
                downloadDelaySec, CloudSim.clock() * 1000.0);
    }

    public boolean estimatesBeforeUpload() {
        // All local policies follow estimated-reward RL timing; keep both RL modes unchanged.
        return !usesRemoteRlPolicy() || SimSettings.getInstance().useEstimatedRlReward();
    }

    public boolean hasEstimatedReward(Task cloudlet) {
        return estimatedRewardsByTask.containsKey(taskKey(cloudlet.getDagId(), cloudlet.getDagTaskId()));
    }

    /** Estimate using an explicit DC-arrival timestamp, including before-upload reservations. */
    public double recordEstimatedReward(Task cloudlet, double vmMips, int activeCloudlets,
            double uploadDelaySec, double downloadDelaySec, double taskReadyAtDcMs) {
        if (cloudlet == null || cloudlet.getDagId() == null || cloudlet.getDagTaskId() == null) {
            return 0.0;
        }

        DagRecord dag = activeDags.get(cloudlet.getDagId());
        if (dag == null) {
            return 0.0;
        }
        TaskRecord task = dag.getTask(cloudlet.getDagTaskId());
        if (task == null) {
            return 0.0;
        }

        double safeVmMips = Math.max(1e-9, vmMips); // prevent divide by 0
        double estimatedProcessingSec = cloudlet.getCloudletLength() / safeVmMips;
        double estimatedDownloadDelaySec = downloadDelaySec;

        //get information of vm from hashmap
        String vmKey = getVmKey(cloudlet.getAssociatedDatacenterId(), cloudlet.getAssociatedVmId());
        double vmAvailableMs = estimatedAvailableVmTimes.getOrDefault(vmKey, 0.0);
        double vmStartMs = Math.max(taskReadyAtDcMs, vmAvailableMs);
        double vmFinishMs = vmStartMs + estimatedProcessingSec * 1000.0;

        EstimatedReward estimate = new EstimatedReward();
        estimate.uploadDelayMs = Math.max(0.0, uploadDelaySec) * 1000.0;
        estimate.processingTimeMs = estimatedProcessingSec * 1000.0;
        estimate.downloadDelayMs = estimatedDownloadDelaySec * 1000.0;
        double[] estimatedCosts = estimateCloudletCost(cloudlet, estimatedProcessingSec);
        estimate.cost = estimatedCosts[0] + estimatedCosts[1];
        estimate.activeCloudlets = activeCloudlets;
        estimate.taskReadyAtDcMs = taskReadyAtDcMs;
        estimate.vmId = cloudlet.getAssociatedVmId();
        estimate.vmAvailableMs = vmAvailableMs;
        estimate.vmStartMs = vmStartMs;
        estimate.vmFinishMs = vmFinishMs;
        estimate.dcWaitMs = Math.max(0.0, vmStartMs - taskReadyAtDcMs);
        estimate.responseDoneMs = vmFinishMs + estimate.downloadDelayMs;
        estimate.endToEndLatencyMs = Math.max(0.0,
                estimate.responseDoneMs - task.getScheduledTimeMs());
        estimate.latencyMs = estimate.endToEndLatencyMs;
        estimatedAvailableVmTimes.put(vmKey, vmFinishMs);

        SimSettings ss = SimSettings.getInstance();
        estimate.latencyTerm = ss.getRlAlphaL() * rewardLatencyComponent(estimate.latencyMs, ss);
        estimate.costTerm = ss.getRlAlphaC() * rewardCostComponent(estimate.cost, ss);
        estimate.reward = -1.0 * (estimate.latencyTerm + estimate.costTerm);
        if (dagCostSoFar.getOrDefault(cloudlet.getDagId(), 0.0) + estimate.cost > ss.getRlBudgetCost()) {
            estimate.reward += ss.getRlBudgetPenalty();
        }

        estimatedRewardsByTask.put(taskKey(cloudlet.getDagId(), cloudlet.getDagTaskId()), estimate);
        logTaskEstimate(cloudlet, task, dag, estimate, estimatedCosts, vmMips);

        if (ss.useEstimatedRlReward()) {
            postEstimatedObservation(cloudlet, task, dag, estimate);
        }
        return estimate.dcWaitMs;
    }

    /**
     * Called by external components when a cloudlet finishes. This looks up the
     * DAG task and forwards to the internal completion handler.
     */
    public void onTaskCloudletFinished(Task cloudlet) {
        long cloudletId = cloudlet.getCloudletId();
        String[] ids = cloudletToDagMap.get(cloudletId);
        if (ids == null)
            return; // not a DAG task

        String dagId = ids[0];
        String taskId = ids[1];

        DagRecord dag = activeDags.get(dagId);
        if (dag == null) {
            // maybe it was moved to completed list; try allDags
            for (DagRecord d : allDags) {
                if (d.getDagId().equals(dagId)) {
                    dag = d;
                    break;
                }
            }
        }
        if (dag == null)
            return;

        TaskRecord task = dag.getTask(taskId);
        if (task == null)
            return;

        // Extract timing and split-up info from Task and SimLogger
        double finishClock = CloudSim.clock();
        task.setFinishTimeMs(finishClock * 1000.0);
        task.setStartTimeMs(cloudlet.getExecStartTime() * 1000.0);
        task.setActualExecutionTimeMs(cloudlet.getActualCPUTime() * 1000.0);
        task.setAssignedVmId(cloudlet.getAssociatedVmId());
        task.setAssignedDatacenterId(cloudlet.getAssociatedDatacenterId());
        int tier = (cloudlet.getAssociatedDatacenterId() == SimSettings.CLOUD_DATACENTER_ID)
                ? SimSettings.VM_TYPES.CLOUD_VM.ordinal()
                : SimSettings.VM_TYPES.EDGE_VM.ordinal();
        task.setAssignedTier(tier);

        // Fetch deep metrics from SimLogger
        Map<String, Double> metrics = SimLogger.getInstance().getTaskMetrics((int) cloudletId);
        double actualCost = 0.0;
        double bwCost = 0.0;
        double cpuCost = 0.0;
        String costSource = "missing_metrics";
        if (metrics != null) {
            task.setUploadDelayMs(metrics.getOrDefault("lanUploadDelay", 0.0) * 1000.0
                    + metrics.getOrDefault("wanUploadDelay", 0.0) * 1000.0);
            task.setDownloadDelayMs(metrics.getOrDefault("lanDownloadDelay", 0.0) * 1000.0
                    + metrics.getOrDefault("wanDownloadDelay", 0.0) * 1000.0);
            task.setNetworkDelayMs(metrics.getOrDefault("netDelay", 0.0) * 1000.0);
            bwCost = metrics.getOrDefault("bwCost", 0.0);
            cpuCost = metrics.getOrDefault("cpuCost", 0.0);
            actualCost = bwCost + cpuCost;
            costSource = "sim_logger";

            // double queueDelay = (task.getStartTimeMs() - task.getScheduledTimeMs());
            // task.setQueueDelayMs(Math.max(0, queueDelay));
        }
        double vmQueueArrivalTimeMs = cloudlet.getVmQueueArrivalTimeMs();
        if (vmQueueArrivalTimeMs < 0.0) {
            vmQueueArrivalTimeMs = task.getScheduledTimeMs();
        }
        double queueDelay = task.getStartTimeMs() - vmQueueArrivalTimeMs;
        task.setQueueDelayMs(Math.max(0, queueDelay));
        if (actualCost <= 0.0) {
            double[] fallbackCosts = estimateCloudletCost(cloudlet);
            bwCost = fallbackCosts[0];
            cpuCost = fallbackCosts[1];
            actualCost = bwCost + cpuCost;
            costSource = "fallback_cloudlet";
        }

        // double actualLatency = Math.max(0.0, task.getFinishTimeMs() - task.getReadyTimeMs());
        
        // Timer for latency starts task scheduled using RL agent action.
        double readyWaitMs = Math.max(0.0, task.getScheduledTimeMs() - task.getReadyTimeMs());
        double actualLatency = Math.max(0.0, task.getFinishTimeMs() - task.getScheduledTimeMs());
        EstimatedReward estimate = estimatedRewardsByTask.remove(taskKey(dagId, taskId));
        boolean feedbackAlreadyRecorded = estimate != null && estimate.feedbackRecorded;
        double previousCostSoFar = dagCostSoFar.getOrDefault(dagId, 0.0);
        if (feedbackAlreadyRecorded) {
            previousCostSoFar = Math.max(0.0, previousCostSoFar - estimate.cost);
        }
        double newCostSoFar = previousCostSoFar + actualCost;
        dagCostSoFar.put(dagId, newCostSoFar);

        SimSettings ss = SimSettings.getInstance();
        double latencyTerm = ss.getRlAlphaL() * rewardLatencyComponent(actualLatency, ss);
        double costTerm = ss.getRlAlphaC() * rewardCostComponent(actualCost, ss);
        double budgetPenaltyApplied = 0.0;
        double reward = -1.0 * (latencyTerm + costTerm);
        boolean budgetViolated = newCostSoFar > ss.getRlBudgetCost();
        if (budgetViolated) {
            budgetPenaltyApplied = ss.getRlBudgetPenalty();
            reward += budgetPenaltyApplied;
        }
        RemoteRLPolicy.DecisionTrace trace = RemoteRLPolicy.consumeTrace(dagId, taskId);
        if (trace == null && estimate != null) {
            trace = estimate.trace;
        }
        if (!feedbackAlreadyRecorded) {
            updateRewardSummary(latencyTerm, costTerm, reward);
        }
        logTaskActual(cloudlet, task, dag, estimate, trace, vmQueueArrivalTimeMs,
                actualLatency, actualCost, bwCost, cpuCost, costSource,
                latencyTerm, costTerm, budgetPenaltyApplied, reward);
        logRewardBreakdown(task, dag, actualLatency, readyWaitMs, actualCost, bwCost, cpuCost, costSource, trace, estimate,
                newCostSoFar, latencyTerm, costTerm, budgetPenaltyApplied, reward, budgetViolated);

        processTaskFinished(task);

        boolean done = activeDags.isEmpty() && (dagsArrivedCount >= allDags.size());

        DagRecord nextDag = done ? null : findAnyActiveDagWithPendingTask();
        double nextCostSoFar = (!done && nextDag != null)
                ? dagCostSoFar.getOrDefault(nextDag.getDagId(), 0.0)
                : 0.0;
        JsonObject nextState = buildNextStateJson(done, task, nextCostSoFar);

        if (!feedbackAlreadyRecorded) {
            RemoteRLPolicy.postObservation(
                    ss.getRlServiceUrl(),
                    ss.getRlHttpTimeoutMs(),
                    trace,
                    nextState,
                    reward,
                    done,
                    actualLatency,
                    actualCost,
                    nextCostSoFar,
                    ss.getRlBudgetCost(),
                    budgetViolated);

            releaseRlDecisionPipeline();
        }
        finishEstimatedEpisode(done);
        // cleanup mapping
        cloudletToDagMap.remove(cloudletId);
    }

    /**
     * Called by SimManager when a task fails (e.g. WLAN/mobility failure).
     * Without this, rlDecisionInFlight stays true forever and the simulation hangs.
     */
    public void onTaskFailed(Task cloudlet) {
        long cloudletId = cloudlet.getCloudletId();
        String[] ids = cloudletToDagMap.remove(cloudletId);
        if (ids == null) {
            return; // not a DAG task
        }

        String dagId = ids[0];
        String taskId = ids[1];
        queueSnapshots.remove(taskKey(dagId, taskId));
        decisionSources.remove(taskKey(dagId, taskId));

        DagRecord dag = activeDags.get(dagId);
        if (dag == null) {
            for (DagRecord d : allDags) {
                if (d.getDagId().equals(dagId)) {
                    dag = d;
                    break;
                }
            }
        }
        if (dag != null) {
            TaskRecord task = dag.getTask(taskId);
            if (task != null) {
                task.setState(TaskRecord.TaskState.DONE);
                dag.incrementCompletedTasks();
                System.out.println(String.format(
                        "[%s] [%.2f] Task FAILED (network): %s of %s (%d/%d)",
                        dag.getApplicationName(), CloudSim.clock(),
                        taskId, dagId,
                        dag.getCompletedTasks(), dag.getTotalTasks()));

                // Cascade failure to all downstream tasks that can no longer run
                cascadeFailure(dag, task);
                failedDagIds.add(dagId); // Mark this DAG as having at least one failure

                // If this failure (+ cascade) completes the DAG
                if (dag.isComplete()) {
                    dag.setState(DagRecord.DagState.COMPLETE);
                    dag.setCompleteTimeMs(CloudSim.clock() * 1000.0);
                    activeDags.remove(dagId);
                    dagCostSoFar.remove(dagId);
                }
            }
        }

        // Send penalty observation to Python if an RL trace was stored for this task
        RemoteRLPolicy.DecisionTrace trace = RemoteRLPolicy.consumeTrace(dagId, taskId);
        EstimatedReward estimate = estimatedRewardsByTask.remove(taskKey(dagId, taskId));
        boolean feedbackAlreadyRecorded = estimate != null && estimate.feedbackRecorded;
        if (trace == null && estimate != null) {
            trace = estimate.trace;
        }
        if (!feedbackAlreadyRecorded && trace != null) {
            SimSettings ss = SimSettings.getInstance();
            boolean done = activeDags.isEmpty() && (dagsArrivedCount >= allDags.size());
            DagRecord nextDag = done ? null : findAnyActiveDagWithPendingTask();
            double nextCost = (!done && nextDag != null)
                    ? dagCostSoFar.getOrDefault(nextDag.getDagId(), 0.0)
                    : 0.0;
            JsonObject nextState = buildNextStateJson(done, null, nextCost);

            // Apply a large latency penalty for the failed task
            double penalty = ss.getRlBudgetPenalty();
            RemoteRLPolicy.postObservation(
                    ss.getRlServiceUrl(),
                    ss.getRlHttpTimeoutMs(),
                    trace,
                    nextState,
                    penalty,
                    done,
                    0.0,
                    0.0,
                    nextCost,
                    ss.getRlBudgetCost(),
                    false);
        }

        if (!feedbackAlreadyRecorded) {
            releaseRlDecisionPipeline();
        }
        finishEstimatedEpisode(activeDags.isEmpty() && dagsArrivedCount >= allDags.size());
    }


    private void processTaskFinished(TaskRecord task) {
        String dagId = findDagIdForTask(task);
        DagRecord dag = activeDags.get(dagId);

        if (dag == null) {
            System.err.println("ERROR: DAG not found for completed task " + task.getTaskId());
            return;
        }

        // Task Record is already updated with finish time in onTaskCloudletFinished
        task.setState(TaskRecord.TaskState.DONE);
        dag.incrementCompletedTasks();

        System.out.println(String.format("[%s] [%.2f] Task finished: %s of %s (%d/%d)",
                dag.getApplicationName(),
                CloudSim.clock(),
                task.getTaskId(),
                dag.getDagId(),
                dag.getCompletedTasks(),
                dag.getTotalTasks()));

        logTaskCompletion(task, dag);

        for (String childTaskId : task.getChildren()) {
            TaskRecord child = dag.getTask(childTaskId);
            if (child != null) {
                child.decrementRemainingDeps();
                if (child.getRemainingDeps() == 0) {
                    child.setReadyTimeMs(task.getFinishTimeMs());
                    child.setState(TaskRecord.TaskState.READY);
                    CloudSim.send(getId(), this.getId(), 0, TASK_READY, child);
                }
            }
        }

        if (dag.isComplete()) {
            dag.setState(DagRecord.DagState.COMPLETE);
            dag.setCompleteTimeMs(task.getFinishTimeMs());
            long makespanMs = (long) dag.getMakespanMs();
            totalDagRunTimeMs += makespanMs; // Accumulate total runtime
            if (!failedDagIds.contains(dagId)) {
                successfullyCompletedDagsCount++; // Only count if no tasks failed in this DAG
            }
            System.out.println("[" + String.format("%.2f", CloudSim.clock()) + "] DAG complete: " + dagId
                    + " Makespan: " + String.format("%.2f", (double) makespanMs) + " ms");
            logDagCompletion(dag);
            edu.boun.edgecloudsim.utils.SimLogger.getInstance().addCompletedDag(); // Track DAG completion for cost
                                                                                   // summary
            activeDags.remove(dagId);
            dagCostSoFar.remove(dagId);
        }
    }

    /**
     * Helper function that marks all tasks in the dag with failed task as done to terminate.
     */
    private void cascadeFailure(DagRecord dag, TaskRecord failedTask) {
        for (String childId : failedTask.getChildren()) {
            TaskRecord child = dag.getTask(childId);
            if (child != null && child.getState() != TaskRecord.TaskState.DONE) {
                child.setState(TaskRecord.TaskState.DONE);
                dag.incrementCompletedTasks();
                System.out.println(String.format(
                    "[%s] [%.2f] Task SKIPPED (upstream failed): %s of %s (%d/%d)",
                    dag.getApplicationName(), CloudSim.clock(),
                    childId, dag.getDagId(),
                    dag.getCompletedTasks(), dag.getTotalTasks()));
                cascadeFailure(dag, child); // recurse to grandchildren
            }
        }
    }

    private String findDagIdForTask(TaskRecord task) {
        for (DagRecord dag : allDags) {
            if (dag.getTask(task.getTaskId()) != null) {
                return dag.getDagId();
            }
        }
        return null;
    }

    private String taskKey(String dagId, String taskId) {
        return dagId + "::" + taskId;
    }

    private void postEstimatedObservation(Task cloudlet, TaskRecord task, DagRecord dag, EstimatedReward estimate) {
        String dagId = cloudlet.getDagId();
        String taskId = cloudlet.getDagTaskId();
        RemoteRLPolicy.DecisionTrace trace = RemoteRLPolicy.consumeTrace(dagId, taskId);
        if (trace == null) {
            return;
        }

        estimate.trace = trace;
        estimate.feedbackRecorded = true;

        double newCostSoFar = dagCostSoFar.getOrDefault(dagId, 0.0) + estimate.cost;
        dagCostSoFar.put(dagId, newCostSoFar);
        updateRewardSummary(estimate.latencyTerm, estimate.costTerm, estimate.reward);

        estimate.budgetViolated = newCostSoFar > SimSettings.getInstance().getRlBudgetCost();
        if (!hasFutureDecisions()) {
            // The last decision may finish before older tasks. End its Gym step only
            // when all results return, without sending a second reward for any task.
            terminalEstimate = estimate;
            terminalTask = task;
            return;
        }

        sendEstimatedObservation(task, estimate, false);
        releaseRlDecisionPipeline();
    }

    private void sendEstimatedObservation(TaskRecord task, EstimatedReward estimate, boolean done) {
        SimSettings ss = SimSettings.getInstance();
        DagRecord nextDag = done ? null : findAnyActiveDagWithPendingTask();
        double nextCostSoFar = (nextDag != null)
                ? dagCostSoFar.getOrDefault(nextDag.getDagId(), 0.0)
                : 0.0;
        JsonObject nextState = buildNextStateJson(done, task, nextCostSoFar);

        RemoteRLPolicy.postObservation(
                ss.getRlServiceUrl(),
                ss.getRlHttpTimeoutMs(),
                estimate.trace,
                nextState,
                estimate.reward,
                done,
                estimate.latencyMs,
                estimate.cost,
                nextCostSoFar,
                ss.getRlBudgetCost(),
                estimate.budgetViolated);
    }

    private boolean hasFutureDecisions() {
        if (dagsArrivedCount < allDags.size()) {
            return true;
        }

        for (DagRecord dag : activeDags.values()) {
            for (TaskRecord task : dag.getTasksById().values()) {
                if (task.getState() == TaskRecord.TaskState.CREATED
                        || task.getState() == TaskRecord.TaskState.READY) {
                    return true;
                }
            }
        }
        return false;
    }

    private void finishEstimatedEpisode(boolean done) {
        if (done && terminalEstimate != null) {
            sendEstimatedObservation(terminalTask, terminalEstimate, true);
            terminalEstimate = null;
            terminalTask = null;
            releaseRlDecisionPipeline();
        }
    }

    private void releaseRlDecisionPipeline() {
        rlDecisionInFlight = false;
        if (!pendingReadyTasks.isEmpty()) {
            TaskRecord nextTask = pendingReadyTasks.poll();
            processTaskReady(nextTask);
        }
    }

    private boolean usesRemoteRlPolicy() {
        String[] policies = SimSettings.getInstance().getOrchestratorPolicies();
        if (policies == null) {
            return false;
        }
        for (String policy : policies) {
            if ("REMOTE_RL".equalsIgnoreCase(policy != null ? policy.trim() : "")) {
                return true;
            }
        }
        return false;
    }

    private String getVmKey(int datacenterId, int vmId) {
        return datacenterId + "::" + vmId;
    }

    private JsonObject buildNextStateJson(boolean done, TaskRecord fallbackTask, double nextCostSoFar) {
        DagRecord nextDag = done ? null : findAnyActiveDagWithPendingTask();
        TaskRecord nextPendingTask = done ? null : findAnyPendingTaskAcrossActiveDags();
        TaskContext nextTaskCtx = buildTaskContextForNextState(nextDag, nextPendingTask, fallbackTask);
        ClusterState nextClusterState = DagAwareOrchestrator.buildClusterStateSnapshot();
        SimSettings ss = SimSettings.getInstance();
        return RemoteRLPolicy.buildStateJson(
                nextTaskCtx,
                nextClusterState,
                nextCostSoFar,
                ss.getRlBudgetCost(),
                getActiveDagsCount());
    }

    private TaskRecord findAnyPendingTask(DagRecord dag) {
        if (dag == null) {
            return null;
        }
        for (TaskRecord t : dag.getTasksById().values()) {
            if (t.getState() == TaskRecord.TaskState.READY || t.getState() == TaskRecord.TaskState.SCHEDULED) {
                return t;
            }
        }
        for (TaskRecord t : dag.getTasksById().values()) {
            if (t.getState() != TaskRecord.TaskState.DONE) {
                return t;
            }
        }
        return null;
    }

    private DagRecord findAnyActiveDagWithPendingTask() {
        for (DagRecord dag : activeDags.values()) {
            TaskRecord pending = findAnyPendingTask(dag);
            if (pending != null) {
                return dag;
            }
        }
        return activeDags.values().stream().findFirst().orElse(null);
    }

    private TaskRecord findAnyPendingTaskAcrossActiveDags() {
        for (DagRecord dag : activeDags.values()) {
            TaskRecord pending = findAnyPendingTask(dag);
            if (pending != null) {
                return pending;
            }
        }
        return null;
    }

    private TaskContext buildTaskContextForNextState(DagRecord dag, TaskRecord candidate, TaskRecord fallbackTask) {
        TaskRecord base = (candidate != null) ? candidate : fallbackTask;
        TaskContext ctx = new TaskContext();
        // ctx.dagId = (dag != null) ? dag.getDagId() : (fallbackTask != null ? findDagIdForTask(fallbackTask) : "NA");
        String resolvedDagId;
        if (dag != null) {
            resolvedDagId = dag.getDagId();
        } else if (base != null) {
            resolvedDagId = findDagIdForTask(base);
        } else if (fallbackTask != null) {
            resolvedDagId = findDagIdForTask(fallbackTask);
        } else {
            resolvedDagId = "NA";
        }
        ctx.dagId = resolvedDagId;
        ctx.taskId = (base != null) ? base.getTaskId() : "NA";
        ctx.taskType = (base != null) ? base.getTaskType() : "NA";

        SimSettings ss = SimSettings.getInstance();
        double lengthMi = 1.0;
        if (base != null) {
            lengthMi = Math.max(1.0, base.getDurationMs() * ss.getAlibabaMips() / 1000.0);
            ctx.cpuMemoryMb = Math.max(base.getMemoryMb(), 1.0);
        } else {
            ctx.cpuMemoryMb = Math.max(ss.getRamForMobileVM(), 1.0);
        }
        ctx.lengthMI = lengthMi;
        ctx.gpuMemoryMb = (base != null) ? base.getGpuMemoryMb() : 0.0;
        ctx.gpuUtilizationPercent = (base != null) ? base.getGpuUtilization() : 0.0;
        ctx.readyTimeMs = (base != null) ? base.getReadyTimeMs() : CloudSim.clock() * 1000.0;
        ctx.currentTimeMs = CloudSim.clock() * 1000.0;
        return ctx;
    }

    @Override
    public void shutdownEntity() {
        // Log submitted DAGs that did not complete before shutdown.
        try {
            for (DagRecord dag : allDags) {
                try {
                    if (dag.getState() != DagRecord.DagState.CREATED
                            && dag.getState() != DagRecord.DagState.COMPLETE) {
                        dag.setCompleteTimeMs(CloudSim.clock() * 1000.0);
                        logDagCompletion(dag);
                    }
                } catch (Exception e) {
                    System.err.println("Error logging DAG " + dag.getDagId() + ": " + e.getMessage());
                }
            }

            // Print total DAG runtime summary
            System.out.println("\n========== DAG EXECUTION SUMMARY ==========");
            System.out.println("Total DAGs configured: " + allDags.size());
            System.out.println("Total DAGs arrived (DAG_SUBMIT processed): " + dagsArrivedCount);
            System.out.println("Total DAGs with >=1 task scheduled: " + dagsWithScheduledTasks.size());
            System.out.println("Total DAGs successfully completed: " + successfullyCompletedDagsCount);
            System.out.println("Total DAGs failed/incomplete: " + (dagsArrivedCount - successfullyCompletedDagsCount));
            System.out.println("Total DAG runtime (sum of makespans): " + totalDagRunTimeMs + " ms");
            if (successfullyCompletedDagsCount > 0) {
                System.out.println("Average DAG makespan (over completed DAGs): "
                        + (totalDagRunTimeMs / (double) successfullyCompletedDagsCount) + " ms");
            } else if (dagsWithScheduledTasks.size() > 0) {
                System.out.println("Average DAG makespan (over scheduled DAGs): "
                        + (totalDagRunTimeMs / (double) dagsWithScheduledTasks.size()) + " ms");
            }
            printAverageActualExecutionTime();
            printRewardSummary();
            System.out.println("==========================================");
        } catch (Exception e) {
            System.err.println("Error in DAG shutdown: " + e.getMessage());
        } finally {
            // Always close files
            try {
                if (taskLogWriter != null) {
                    taskLogWriter.flush();
                    taskLogWriter.close();
                }
            } catch (Exception e) {
            }
            try {
                if (dagLogWriter != null) {
                    dagLogWriter.flush();
                    dagLogWriter.close();
                }
            } catch (Exception e) {
            }
            try {
                if (rewardLogWriter != null) {
                    rewardLogWriter.flush();
                    rewardLogWriter.close();
                }
            } catch (Exception e) {
            }
            try {
                if (comparisonLogWriter != null) {
                    comparisonLogWriter.flush();
                    comparisonLogWriter.close();
                }
            } catch (Exception e) {
            }
        }
    }

    private void writeTaskLogHeader() {
        taskLogWriter.println(
                "dag_id,task_id,task_type,dag_submit_ms,task_ready_ms,scheduled_ms,start_ms,finish_ms,tier,datacenter_id,vm_id,duration_ms,length_mi,proj_edge_sec,proj_cloud_sec,input_bytes,output_bytes,gpu_mem_mb,gpu_util,queue_wait_ms,net_propagation_ms,net_tx_ms,net_total_ms,actual_execution_time_ms");
        taskLogWriter.flush();
    }

    private void writeDagLogHeader() {
        dagLogWriter.println(
                "dag_id,submit_ms,finish_ms,makespan_ms,total_tasks,edge_tasks,cloud_tasks,total_net_ms,total_wan_bytes");
        dagLogWriter.flush();
    }

    private void writeRewardLogHeader() {
        rewardLogWriter.println(
                // "sim_time_ms,dag_id,task_id,task_type,tier,datacenter_id,vm_id,ready_ms,scheduled_ms,start_ms,finish_ms,latency_ms,queue_wait_ms,network_ms,bw_cost,cpu_cost,actual_cost,cost_source,cost_so_far,budget,latency_term,cost_term,budget_penalty,reward,budget_violated");
                "sim_time_ms,dag_id,task_id,task_type,tier,datacenter_id,vm_id,ready_ms,scheduled_ms,start_ms,finish_ms,ready_wait_ms,latency_ms,queue_wait_ms,network_ms,edge_total_waiting_task_count,edge_avg_waiting_tasks_per_vm,edge_max_waiting_tasks_per_vm,cloud_total_waiting_task_count,cloud_avg_waiting_tasks_per_vm,cloud_max_waiting_tasks_per_vm,selected_vm_waiting_task_count,selected_vm_total_task_count,decision_source,predicted_best_edge_latency_ms,predicted_best_cloud_latency_ms,predicted_latency_inversion_gap_ms,predicted_latency_inversion,selected_tier_is_predicted_latency_optimal,predicted_selected_tier_latency_ms,predicted_selected_tier_regret_ms,predicted_best_edge_wait_ms,predicted_best_cloud_wait_ms,predicted_best_edge_processing_ms,predicted_best_cloud_processing_ms,predicted_best_edge_network_ms,predicted_best_cloud_network_ms,predicted_best_edge_reward,predicted_best_cloud_reward,estimated_latency_ms,estimated_cost,estimated_reward,estimate_latency_error_ms,estimate_cost_error,estimate_reward_error,estimated_upload_delay_ms,estimated_processing_time_ms,estimated_download_delay_ms,estimate_vm_active_cloudlets,task_ready_at_dc_ms,reserved_vm_id,predicted_vm_available_time_ms,reserved_vm_start_ms,reserved_vm_finish_ms,reserved_dc_wait_ms,reserved_estimated_response_done_ms,reserved_estimated_latency_ms,bw_cost,cpu_cost,actual_cost,cost_source,cost_so_far,budget,latency_term,cost_term,budget_penalty,reward,budget_violated");
        rewardLogWriter.flush();
    }

    private void updateRewardSummary(double latencyTerm, double costTerm, double reward) {
        rewardSampleCount++;
        minLatencyTerm = Math.min(minLatencyTerm, latencyTerm);
        maxLatencyTerm = Math.max(maxLatencyTerm, latencyTerm);
        sumLatencyTerm += latencyTerm;

        minCostTerm = Math.min(minCostTerm, costTerm);
        maxCostTerm = Math.max(maxCostTerm, costTerm);
        sumCostTerm += costTerm;

        minReward = Math.min(minReward, reward);
        maxReward = Math.max(maxReward, reward);
        sumReward += reward;
    }

    private void printRewardSummary() {
        System.out.println("\n========== RL REWARD SUMMARY ==========");
        System.out.println("Reward samples: " + rewardSampleCount);
        if (rewardSampleCount > 0) {
            System.out.println(String.format(
                    "Latency term min/avg/max (normalized): %.6f / %.6f / %.6f",
                    minLatencyTerm,
                    sumLatencyTerm / (double) rewardSampleCount,
                    maxLatencyTerm));
            System.out.println(String.format(
                    "Cost term min/avg/max (normalized): %.12f / %.12f / %.12f",
                    minCostTerm,
                    sumCostTerm / (double) rewardSampleCount,
                    maxCostTerm));
            System.out.println(String.format(
                    "Reward min/avg/max: %.6f / %.6f / %.6f",
                    minReward,
                    sumReward / (double) rewardSampleCount,
                    maxReward));
        }
        System.out.println("=======================================");
    }

    private void printAverageActualExecutionTime() {
        ExecutionTimeStats overall = new ExecutionTimeStats();

        for (DagRecord dag : allDags) {
            for (TaskRecord task : dag.getTasksById().values()) {
                if (task.getState() != TaskRecord.TaskState.DONE) {
                    continue;
                }

                double executionTimeMs = task.getActualExecutionTimeMs();
                int tier = task.getAssignedTier();
                overall.add(executionTimeMs, tier);
            }
        }

        System.out.println("Task average actual execution time: " + averageSeconds(overall.totalMs, overall.count)
                + " seconds. (on Edge: " + averageSeconds(overall.edgeTotalMs, overall.edgeCount)
                + ", on Cloud: " + averageSeconds(overall.cloudTotalMs, overall.cloudCount) + ")");
    }

    private String averageSeconds(double totalMs, long count) {
        if (count == 0) {
            return "None";
        }
        return String.format("%.6f", totalMs / count / 1000.0);
    }

    private JsonObject taskComparisonContext(Task cloudlet, TaskRecord task, DagRecord dag) {
        JsonObject entry = new JsonObject();
        entry.addProperty("dagId", dag.getDagId());
        entry.addProperty("taskId", task.getTaskId());
        entry.addProperty("taskType", task.getTaskType());
        entry.addProperty("policy", String.join(",", SimSettings.getInstance().getOrchestratorPolicies()));
        entry.addProperty("schedulingOrder", task.getSchedulingOrder());
        String source = decisionSources.get(taskKey(dag.getDagId(), task.getTaskId()));
        entry.addProperty("decisionSource", source != null ? source
                : (usesRemoteRlPolicy() ? "unknown" : entry.get("policy").getAsString()));
        entry.addProperty("tier", cloudlet.getAssociatedDatacenterId() == SimSettings.CLOUD_DATACENTER_ID
                ? "CLOUD" : "EDGE");
        entry.addProperty("datacenterId", cloudlet.getAssociatedDatacenterId());
        entry.addProperty("vmId", cloudlet.getAssociatedVmId());
        entry.addProperty("scheduledTimeMs", task.getScheduledTimeMs());
        return entry;
    }

    private void logTaskEstimate(Task cloudlet, TaskRecord task, DagRecord dag, EstimatedReward estimate,
            double[] costs, double vmMips) {
        if (comparisonLogWriter == null) {
            return;
        }
        JsonObject entry = taskComparisonContext(cloudlet, task, dag);
        entry.addProperty("lengthMI", cloudlet.getCloudletLength());
        entry.addProperty("vmMips", vmMips);
        JsonObject reservationInputs = new JsonObject();
        reservationInputs.addProperty("vmAvailableMs", estimate.vmAvailableMs);
        reservationInputs.addProperty("activeCloudlets", estimate.activeCloudlets);
        entry.add("reservationInputs", reservationInputs);
        QueueSnapshot queues = queueSnapshots.get(taskKey(dag.getDagId(), task.getTaskId()));
        ClusterState.VMInfo vm = queues != null ? queues.inputForVm(estimate.vmId) : null;
        if (vm != null) {
            // Preserve the selected VM's raw decision-time inputs, not a fresh completion-time snapshot.
            JsonObject input = new JsonObject();
            input.addProperty("datacenterIndex", vm.datacenterId);
            input.addProperty("vmId", vm.vmId);
            input.addProperty("mips", vm.mips);
            input.addProperty("queuedTaskCount", vm.queuedTaskCount);
            input.addProperty("waitingTaskCount", vm.waitingTaskCount);
            input.addProperty("totalTaskCount", vm.totalTaskCount);
            input.addProperty("estimatedAvailableTimeMs", vm.estimatedAvailableTimeMs);
            input.addProperty("estimatedWaitTimeMs", vm.estimatedWaitTimeMs);
            input.addProperty("estimatedUploadDelayMs", vm.estimatedUploadDelayMs);
            input.addProperty("estimatedProcessingTimeMs", vm.estimatedProcessingTimeMs);
            input.addProperty("estimatedDownloadDelayMs", vm.estimatedDownloadDelayMs);
            input.addProperty("costPerSec", vm.costPerSec);
            input.addProperty("costPerBw", vm.costPerBw);
            input.addProperty("costPerMem", vm.costPerMem);
            input.addProperty("costPerStorage", vm.costPerStorage);
            entry.add("policyInputVm", input);
        }

        JsonObject predicted = new JsonObject();
        predicted.addProperty("taskReadyAtDcMs", estimate.taskReadyAtDcMs);
        predicted.addProperty("vmStartMs", estimate.vmStartMs);
        predicted.addProperty("vmFinishMs", estimate.vmFinishMs);
        predicted.addProperty("dcWaitMs", estimate.dcWaitMs);
        predicted.addProperty("uploadDelayMs", estimate.uploadDelayMs);
        predicted.addProperty("processingTimeMs", estimate.processingTimeMs);
        predicted.addProperty("downloadDelayMs", estimate.downloadDelayMs);
        predicted.addProperty("responseDoneMs", estimate.responseDoneMs);
        predicted.addProperty("latencyMs", estimate.latencyMs);
        predicted.addProperty("bandwidthCost", costs[0]);
        predicted.addProperty("computeCost", costs[1]);
        predicted.addProperty("cost", estimate.cost);
        SimSettings ss = SimSettings.getInstance();
        predicted.addProperty("normalizedLatency", rewardLatencyComponent(estimate.latencyMs, ss));
        predicted.addProperty("normalizedCost", rewardCostComponent(estimate.cost, ss));
        predicted.addProperty("latencyTerm", estimate.latencyTerm);
        predicted.addProperty("costTerm", estimate.costTerm);
        predicted.addProperty("budgetPenalty", estimate.reward + (estimate.latencyTerm + estimate.costTerm));
        predicted.addProperty("reward", estimate.reward);
        entry.add("estimate", predicted);
        entry.add("normalization", rewardNormalizationForLog());
        estimate.comparisonLog = entry;
        comparisonLogWriter.println("[TASK_ESTIMATE] " + entry);
        comparisonLogWriter.flush();
    }

    private JsonObject rewardNormalizationForLog() {
        SimSettings ss = SimSettings.getInstance();
        JsonObject normalization = new JsonObject();
        normalization.addProperty("mode", runtimeRewardBounds != null ? runtimeRewardBounds.normalization : "minmax");
        normalization.addProperty("latencyMinMs", runtimeRewardBounds != null
                ? runtimeRewardBounds.latencyMinMs : ss.getRlLatencyMinMs());
        normalization.addProperty("latencyMaxMs", runtimeRewardBounds != null
                ? runtimeRewardBounds.latencyMaxMs : ss.getRlLatencyMaxMs());
        normalization.addProperty("costMin", runtimeRewardBounds != null
                ? runtimeRewardBounds.costMin : ss.getRlCostMin());
        normalization.addProperty("costMax", runtimeRewardBounds != null
                ? runtimeRewardBounds.costMax : ss.getRlCostMax());
        if (runtimeRewardBounds != null && "zscore".equals(runtimeRewardBounds.normalization)) {
            normalization.addProperty("latencyMeanMs", runtimeRewardBounds.latencyMeanMs);
            normalization.addProperty("latencyStdMs", runtimeRewardBounds.latencyStdMs);
            normalization.addProperty("costMean", runtimeRewardBounds.costMean);
            normalization.addProperty("costStd", runtimeRewardBounds.costStd);
        }
        normalization.addProperty("lHat", ss.getRlLHat());
        normalization.addProperty("cHat", ss.getRlCHat());
        normalization.addProperty("clipNormalizedReward", ss.getRlClipNormalizedReward());
        normalization.addProperty("alphaL", ss.getRlAlphaL());
        normalization.addProperty("alphaC", ss.getRlAlphaC());
        if (runtimeRewardBounds != null && usesRewardReference(runtimeRewardBounds.normalization)) {
            normalization.addProperty("latencyReferenceMs", runtimeRewardBounds.latencyMaxMs);
            normalization.addProperty("costReference", runtimeRewardBounds.costMax);
        }
        return normalization;
    }

    private void logTaskActual(Task cloudlet, TaskRecord task, DagRecord dag, EstimatedReward estimate,
            RemoteRLPolicy.DecisionTrace trace, double vmQueueArrivalTimeMs, double latencyMs, double cost,
            double bandwidthCost, double computeCost, String costSource,
            double latencyTerm, double costTerm, double budgetPenalty, double reward) {
        if (comparisonLogWriter == null) {
            return;
        }
        JsonObject entry = taskComparisonContext(cloudlet, task, dag);
        if (trace != null) {
            entry.addProperty("decisionSource", trace.decisionSource);
        }
        entry.addProperty("estimatedFeedbackCommitted", estimate != null && estimate.feedbackRecorded);
        entry.addProperty("vmQueueArrivalMeasured", cloudlet.getVmQueueArrivalTimeMs() >= 0.0);
        entry.addProperty("costSource", costSource);
        entry.add("normalization", rewardNormalizationForLog());

        JsonObject actual = new JsonObject();
        actual.addProperty("taskReadyAtDcMs", vmQueueArrivalTimeMs);
        actual.addProperty("vmStartMs", task.getStartTimeMs());
        actual.addProperty("vmFinishMs", cloudlet.getFinishTime() * 1000.0);
        actual.addProperty("dcWaitMs", task.getQueueDelayMs());
        actual.addProperty("uploadDelayMs", task.getUploadDelayMs());
        actual.addProperty("processingTimeMs", task.getActualExecutionTimeMs());
        actual.addProperty("downloadDelayMs", task.getDownloadDelayMs());
        actual.addProperty("responseDoneMs", task.getFinishTimeMs());
        actual.addProperty("latencyMs", latencyMs);
        actual.addProperty("bandwidthCost", bandwidthCost);
        actual.addProperty("computeCost", computeCost);
        actual.addProperty("cost", cost);
        SimSettings ss = SimSettings.getInstance();
        actual.addProperty("normalizedLatency", rewardLatencyComponent(latencyMs, ss));
        actual.addProperty("normalizedCost", rewardCostComponent(cost, ss));
        actual.addProperty("latencyTerm", latencyTerm);
        actual.addProperty("costTerm", costTerm);
        actual.addProperty("budgetPenalty", budgetPenalty);
        actual.addProperty("reward", reward);
        entry.add("actual", actual);
        if (estimate != null && estimate.comparisonLog != null) {
            JsonObject predicted = estimate.comparisonLog.getAsJsonObject("estimate");
            entry.add("estimate", predicted);
            JsonObject errors = new JsonObject();
            for (String field : new String[] { "taskReadyAtDcMs", "vmStartMs", "vmFinishMs", "dcWaitMs",
                    "uploadDelayMs", "processingTimeMs", "downloadDelayMs", "responseDoneMs", "latencyMs",
                    "bandwidthCost", "computeCost", "cost", "normalizedLatency", "normalizedCost",
                    "latencyTerm", "costTerm", "budgetPenalty", "reward" }) {
                errors.addProperty(field, actual.get(field).getAsDouble() - predicted.get(field).getAsDouble());
            }
            entry.add("actualMinusEstimate", errors);
        }
        comparisonLogWriter.println("[TASK_ACTUAL] " + entry);
        comparisonLogWriter.flush();
    }

    private double normalizeRewardComponent(double value, double minValue, double maxValue, double fallbackScale, boolean clip) {
        double normalized;
        if (maxValue > minValue) {
            normalized = (value - minValue) / Math.max(1e-9, maxValue - minValue);
        } else {
            normalized = value / Math.max(1e-9, fallbackScale);
        }

        if (clip) {
            normalized = Math.max(0.0, Math.min(1.0, normalized));
        }
        return normalized;
    }

    private double zScoreRewardComponent(double value, double mean, double std) {
        return (value - mean) / Math.max(1e-9, std);
    }

    private double softSaturationRewardComponent(double value, double reference) {
        double nonnegativeValue = Math.max(0.0, value);
        double positiveReference = Math.max(1e-9, reference);
        return 1.0 - positiveReference / (nonnegativeValue + positiveReference);
    }

    private double rewardLatencyComponent(double latencyMs, SimSettings ss) {
        if (runtimeRewardBounds != null) {
            if ("linear".equals(runtimeRewardBounds.normalization)) {
                return latencyMs / runtimeRewardBounds.latencyMaxMs;
            }
            if ("zscore".equals(runtimeRewardBounds.normalization)) {
                return zScoreRewardComponent(
                        latencyMs,
                        runtimeRewardBounds.latencyMeanMs,
                        runtimeRewardBounds.latencyStdMs);
            }

            if ("soft_saturation".equals(runtimeRewardBounds.normalization)) {
                return softSaturationRewardComponent(
                        latencyMs,
                        runtimeRewardBounds.latencyMaxMs);
            }

            return normalizeRewardComponent(
                    latencyMs,
                    runtimeRewardBounds.latencyMinMs,
                    runtimeRewardBounds.latencyMaxMs,
                    ss.getRlLHat(),
                    ss.getRlClipNormalizedReward());
        }

        return normalizeRewardComponent(
                latencyMs,
                ss.getRlLatencyMinMs(),
                ss.getRlLatencyMaxMs(),
                ss.getRlLHat(),
                ss.getRlClipNormalizedReward());
    }

    private double rewardCostComponent(double cost, SimSettings ss) {
        if (runtimeRewardBounds != null) {
            if ("linear".equals(runtimeRewardBounds.normalization)) {
                return cost / runtimeRewardBounds.costMax;
            }
            if ("zscore".equals(runtimeRewardBounds.normalization)) {
                return zScoreRewardComponent(
                        cost,
                        runtimeRewardBounds.costMean,
                        runtimeRewardBounds.costStd);
            }

            if ("soft_saturation".equals(runtimeRewardBounds.normalization)) {
                return softSaturationRewardComponent(
                        cost,
                        runtimeRewardBounds.costMax);
            }

            return normalizeRewardComponent(
                    cost,
                    runtimeRewardBounds.costMin,
                    runtimeRewardBounds.costMax,
                    ss.getRlCHat(),
                    ss.getRlClipNormalizedReward());
        }

        return normalizeRewardComponent(
                cost,
                ss.getRlCostMin(),
                ss.getRlCostMax(),
                ss.getRlCHat(),
                ss.getRlClipNormalizedReward());
    }

    public double evaluateEstimatedReward(double latencyMs, double cost, double costSoFar) {
        SimSettings ss = SimSettings.getInstance();
        double reward = -1.0 * (
                ss.getRlAlphaL() * rewardLatencyComponent(latencyMs, ss)
                + ss.getRlAlphaC() * rewardCostComponent(cost, ss));
        if (costSoFar + cost > ss.getRlBudgetCost()) {
            reward += ss.getRlBudgetPenalty();
        }
        return reward;
    }

    private double getAverageEdgeVmMips() {
        double totalMips = 0.0;
        int vmCount = 0;

        for (Datacenter dc : SimManager.getInstance().getEdgeServerManager().getDatacenterList()) {
            for (Host host : dc.getHostList()) {
                for (Vm vm : host.getVmList()) {
                    totalMips += vm.getMips();
                    vmCount++;
                }
            }
        }

        return vmCount > 0 ? totalMips / vmCount : Double.NaN;
    }

    private void logTaskCompletion(TaskRecord task, DagRecord dag) {
        // Compute same derived fields as scheduling time for logging
        SimSettings ss = SimSettings.getInstance();
        long lengthMi = (long) (task.getDurationMs() * ss.getAlibabaMips() / 1000.0);
        if (lengthMi <= 0) {
            lengthMi = 1;
        }
        double projCloud = lengthMi / (double) ss.getMipsForCloudVM();
        double edgeVmMips = getAverageEdgeVmMips();
        double projEdge = lengthMi / edgeVmMips;

        long inputBytes;
        if (task.getGpuMemoryMb() > 0) {
            inputBytes = (long) (task.getGpuMemoryMb() * 1024.0 * 1024.0 * 0.5);
        } else {
            inputBytes = (long) (task.getMemoryMb() * 1024.0 * 1024.0 * 0.2);
        }
        if (inputBytes <= 0) {
            inputBytes = 1024;
        }
        long outputBytes = Math.max(1024L, (long) (inputBytes * 0.1));

        taskLogWriter.println(String.join(",",
                dag.getDagId(),
                task.getTaskId(),
                task.getTaskType(),
                String.valueOf(dag.getSubmitAtSimMs()),
                String.format("%.2f", task.getReadyTimeMs()),
                String.format("%.2f", task.getScheduledTimeMs()),
                String.format("%.2f", task.getStartTimeMs()),
                String.format("%.2f", task.getFinishTimeMs()),
                String.valueOf(task.getAssignedTier()),
                String.valueOf(task.getAssignedDatacenterId()),
                String.valueOf(task.getAssignedVmId()),
                String.format("%.2f", task.getDurationMs()),
                String.valueOf(lengthMi),
                String.format("%.3f", projEdge),
                String.format("%.3f", projCloud),
                String.valueOf(inputBytes),
                String.valueOf(outputBytes),
                String.format("%.2f", task.getGpuMemoryMb()),
                String.format("%.2f", task.getGpuUtilization()),
                String.format("%.2f", task.getQueueDelayMs()),
                "-1", // net_propagation_ms
                "-1", // net_tx_ms
                String.format("%.2f", task.getNetworkDelayMs()),
                String.format("%.2f", task.getActualExecutionTimeMs())));
        taskLogWriter.flush();
    }

    private void logDagCompletion(DagRecord dag) {
        // Compute metrics from DAG tasks
        int numTasks = dag.getTotalTasks();
        long submitMs = dag.getSubmitAtSimMs();
        long completeMs = (long) (dag.getCompleteTimeMs());
        long makespan = completeMs - submitMs;

        int edgeTasks = 0;
        int cloudTasks = 0;
        double totalNetMs = 0;
        for (TaskRecord task : dag.getTasksById().values()) {
            if (task.getAssignedTier() == SimSettings.VM_TYPES.EDGE_VM.ordinal()) {
                edgeTasks++;
            } else if (task.getAssignedTier() == SimSettings.VM_TYPES.CLOUD_VM.ordinal()) {
                cloudTasks++;
            }

            totalNetMs += task.getNetworkDelayMs();
        }

        // Write CSV row with collected data
        dagLogWriter.println(String.join(",",
                dag.getDagId(),
                String.valueOf(submitMs),
                String.valueOf(completeMs),
                String.valueOf(Math.max(0L, makespan)),
                String.valueOf(numTasks),
                String.valueOf(edgeTasks),
                String.valueOf(cloudTasks),
                String.format("%.2f", totalNetMs),
                "-1" // total_wan_bytes (still not computed)
        ));
        dagLogWriter.flush(); // Flush after each DAG
    }

    private double[] estimateCloudletCost(Task cloudlet) {
        return estimateCloudletCost(cloudlet, cloudlet.getActualCPUTime());
    }

    private double[] estimateCloudletCost(Task cloudlet, double cpuTimeSec) {
        int datacenterId = cloudlet.getAssociatedDatacenterId();
        if (datacenterId == SimSettings.CLOUD_DATACENTER_ID) {
            datacenterId = SimManager.getInstance().getCloudServerManager().getDatacenter().getId();
        } else if (datacenterId == SimSettings.GENERIC_EDGE_DEVICE_ID) {
            datacenterId = SimManager.getInstance().getEdgeServerManager().getDatacenterList().get(0).getId();
        }

        Double[] costs = SimSettings.datacenterCosts.get(datacenterId);
        double costPerBw = (costs != null) ? costs[0] : 0.00000000009;
        double costPerSec = (costs != null) ? costs[1] : 0.0002083333;
        double costPerMem = (costs != null) ? costs[2] : 0.0;
        double costPerStorage = (costs != null) ? costs[3] : 0.0;

        double totalBytes = cloudlet.getCloudletFileSize() + cloudlet.getCloudletOutputSize();
        double bwCost = Math.max(0.0, totalBytes * costPerBw);
        double cpuCost = Math.max(0.0, cpuTimeSec * costPerSec);

        double vmRam = (cloudlet.getAssociatedDatacenterId() == SimSettings.CLOUD_DATACENTER_ID)
                ? SimSettings.getInstance().getRamForCloudVM()
                : SimSettings.getInstance().getRamForMobileVM();
        cpuCost += Math.max(0.0, vmRam * costPerMem);
        cpuCost += Math.max(0.0, cloudlet.getCloudletOutputSize() * costPerStorage / 1024.0);

        return new double[] { bwCost, cpuCost };
    }

    // private void logRewardBreakdown(TaskRecord task, DagRecord dag, double actualLatency, double actualCost,
    //         double bwCost, double cpuCost, String costSource, double costSoFar, double latencyTerm, double costTerm,
    //         double budgetPenaltyApplied, double reward, boolean budgetViolated) {
    private void logRewardBreakdown(TaskRecord task, DagRecord dag, double actualLatency, double readyWaitMs,
            double actualCost, double bwCost, double cpuCost, String costSource, RemoteRLPolicy.DecisionTrace trace,
            EstimatedReward estimate,
            double costSoFar,
            double latencyTerm, double costTerm, double budgetPenaltyApplied, double reward, boolean budgetViolated) {
        if (rewardLogWriter == null || task == null || dag == null) {
            return;
        }

        QueueSnapshot queues = queueSnapshots.remove(taskKey(dag.getDagId(), task.getTaskId()));
        String localSource = decisionSources.remove(taskKey(dag.getDagId(), task.getTaskId()));
        SimSettings ss = SimSettings.getInstance();
        double estimatedLatency = estimate != null ? estimate.latencyMs : -1.0;
        double estimatedCost = estimate != null ? estimate.cost : -1.0;
        double estimatedReward = estimate != null ? estimate.reward : 0.0;
        double latencyError = estimate != null ? actualLatency - estimate.latencyMs : 0.0;
        double costError = estimate != null ? actualCost - estimate.cost : 0.0;
        double rewardError = estimate != null ? reward - estimate.reward : 0.0;
        rewardLogWriter.println(String.join(",",
                String.format("%.2f", CloudSim.clock() * 1000.0),
                dag.getDagId(),
                task.getTaskId(),
                task.getTaskType(),
                String.valueOf(task.getAssignedTier()),
                String.valueOf(task.getAssignedDatacenterId()),
                String.valueOf(task.getAssignedVmId()),
                String.format("%.2f", task.getReadyTimeMs()),
                String.format("%.2f", task.getScheduledTimeMs()),
                String.format("%.2f", task.getStartTimeMs()),
                String.format("%.2f", task.getFinishTimeMs()),
                String.format("%.2f", readyWaitMs),
                String.format("%.2f", actualLatency),
                String.format("%.2f", task.getQueueDelayMs()),
                String.format("%.2f", task.getNetworkDelayMs()),
                String.valueOf(queues != null ? queues.edge.totalWaiting : -1),
                String.format("%.6f", queues != null ? queues.edge.averageWaitingPerVm() : -1.0),
                String.valueOf(queues != null ? queues.edge.maxWaiting : -1),
                String.valueOf(queues != null ? queues.cloud.totalWaiting : -1),
                String.format("%.6f", queues != null ? queues.cloud.averageWaitingPerVm() : -1.0),
                String.valueOf(queues != null ? queues.cloud.maxWaiting : -1),
                String.valueOf(queues != null ? queues.waitingTasks(task.getAssignedVmId()) : -1),
                String.valueOf(queues != null ? queues.totalTasks(task.getAssignedVmId()) : -1),
                trace != null ? trace.decisionSource : (localSource != null ? localSource : "unknown"),
                String.format("%.2f", trace != null ? trace.predictedBestEdgeLatencyMs : Double.NaN),
                String.format("%.2f", trace != null ? trace.predictedBestCloudLatencyMs : Double.NaN),
                String.format("%.2f", trace != null ? trace.predictedLatencyInversionGapMs : Double.NaN),
                String.valueOf(trace != null && trace.predictedLatencyInversion),
                String.valueOf(trace != null && trace.selectedTierIsPredictedLatencyOptimal),
                String.format("%.2f", trace != null ? trace.predictedSelectedTierLatencyMs : Double.NaN),
                String.format("%.2f", trace != null ? trace.predictedSelectedTierRegretMs : Double.NaN),
                String.format("%.2f", trace != null ? trace.predictedBestEdgeWaitMs : Double.NaN),
                String.format("%.2f", trace != null ? trace.predictedBestCloudWaitMs : Double.NaN),
                String.format("%.2f", trace != null ? trace.predictedBestEdgeProcessingMs : Double.NaN),
                String.format("%.2f", trace != null ? trace.predictedBestCloudProcessingMs : Double.NaN),
                String.format("%.2f", trace != null ? trace.predictedBestEdgeNetworkMs : Double.NaN),
                String.format("%.2f", trace != null ? trace.predictedBestCloudNetworkMs : Double.NaN),
                String.format("%.12f", trace != null ? trace.predictedBestEdgeReward : Double.NaN),
                String.format("%.12f", trace != null ? trace.predictedBestCloudReward : Double.NaN),
                String.format("%.2f", estimatedLatency),
                String.format("%.12f", estimatedCost),
                String.format("%.12f", estimatedReward),
                String.format("%.2f", latencyError),
                String.format("%.12f", costError),
                String.format("%.12f", rewardError),
                String.format("%.2f", estimate != null ? estimate.uploadDelayMs : -1.0),
                String.format("%.2f", estimate != null ? estimate.processingTimeMs : -1.0),
                String.format("%.2f", estimate != null ? estimate.downloadDelayMs : -1.0),
                String.valueOf(estimate != null ? estimate.activeCloudlets : -1),
                String.format("%.2f", estimate != null ? estimate.taskReadyAtDcMs : -1.0),
                String.valueOf(estimate != null ? estimate.vmId : -1),
                String.format("%.2f", estimate != null ? estimate.vmAvailableMs : -1.0),
                String.format("%.2f", estimate != null ? estimate.vmStartMs : -1.0),
                String.format("%.2f", estimate != null ? estimate.vmFinishMs : -1.0),
                String.format("%.2f", estimate != null ? estimate.dcWaitMs : -1.0),
                String.format("%.2f", estimate != null ? estimate.responseDoneMs : -1.0),
                String.format("%.2f", estimate != null ? estimate.endToEndLatencyMs : -1.0),
                String.format("%.12f", bwCost),
                String.format("%.12f", cpuCost),
                String.format("%.12f", actualCost),
                costSource,
                String.format("%.12f", costSoFar),
                String.format("%.12f", ss.getRlBudgetCost()),
                String.format("%.12f", latencyTerm),
                String.format("%.12f", costTerm),
                String.format("%.12f", budgetPenaltyApplied),
                String.format("%.12f", reward),
                String.valueOf(budgetViolated)));
        rewardLogWriter.flush();
    }

}
