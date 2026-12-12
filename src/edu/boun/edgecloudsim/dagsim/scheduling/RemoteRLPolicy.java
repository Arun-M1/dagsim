package edu.boun.edgecloudsim.dagsim.scheduling;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import edu.boun.edgecloudsim.core.SimSettings;
import edu.boun.edgecloudsim.dagsim.DagRuntimeManager;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Remote RL Policy that delegates scheduling decisions to an external RL agent
 * via HTTP/JSON.
 */
public class RemoteRLPolicy implements SchedulingPolicy {
    private static final int ROUTE_DEBUG_TASK_LIMIT = 5;

    private final String serviceUrl;
    private final String actUrl;
    private final Gson gson;
    private final int timeoutMs;
    private int routeDebugTaskCount = 0;

    private static final Gson STATIC_GSON = new Gson();
    private static final Map<String, DecisionTrace> TRACE_BY_TASK = new ConcurrentHashMap<>();

    public static class DecisionTrace {
        public JsonObject state;
        public JsonObject action;
        public String decisionSource = "unknown";
        public double predictedBestEdgeLatencyMs = Double.NaN;
        public double predictedBestCloudLatencyMs = Double.NaN;
        public double predictedLatencyInversionGapMs = Double.NaN;
        public boolean predictedLatencyInversion;
        public boolean selectedTierIsPredictedLatencyOptimal;
        public double predictedSelectedTierLatencyMs = Double.NaN;
        public double predictedSelectedTierRegretMs = Double.NaN;
        public double predictedBestEdgeWaitMs = Double.NaN;
        public double predictedBestCloudWaitMs = Double.NaN;
        public double predictedBestEdgeProcessingMs = Double.NaN;
        public double predictedBestCloudProcessingMs = Double.NaN;
        public double predictedBestEdgeNetworkMs = Double.NaN;
        public double predictedBestCloudNetworkMs = Double.NaN;
        public double predictedBestEdgeReward = Double.NaN;
        public double predictedBestCloudReward = Double.NaN;
    }

    public RemoteRLPolicy(String serviceUrl) {
        this.serviceUrl = serviceUrl;
        this.actUrl = resolveEndpoint(serviceUrl, "/act");
        this.gson = new Gson();
        this.timeoutMs = SimSettings.getInstance().getRlHttpTimeoutMs();
    }

    @Override
    public PlacementDecision decide(TaskContext task, ClusterState state) {
        try {
            DagRuntimeManager drm = DagRuntimeManager.getInstance();
            double budget = SimSettings.getInstance().getRlBudgetCost();
            double costSoFar = (drm != null && task.dagId != null) ? drm.getDagCostSoFar(task.dagId) : 0.0;
            int activeDagCount = (drm != null) ? drm.getActiveDagsCount() : 0;

            JsonObject stateJson = buildStateJson(task, state, costSoFar, budget, activeDagCount);
            JsonObject payload = new JsonObject();
            payload.add("state", stateJson);
            payload.addProperty("trainingMode", SimSettings.getInstance().getRlTrainingMode());
            payload.add("actionMask", buildActionMask(state));

            // A PPO update can delay an action; waiting must not change the placement policy.
            String responseJson = postRequest(actUrl, gson.toJson(payload), timeoutMs, 0);
            JsonObject decisionObj = gson.fromJson(responseJson, JsonObject.class);
            String tierName = decisionObj.get("tier").getAsString().toUpperCase();
            if (!"EDGE".equals(tierName) && !"CLOUD".equals(tierName)) {
                throw new IllegalArgumentException("Agent returned an invalid tier: " + tierName);
            }
            int tier = "CLOUD".equals(tierName) ? PlacementDecision.TIER_CLOUD : PlacementDecision.TIER_EDGE;
            int datacenterId = decisionObj.get("datacenterId").getAsInt();
            if (state.vms == null || state.vms[tier] == null || datacenterId < 0
                    || datacenterId >= state.vms[tier].length
                    || firstVm(state.vms[tier][datacenterId]) == null) {
                throw new IllegalArgumentException("Agent selected an unavailable data center: "
                        + tierName + " " + datacenterId);
            }

            int vmId;
            if (decisionObj.has("vmId") && !decisionObj.get("vmId").isJsonNull()) {
                vmId = decisionObj.get("vmId").getAsInt();
            } else {
                vmId = selectDefaultVmId(state, tier, datacenterId);
            }

            applyRewardBounds(decisionObj);
            logRouteDecision(task, state, tier, datacenterId, vmId);

            if (task.dagId != null && task.taskId != null) {
                JsonObject actionObj = new JsonObject();
                actionObj.addProperty("tier", tierName);
                actionObj.addProperty("datacenterId", datacenterId);
                actionObj.addProperty("vmId", vmId);
                if (decisionObj.has("actionIndex")) {
                    actionObj.add("actionIndex", decisionObj.get("actionIndex"));
                }
                String decisionSource = decisionObj.has("decisionSource")
                        ? decisionObj.get("decisionSource").getAsString()
                        : "unknown";
                actionObj.addProperty("decisionSource", decisionSource);
                DecisionTrace trace = new DecisionTrace();
                trace.state = stateJson;
                trace.action = actionObj;
                trace.decisionSource = decisionSource;
                if (drm != null) {
                    drm.recordDecisionSource(task.dagId, task.taskId, decisionSource);
                }
                populateLatencyInversionMetrics(trace, state, tier);
                populateRewardComparisonMetrics(trace, task, state, costSoFar);
                TRACE_BY_TASK.put(key(task.dagId, task.taskId), trace);
            }

            return new PlacementDecision(tier, datacenterId, vmId);

        } catch (Exception e) {
            // Continuing would mix a heuristic placement with the PPO action/reward stream.
            throw new IllegalStateException("RemoteRLPolicy failed for DAG " + task.dagId
                    + ", task " + task.taskId
                    + ". Stopping simulation after an agent/service error; heuristic fallback is disabled: "
                    + e.getMessage(), e);
        }
    }

    private void logRouteDecision(
            TaskContext task,
            ClusterState state,
            int selectedTier,
            int selectedDc,
            int selectedVm) {
        if (routeDebugTaskCount >= ROUTE_DEBUG_TASK_LIMIT || state.vms == null) {
            return;
        }

        ClusterState.VMInfo[][] edgeDcs = state.vms[PlacementDecision.TIER_EDGE];
        if (edgeDcs != null) {
            for (ClusterState.VMInfo[] dcVms : edgeDcs) {
                ClusterState.VMInfo vm = firstVm(dcVms);
                if (vm == null) {
                    continue;
                }
                System.out.printf(
                        "[RL_ROUTE] task=%s sourceLocation=%d edgeDc=%d targetLocation=%d interDcHops=%d propagationHops=%d uploadMs=%.3f downloadMs=%.3f%n",
                        task.taskId,
                        vm.sourceLocationId,
                        vm.datacenterId,
                        vm.targetLocationId,
                        vm.interDcHops,
                        vm.interDcHops < 0 ? -1 : vm.interDcHops + 1,
                        vm.estimatedUploadDelayMs,
                        vm.estimatedDownloadDelayMs);
            }
        }

        String tierName = selectedTier == PlacementDecision.TIER_CLOUD ? "CLOUD" : "EDGE";
        System.out.printf(
                "[RL_ROUTE] selected task=%s tier=%s dc=%d vm=%d%n",
                task.taskId,
                tierName,
                selectedDc,
                selectedVm);
        routeDebugTaskCount++;
    }

    private ClusterState.VMInfo firstVm(ClusterState.VMInfo[] vms) {
        if (vms == null) {
            return null;
        }
        for (ClusterState.VMInfo vm : vms) {
            if (vm != null) {
                return vm;
            }
        }
        return null;
    }

    private void applyRewardBounds(JsonObject decisionObj) {
        if (!decisionObj.has("rewardBounds") || decisionObj.get("rewardBounds").isJsonNull()) {
            return;
        }

        JsonObject bounds = decisionObj.getAsJsonObject("rewardBounds");
        if (!bounds.has("latencyMinMs") || !bounds.has("latencyMaxMs")
                || !bounds.has("costMin") || !bounds.has("costMax")) {
            return;
        }

        DagRuntimeManager drm = DagRuntimeManager.getInstance();
        if (drm == null) {
            return;
        }

        String normalization = bounds.has("normalization")
                ? bounds.get("normalization").getAsString()
                : "minmax";
        double latencyMeanMs = bounds.has("latencyMeanMs") ? bounds.get("latencyMeanMs").getAsDouble() : 0.0;
        double latencyStdMs = bounds.has("latencyStdMs") ? bounds.get("latencyStdMs").getAsDouble() : 1.0;
        double costMean = bounds.has("costMean") ? bounds.get("costMean").getAsDouble() : 0.0;
        double costStd = bounds.has("costStd") ? bounds.get("costStd").getAsDouble() : 1.0;

        drm.setRuntimeRewardNormalization(
                normalization,
                bounds.get("latencyMinMs").getAsDouble(),
                bounds.get("latencyMaxMs").getAsDouble(),
                latencyMeanMs,
                latencyStdMs,
                bounds.get("costMin").getAsDouble(),
                bounds.get("costMax").getAsDouble(),
                costMean,
                costStd);
    }

    @Override
    public String getPolicyName() {
        return "RemoteRLPolicy";
    }

    public static DecisionTrace consumeTrace(String dagId, String taskId) {
        if (dagId == null || taskId == null) {
            return null;
        }
        return TRACE_BY_TASK.remove(key(dagId, taskId));
    }

    public static void postObservation(
            String serviceUrl,
            int timeoutMs,
            DecisionTrace trace,
            JsonObject nextState,
            double reward,
            boolean done,
            double actualLatency,
            double actualCost,
            double costSoFar,
            double budget,
            boolean budgetViolated) {
        if (trace == null || trace.state == null || trace.action == null) {
            return;
        }
        try {
            JsonObject payload = new JsonObject();
            payload.add("state", trace.state);
            payload.add("action", trace.action);
            payload.addProperty("reward", reward);
            payload.add("next_state", nextState);
            payload.addProperty("done", done);

            JsonObject info = new JsonObject();
            info.addProperty("actualLatency", actualLatency);
            info.addProperty("actualCost", actualCost);
            info.addProperty("costSoFar", costSoFar);
            info.addProperty("budget", budget);
            info.addProperty("budgetViolated", budgetViolated);
            payload.add("info", info);

            String observeUrl = resolveEndpoint(serviceUrl, "/observe");
            postRequest(observeUrl, STATIC_GSON.toJson(payload), timeoutMs);
        } catch (Exception e) {
            throw new IllegalStateException("RemoteRLPolicy observe failed. Stopping simulation"
                    + " to avoid an unacknowledged RL transition: " + e.getMessage(), e);
        }
    }

    public static JsonObject buildStateJson(
            TaskContext task,
            ClusterState state,
            double costSoFar,
            double budget,
            int activeDagCount) {
        JsonObject root = new JsonObject();

        JsonObject taskObj = new JsonObject();
        taskObj.addProperty("dagId", task.dagId != null ? task.dagId : "NA");
        taskObj.addProperty("taskId", task.taskId != null ? task.taskId : "NA");
        taskObj.addProperty("taskType", task.taskType != null ? task.taskType : "NA");
        taskObj.addProperty("mi", task.lengthMI);
        taskObj.addProperty("dataSizeBytes", Math.max(0L, task.inputBytes));
        root.add("task", taskObj);

        JsonObject clusterObj = new JsonObject();
        JsonArray edgeVms = new JsonArray();
        JsonArray cloudVms = new JsonArray();
        int totalQueue = 0;

        double edgeMips = 0.0;
        double edgeUtil = 0.0;
        int edgeCount = 0;
        double cloudMips = 0.0;
        double cloudUtil = 0.0;
        int cloudCount = 0;

        if (state.vms != null) {
            for (int tier = 0; tier < state.vms.length; tier++) {
                if (state.vms[tier] == null) {
                    continue;
                }
                for (ClusterState.VMInfo[] dcVms : state.vms[tier]) {
                    if (dcVms == null) {
                        continue;
                    }
                    for (ClusterState.VMInfo vm : dcVms) {
                        if (vm == null) {
                            continue;
                        }
                        JsonObject vmObj = new JsonObject();
                        vmObj.addProperty("dcId", vm.datacenterId);
                        vmObj.addProperty("vmId", vm.vmId);
                        vmObj.addProperty("availableMips", vm.mips);
                        double util = vm.queuedTaskCount > 0 ? 1.0 : 0.0;
                        vmObj.addProperty("utilization", util);
                        vmObj.addProperty("queueLen", vm.waitingTaskCount);
                        vmObj.addProperty("runningTaskCount", vm.queuedTaskCount);
                        vmObj.addProperty("waitingTaskCount", vm.waitingTaskCount);
                        vmObj.addProperty("estimatedAvailableTimeMs", vm.estimatedAvailableTimeMs);
                        vmObj.addProperty("estimatedWaitTimeMs", vm.estimatedWaitTimeMs);
                        vmObj.addProperty("estimatedUploadDelayMs", vm.estimatedUploadDelayMs);
                        vmObj.addProperty("estimatedDownloadDelayMs", vm.estimatedDownloadDelayMs);
                        vmObj.addProperty("estimatedProcessingTimeMs", vm.estimatedProcessingTimeMs);
                        vmObj.addProperty("costPerBw", vm.costPerBw);
                        vmObj.addProperty("costPerSec", vm.costPerSec);
                        totalQueue += vm.waitingTaskCount;

                        if (tier == PlacementDecision.TIER_EDGE) {
                            edgeVms.add(vmObj);
                            edgeMips += vm.mips;
                            edgeUtil += util;
                            edgeCount++;
                        } else {
                            cloudVms.add(vmObj);
                            cloudMips += vm.mips;
                            cloudUtil += util;
                            cloudCount++;
                        }
                    }
                }
            }
        }

        sortVmArray(edgeVms);
        sortVmArray(cloudVms);
        clusterObj.add("edgeVms", edgeVms);
        clusterObj.add("cloudVms", cloudVms);

        JsonObject edgeAgg = new JsonObject();
        edgeAgg.addProperty("availableMips", edgeMips);
        edgeAgg.addProperty("utilization", edgeCount > 0 ? edgeUtil / edgeCount : 0.0);
        edgeAgg.addProperty("queueLen", sumQueue(edgeVms));
        clusterObj.add("edge", edgeAgg);

        JsonObject cloudAgg = new JsonObject();
        cloudAgg.addProperty("availableMips", cloudMips);
        cloudAgg.addProperty("utilization", cloudCount > 0 ? cloudUtil / cloudCount : 0.0);
        cloudAgg.addProperty("queueLen", sumQueue(cloudVms));
        clusterObj.add("cloud", cloudAgg);
        root.add("cluster", clusterObj);
        root.add("candidateDcs", buildCandidateEstimates(task, state));

        JsonObject budgetObj = new JsonObject();
        double remaining = budget - costSoFar;
        budgetObj.addProperty("costSoFar", costSoFar);
        budgetObj.addProperty("remainingBudget", remaining);
        budgetObj.addProperty("budgetFractionUsed", budget > 0 ? costSoFar / budget : 0.0);
        budgetObj.addProperty("latencyReferenceMs", SimSettings.getInstance().getRlLatencyReferenceMs());
        budgetObj.addProperty("costReference", SimSettings.getInstance().getRlCostReference());
        root.add("budget", budgetObj);

        JsonObject queueObj = new JsonObject();
        queueObj.addProperty("activeDagCount", activeDagCount);
        queueObj.addProperty("totalQueueLen", totalQueue);
        root.add("queue", queueObj);

        JsonObject timeObj = new JsonObject();
        timeObj.addProperty("simTime", state.currentTimeMs);
        root.add("time", timeObj);

        return root;
    }

    private static JsonArray buildCandidateEstimates(TaskContext task, ClusterState state) {
        JsonArray candidates = new JsonArray();
        if (state.vms == null) {
            return candidates;
        }
        for (int tier = 0; tier < state.vms.length; tier++) {
            if (state.vms[tier] == null) {
                continue;
            }
            for (int dc = 0; dc < state.vms[tier].length; dc++) {
                ClusterState.VMInfo[] dcVms = state.vms[tier][dc];
                if (dcVms == null || dcVms.length == 0) {
                    continue;
                }
                ClusterState.VMInfo selectedVm = null;
                int vmCount = 0;
                int availableVmCount = 0;
                double totalReservedWorkloadMs = 0.0;
                for (ClusterState.VMInfo vm : dcVms) {
                    if (vm == null) {
                        continue;
                    }
                    vmCount++;
                    double reservedWaitMs = Math.max(0.0, vm.estimatedAvailableTimeMs - state.currentTimeMs);
                    if (reservedWaitMs == 0.0) {
                        availableVmCount++;
                    }
                    totalReservedWorkloadMs += reservedWaitMs;
                    if (selectedVm == null
                            || vm.estimatedAvailableTimeMs < selectedVm.estimatedAvailableTimeMs
                            || (vm.estimatedAvailableTimeMs == selectedVm.estimatedAvailableTimeMs
                                    && vm.vmId < selectedVm.vmId)) {
                        selectedVm = vm;
                    }
                }
                if (selectedVm != null) {
                    double uploadMs = Math.max(0.0, selectedVm.estimatedUploadDelayMs);
                    double downloadMs = Math.max(0.0, selectedVm.estimatedDownloadDelayMs);
                    double processingMs = Math.max(0.0, selectedVm.estimatedProcessingTimeMs);
                    double readyAtDcMs = state.currentTimeMs + uploadMs;
                    double startMs = Math.max(readyAtDcMs, selectedVm.estimatedAvailableTimeMs);
                    double responseDoneMs = startMs + processingMs + downloadMs;

                    JsonObject candidate = new JsonObject();
                    candidate.addProperty("tier", tier);
                    candidate.addProperty("dcId", dc);
                    candidate.addProperty("vmId", selectedVm.vmId);
                    candidate.addProperty("availableVmFraction", (double) availableVmCount / vmCount);
                    candidate.addProperty("avgReservedWaitMs", totalReservedWorkloadMs / vmCount);
                    candidate.addProperty("totalReservedWorkloadMs", totalReservedWorkloadMs);
                    candidate.addProperty("estimatedProcessingTimeMs", processingMs);
                    candidate.addProperty("estimatedNetworkTimeMs", uploadMs + downloadMs);
                    candidate.addProperty("estimatedLatencyMs", Math.max(0.0, responseDoneMs - state.currentTimeMs));
                    candidate.addProperty("estimatedCost", estimateCandidateCost(task, selectedVm, processingMs));
                    candidates.add(candidate);
                }
            }
        }
        return candidates;
    }

    private static JsonArray buildActionMask(ClusterState state) {
        JsonArray arr = new JsonArray();

        int edgeDcCount = 0;
        int cloudDcCount = 0;

        if (state.vms != null) {
            if (state.vms.length > PlacementDecision.TIER_EDGE && state.vms[PlacementDecision.TIER_EDGE] != null) {
                edgeDcCount = state.vms[PlacementDecision.TIER_EDGE].length;
            }
            if (state.vms.length > PlacementDecision.TIER_CLOUD && state.vms[PlacementDecision.TIER_CLOUD] != null) {
                cloudDcCount = state.vms[PlacementDecision.TIER_CLOUD].length;
            }
        }

        // Edge actions first: one action per edge datacenter
        for (int dc = 0; dc < edgeDcCount; dc++) {
            ClusterState.VMInfo[] dcVms = state.vms[PlacementDecision.TIER_EDGE][dc];
            boolean feasible = dcVms != null && dcVms.length > 0;
            arr.add(feasible ? 1 : 0);
        }

        // Cloud actions next: one action per cloud datacenter
        for (int dc = 0; dc < cloudDcCount; dc++) {
            ClusterState.VMInfo[] dcVms = state.vms[PlacementDecision.TIER_CLOUD][dc];
            boolean feasible = dcVms != null && dcVms.length > 0;
            arr.add(feasible ? 1 : 0);
        }

        // Safety fallback if cluster info is missing
        if (arr.size() == 0) {
            arr.add(1); // edge dc 0
            arr.add(1); // cloud dc 0
        }

        return arr;
    }

    private static int sumQueue(JsonArray vmArray) {
        int total = 0;
        for (JsonElement e : vmArray) {
            JsonObject vm = e.getAsJsonObject();
            total += vm.get("queueLen").getAsInt();
        }
        return total;
    }

    private static void sortVmArray(JsonArray arr) {
        List<JsonObject> list = new ArrayList<>();
        for (JsonElement e : arr) {
            list.add(e.getAsJsonObject());
        }
        list.sort(Comparator
                .comparingInt((JsonObject o) -> o.get("dcId").getAsInt())
                .thenComparingInt(o -> o.get("vmId").getAsInt()));
        while (arr.size() > 0) {
            arr.remove(arr.size() - 1);
        }
        for (JsonObject o : list) {
            arr.add(o);
        }
    }

    private static String resolveEndpoint(String configuredUrl, String endpointPath) {
        String url = configuredUrl.trim();
        if (url.endsWith(endpointPath)) {
            return url;
        }
        if (url.endsWith("/act") || url.endsWith("/observe")) {
            int idx = url.lastIndexOf('/');
            url = url.substring(0, idx);
        }
        if (url.endsWith("/")) {
            url = url.substring(0, url.length() - 1);
        }
        return url + endpointPath;
    }

    private static String key(String dagId, String taskId) {
        return dagId + "::" + taskId;
    }

    private static String postRequest(String urlString, String jsonInputString, int timeoutMs) throws Exception {
        return postRequest(urlString, jsonInputString, timeoutMs, timeoutMs);
    }

    private static String postRequest(String urlString, String jsonInputString,
            int connectTimeoutMs, int readTimeoutMs) throws Exception {
        URL url = new URL(urlString);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("POST");
        conn.setRequestProperty("Content-Type", "application/json; utf-8");
        conn.setRequestProperty("Accept", "application/json");
        conn.setDoOutput(true);
        conn.setConnectTimeout(connectTimeoutMs);
        conn.setReadTimeout(readTimeoutMs);

        try (OutputStream os = conn.getOutputStream()) {
            byte[] input = jsonInputString.getBytes(StandardCharsets.UTF_8);
            os.write(input, 0, input.length);
        }

        int status = conn.getResponseCode();
        BufferedReader br;
        if (status >= 200 && status < 300) {
            br = new BufferedReader(new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8));
        } else {
            br = new BufferedReader(new InputStreamReader(conn.getErrorStream(), StandardCharsets.UTF_8));
        }
        try (br) {
            StringBuilder response = new StringBuilder();
            String responseLine;
            while ((responseLine = br.readLine()) != null) {
                response.append(responseLine.trim());
            }
            if (status < 200 || status >= 300) {
                throw new RuntimeException("HTTP " + status + " from " + urlString + ": " + response);
            }
            return response.toString();
        }
    }

    private static int selectDefaultVmId(ClusterState state, int tier, int datacenterId) {
        if (state == null || state.vms == null) {
            return 0;
        }
        if (tier < 0 || tier >= state.vms.length || state.vms[tier] == null) {
            return 0;
        }
        if (datacenterId < 0 || datacenterId >= state.vms[tier].length) {
            return 0;
        }

        ClusterState.VMInfo[] dcVms = state.vms[tier][datacenterId];
        if (dcVms == null || dcVms.length == 0) {
            return 0;
        }

        ClusterState.VMInfo best = null;
        for (ClusterState.VMInfo vm : dcVms) {
            if (vm == null) {
                continue;
            }
            if (best == null || vm.queuedTaskCount < best.queuedTaskCount) {
                best = vm;
            }
        }

        return best != null ? best.vmId : dcVms[0].vmId;
    }

    private static class TierLatencyEstimate {
        private double latencyMs = Double.POSITIVE_INFINITY;
        private double waitMs = Double.NaN;
        private double processingMs = Double.NaN;
        private double networkMs = Double.NaN;

        private boolean isAvailable() {
            return Double.isFinite(latencyMs);
        }
    }

    private static class TierRewardEstimate {
        private double reward = Double.NEGATIVE_INFINITY;

        private boolean isAvailable() {
            return Double.isFinite(reward);
        }
    }

    private static void populateLatencyInversionMetrics(
            DecisionTrace trace,
            ClusterState state,
            int selectedTier) {
        if (trace == null || state == null || state.vms == null) {
            return;
        }

        TierLatencyEstimate edge = getBestTierLatencyEstimate(state, PlacementDecision.TIER_EDGE);
        TierLatencyEstimate cloud = getBestTierLatencyEstimate(state, PlacementDecision.TIER_CLOUD);
        if (!edge.isAvailable() || !cloud.isAvailable()) {
            return;
        }

        trace.predictedBestEdgeLatencyMs = edge.latencyMs;
        trace.predictedBestCloudLatencyMs = cloud.latencyMs;
        trace.predictedLatencyInversionGapMs = edge.latencyMs - cloud.latencyMs;
        trace.predictedLatencyInversion = trace.predictedLatencyInversionGapMs > 0.0;
        trace.predictedBestEdgeWaitMs = edge.waitMs;
        trace.predictedBestCloudWaitMs = cloud.waitMs;
        trace.predictedBestEdgeProcessingMs = edge.processingMs;
        trace.predictedBestCloudProcessingMs = cloud.processingMs;
        trace.predictedBestEdgeNetworkMs = edge.networkMs;
        trace.predictedBestCloudNetworkMs = cloud.networkMs;

        TierLatencyEstimate selected = selectedTier == PlacementDecision.TIER_CLOUD ? cloud : edge;
        TierLatencyEstimate alternative = selectedTier == PlacementDecision.TIER_CLOUD ? edge : cloud;
        trace.predictedSelectedTierLatencyMs = selected.latencyMs;
        trace.selectedTierIsPredictedLatencyOptimal = selected.latencyMs <= alternative.latencyMs;
        trace.predictedSelectedTierRegretMs = Math.max(
                0.0,
                selected.latencyMs - Math.min(edge.latencyMs, cloud.latencyMs));
    }

    private static TierLatencyEstimate getBestTierLatencyEstimate(ClusterState state, int tier) {
        TierLatencyEstimate best = new TierLatencyEstimate();
        if (tier < 0 || tier >= state.vms.length || state.vms[tier] == null) {
            return best;
        }

        for (ClusterState.VMInfo[] dcVms : state.vms[tier]) {
            if (dcVms == null) {
                continue;
            }
            for (ClusterState.VMInfo vm : dcVms) {
                if (vm == null) {
                    continue;
                }

                double uploadMs = Math.max(0.0, vm.estimatedUploadDelayMs);
                double downloadMs = Math.max(0.0, vm.estimatedDownloadDelayMs);
                double processingMs = Math.max(0.0, vm.estimatedProcessingTimeMs);
                double taskArrivalAtVmMs = state.currentTimeMs + uploadMs;
                double vmStartMs = Math.max(taskArrivalAtVmMs, vm.estimatedAvailableTimeMs);
                double waitMs = Math.max(0.0, vmStartMs - taskArrivalAtVmMs);
                double latencyMs = uploadMs + waitMs + processingMs + downloadMs;

                if (latencyMs < best.latencyMs) {
                    best.latencyMs = latencyMs;
                    best.waitMs = waitMs;
                    best.processingMs = processingMs;
                    best.networkMs = uploadMs + downloadMs;
                }
            }
        }
        return best;
    }

    private static void populateRewardComparisonMetrics(
            DecisionTrace trace,
            TaskContext task,
            ClusterState state,
            double costSoFar) {
        if (trace == null || task == null || state == null || state.vms == null) {
            return;
        }

        DagRuntimeManager drm = DagRuntimeManager.getInstance();
        if (drm == null) {
            return;
        }

        TierRewardEstimate edge = getBestTierRewardEstimate(
                task, state, PlacementDecision.TIER_EDGE, costSoFar, drm);
        TierRewardEstimate cloud = getBestTierRewardEstimate(
                task, state, PlacementDecision.TIER_CLOUD, costSoFar, drm);
        if (!edge.isAvailable() || !cloud.isAvailable()) {
            return;
        }

        trace.predictedBestEdgeReward = edge.reward;
        trace.predictedBestCloudReward = cloud.reward;
    }

    private static TierRewardEstimate getBestTierRewardEstimate(
            TaskContext task,
            ClusterState state,
            int tier,
            double costSoFar,
            DagRuntimeManager drm) {
        TierRewardEstimate best = new TierRewardEstimate();
        if (tier < 0 || tier >= state.vms.length || state.vms[tier] == null) {
            return best;
        }

        for (ClusterState.VMInfo[] dcVms : state.vms[tier]) {
            if (dcVms == null) {
                continue;
            }
            for (ClusterState.VMInfo vm : dcVms) {
                if (vm == null) {
                    continue;
                }

                double uploadMs = Math.max(0.0, vm.estimatedUploadDelayMs);
                double downloadMs = Math.max(0.0, vm.estimatedDownloadDelayMs);
                double processingMs = Math.max(0.0, vm.estimatedProcessingTimeMs);
                double taskArrivalAtVmMs = state.currentTimeMs + uploadMs;
                double vmStartMs = Math.max(taskArrivalAtVmMs, vm.estimatedAvailableTimeMs);
                double waitMs = Math.max(0.0, vmStartMs - taskArrivalAtVmMs);
                double latencyMs = uploadMs + waitMs + processingMs + downloadMs;
                double cost = estimateCandidateCost(task, vm, processingMs);
                double reward = drm.evaluateEstimatedReward(latencyMs, cost, costSoFar);
                if (reward > best.reward) {
                    best.reward = reward;
                }
            }
        }
        return best;
    }

    private static double estimateCandidateCost(
            TaskContext task,
            ClusterState.VMInfo vm,
            double processingMs) {
        double totalBytes = Math.max(0L, task.inputBytes) + Math.max(0L, task.outputBytes);
        double bandwidthCost = totalBytes * Math.max(0.0, vm.costPerBw);
        double cpuCost = (processingMs / 1000.0) * Math.max(0.0, vm.costPerSec);
        double memoryCost = Math.max(0.0, vm.ramMb) * Math.max(0.0, vm.costPerMem);
        double storageCost = Math.max(0L, task.outputBytes)
                * Math.max(0.0, vm.costPerStorage) / 1024.0;
        return bandwidthCost + cpuCost + memoryCost + storageCost;
    }

}
