/*
 * Title:        EdgeCloudSim - Mobile Device Manager
 * 
 * Description: 
 * DefaultMobileDeviceManager is responsible for submitting the tasks to the related
 * device by using the Edge Orchestrator. It also takes proper actions 
 * when the execution of the tasks are finished.
 * By default, DefaultMobileDeviceManager sends tasks to the edge servers or
 * cloud servers. If you want to use different topology, for example
 * MAN edge server, you should modify the flow defined in this class.
 * 
 * Licence:      GPL - http://www.gnu.org/copyleft/gpl.html
 * Copyright (c) 2017, Bogazici University, Istanbul, Turkey
 */

package edu.boun.edgecloudsim.edge_client;

import org.cloudbus.cloudsim.UtilizationModel;
import org.cloudbus.cloudsim.UtilizationModelFull;
import org.cloudbus.cloudsim.Vm;
import org.cloudbus.cloudsim.core.CloudSim;
import org.cloudbus.cloudsim.core.CloudSimTags;
import org.cloudbus.cloudsim.core.SimEvent;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import edu.boun.edgecloudsim.core.SimManager;
import edu.boun.edgecloudsim.core.SimSettings;
import edu.boun.edgecloudsim.core.SimSettings.NETWORK_DELAY_TYPES;
import edu.boun.edgecloudsim.cloud_server.CloudVM;
import edu.boun.edgecloudsim.network.NetworkModel;
import edu.boun.edgecloudsim.edge_server.EdgeVM;
import edu.boun.edgecloudsim.utils.TaskProperty;
import edu.boun.edgecloudsim.utils.Location;
import edu.boun.edgecloudsim.utils.SimLogger;
import edu.boun.edgecloudsim.dagsim.DagRuntimeManager;

/**
 * Default implementation of MobileDeviceManager for standard edge computing
 * scenarios.
 * Handles task submission, orchestration, and network communication for mobile
 * devices
 * in edge-cloud computing environments with support for edge servers and cloud
 * servers.
 */
public class DefaultMobileDeviceManager extends MobileDeviceManager {
	// Custom event tags to avoid conflicts with CloudSim's internal tags
	private static final int BASE = 100000; // Base value for custom event tags
	private static final int REQUEST_RECEIVED_BY_CLOUD = BASE + 1;
	private static final int REQUEST_RECEIVED_BY_EDGE_DEVICE = BASE + 2;
	private static final int RESPONSE_RECEIVED_BY_MOBILE_DEVICE = BASE + 3;
	private static final int ASSIGNED_VM_SUBMIT = BASE + 4;
	private int taskIdCounter = 0; // Counter for generating unique task IDs
	private final Map<Integer, Double> uploadDelayByTaskId = new HashMap<>();

	/**
	 * Constructor for default mobile device manager.
	 * 
	 * @throws Exception if manager initialization fails
	 */
	public DefaultMobileDeviceManager() throws Exception {
	}

	/**
	 * Initializes the mobile device manager.
	 * No special initialization required for default implementation.
	 */
	@Override
	public void initialize() {
	}

	/**
	 * Creates and returns the CPU utilization model for tasks.
	 * Uses custom utilization model with application-specific parameters.
	 * 
	 * @return CpuUtilizationModel_Custom for realistic resource modeling
	 */
	@Override
	public UtilizationModel getCpuUtilizationModel() {
		return new CpuUtilizationModel_Custom();
	}

	/**
	 * Submit cloudlets to the created VMs.
	 * Overridden from parent class but not used in EdgeCloudSim's task submission
	 * model.
	 * Tasks are submitted via submitTask() method instead.
	 */
	protected void submitCloudlets() {
		// Not used in EdgeCloudSim - tasks submitted via submitTask() method
	}

	/**
	 * Processes a cloudlet return event when task execution completes.
	 * Handles network delays for task result delivery back to mobile device.
	 * 
	 * @param ev SimEvent containing the completed task
	 */
	protected void processCloudletReturn(SimEvent ev) {
		NetworkModel networkModel = SimManager.getInstance().getNetworkModel();
		Task task = (Task) ev.getData();

		// Log task execution completion
		SimLogger.getInstance().taskExecuted(task.getCloudletId());

		if (task.getAssociatedDatacenterId() == SimSettings.CLOUD_DATACENTER_ID) {
			// Task completed on cloud - calculate WAN download delay for result delivery
			double WanDelay = networkModel.getDownloadDelay(SimSettings.CLOUD_DATACENTER_ID, task.getMobileDeviceId(), task);
			if (WanDelay > 0) {
				Location currentLocation = SimManager.getInstance().getMobilityModel().getLocation(task.getMobileDeviceId(), CloudSim.clock() + WanDelay);
				if (task.getSubmittedLocation().getServingWlanId() == currentLocation.getServingWlanId()) {
					networkModel.downloadStarted(task.getSubmittedLocation(), SimSettings.CLOUD_DATACENTER_ID);
					SimLogger.getInstance().setDownloadDelay(task.getCloudletId(), WanDelay, NETWORK_DELAY_TYPES.WAN_DELAY);
					schedule(getId(), WanDelay, RESPONSE_RECEIVED_BY_MOBILE_DEVICE, task);
				} else {
					SimLogger.getInstance().failedDueToMobility(task.getCloudletId(), CloudSim.clock());
					notifyDagTaskFailed(task);
				}
			} else {
				SimLogger.getInstance().failedDueToBandwidth(task.getCloudletId(), CloudSim.clock(), NETWORK_DELAY_TYPES.WAN_DELAY);
				notifyDagTaskFailed(task);
			}
		} else {
			// Task completed on edge server - calculate WLAN download delay for result
			// delivery
			int dc = getEdgeDcRef(task);
			double edgeDelay = networkModel.getDownloadDelay(dc, task.getMobileDeviceId(), task);
			if (edgeDelay > 0) {
				Location currentLocation = SimManager.getInstance().getMobilityModel().getLocation(task.getMobileDeviceId(), CloudSim.clock() + edgeDelay);
				if (task.getSubmittedLocation().getServingWlanId() == currentLocation.getServingWlanId()) {
					networkModel.downloadStarted(currentLocation, dc);
					SimLogger.getInstance().setDownloadDelay(task.getCloudletId(), edgeDelay, NETWORK_DELAY_TYPES.WLAN_DELAY);
					schedule(getId(), edgeDelay, RESPONSE_RECEIVED_BY_MOBILE_DEVICE, task);
				} else {
					SimLogger.getInstance().failedDueToMobility(task.getCloudletId(), CloudSim.clock());
					notifyDagTaskFailed(task);
				}
			} else {
				SimLogger.getInstance().failedDueToBandwidth(task.getCloudletId(), CloudSim.clock(), NETWORK_DELAY_TYPES.WLAN_DELAY);
				notifyDagTaskFailed(task);
			}
		}
	}

	/**
	 * Processes custom events specific to EdgeCloudSim's mobile device operations.
	 * Handles task upload completion and result delivery events.
	 * 
	 * @param ev The simulation event to process
	 */
	protected void processOtherEvent(SimEvent ev) {
		if (ev == null) {
			SimLogger.printLine(getName() + ".processOtherEvent(): " + "Error - an event is null! Terminating simulation...");
			System.exit(1);
			return;
		}

		NetworkModel networkModel = SimManager.getInstance().getNetworkModel();

		switch (ev.getTag()) {
			case REQUEST_RECEIVED_BY_CLOUD: {
				Task task = (Task) ev.getData();

				// Mark upload as completed to cloud datacenter
				networkModel.uploadFinished(task.getSubmittedLocation(), SimSettings.CLOUD_DATACENTER_ID);

				// Submit task to appropriate cloud VM
				submitTaskToVm(task, 0, SimSettings.CLOUD_DATACENTER_ID);

				break;
			}
			case REQUEST_RECEIVED_BY_EDGE_DEVICE: {
				Task task = (Task) ev.getData();

				// Mark upload as completed to edge server
				int dc = task.getEdgeDcIndex();
				networkModel.uploadFinished(task.getSubmittedLocation(),
						dc >= 0 ? dc : SimSettings.GENERIC_EDGE_DEVICE_ID);

				// Submit task to appropriate edge VM
				submitTaskToVm(task, 0, SimSettings.GENERIC_EDGE_DEVICE_ID);

				break;
			}
			case RESPONSE_RECEIVED_BY_MOBILE_DEVICE: {
				Task task = (Task) ev.getData();

				// Mark download as finished based on datacenter type
				if (task.getAssociatedDatacenterId() == SimSettings.CLOUD_DATACENTER_ID) {
					networkModel.downloadFinished(task.getSubmittedLocation(), SimSettings.CLOUD_DATACENTER_ID);
				} else if (task.getAssociatedDatacenterId() != SimSettings.MOBILE_DATACENTER_ID) {
					networkModel.downloadFinished(task.getSubmittedLocation(), getEdgeDcRef(task));
				}

				// Calculate cost metrics before logging task completion
				double taskServiceTime = CloudSim.clock() - task.getSubmissionTime();

				// Map associated DC ID to actual entity ID if it's a symbolic placeholder
				int datacenterId = task.getAssociatedDatacenterId();
				if (datacenterId == SimSettings.CLOUD_DATACENTER_ID) {
					datacenterId = SimManager.getInstance().getCloudServerManager().getDatacenter().getId();
				} else if (datacenterId == SimSettings.GENERIC_EDGE_DEVICE_ID) {
					// For generic edge, we pick the cost from the first edge datacenter as a proxy
					datacenterId = SimManager.getInstance().getEdgeServerManager().getDatacenterList().get(0).getId();
				}

				// Extract cost parameters from the centralized registry in SimSettings
				Double[] costs = SimSettings.datacenterCosts.get(datacenterId);

				// Fallback to sensible default values if datacenter is still not registered
				double costPerBw = (costs != null) ? costs[0] : 0.00000000009; // Default cloud egress rate
				double costPerSec = (costs != null) ? costs[1] : 0.0002083333; // Default cloud compute rate
				double costPerMem = (costs != null) ? costs[2] : 0.0;
				double costPerStorage = (costs != null) ? costs[3] : 0.0;

				// Bandwidth cost: (upload + download) * cost_per_byte
				double totalBytes = task.getCloudletFileSize() + task.getCloudletOutputSize();
				double bwCost = totalBytes * costPerBw;

				// CPU cost: actual_execution_time * cost_per_second
				double cpuCost = Math.max(0, task.getActualCPUTime() * costPerSec);

				// Optional: Add Memory and Storage costs
				// Memory cost based on the task type's standard RAM allocation
				double vmRam = (task.getAssociatedDatacenterId() == SimSettings.CLOUD_DATACENTER_ID) ? SimSettings.getInstance().getRamForCloudVM() : SimSettings.getInstance().getRamForMobileVM(); // Default for edge/mobile

				cpuCost += (vmRam * costPerMem); // Memory cost component
				cpuCost += (task.getCloudletOutputSize() * costPerStorage / 1024.0); // Storage cost

				// Set cost in SimLogger (before taskEnded to include in aggregation)
				SimLogger.getInstance().setCost(task.getCloudletId(), bwCost, cpuCost);

				// Calculate QoE (Quality of Experience)
				double maxDelayRequirement = 10.0; // Default 10 seconds
				double delaySensitivity = 0.5; // Default 50% sensitivity to delay
				double qoe = 100.0; // Start at perfect QoE

				if (maxDelayRequirement > 0 && taskServiceTime > maxDelayRequirement) {
					// Degrade QoE based on delay overage
					double delayRatio = (taskServiceTime - maxDelayRequirement) / maxDelayRequirement;
					qoe = 100.0 * Math.max(0, 1.0 - (delayRatio * delaySensitivity));
				}
				SimLogger.getInstance().setQoE(task.getCloudletId(), qoe);

				// Read the task metrics before taskEnded removes them from SimLogger.
				if (DagRuntimeManager.getInstance() != null) {
					DagRuntimeManager.getInstance().onTaskCloudletFinished(task);
				}

				// Log task completion (this aggregates all metrics including cost and QoE)
				SimLogger.getInstance().taskEnded(
						task.getCloudletId(), CloudSim.clock(), task.getActualCPUTime());
				break;
			}
			case ASSIGNED_VM_SUBMIT: {
				submitTaskToAssignedVm((Task) ev.getData());
				break;
			}
			default:
				SimLogger.printLine(getName() + ".processOtherEvent(): " + "Error - event unknown by this DatacenterBroker. Terminating simulation...");
				System.exit(1);
				break;
		}
	}

	/**
	 * Submits a task from a mobile device for processing.
	 * Handles orchestration decisions and network delay simulation for task
	 * offloading.
	 * 
	 * @param edgeTask Task properties including requirements and mobile device
	 *                 context
	 */
	public void submitTask(TaskProperty edgeTask) {
		NetworkModel networkModel = SimManager.getInstance().getNetworkModel();

		// Create EdgeCloudSim task from task properties
		Task task = createTask(edgeTask);

		// If this TaskProperty originated from a DAG, register mapping and set fields
		if (edgeTask.getDagId() != null && edgeTask.getDagTaskId() != null) {
			task.setDagId(edgeTask.getDagId());
			task.setDagTaskId(edgeTask.getDagTaskId());
			if (DagRuntimeManager.getInstance() != null) {
				DagRuntimeManager.getInstance().registerCloudletMapping(task.getCloudletId(), edgeTask.getDagId(), edgeTask.getDagTaskId());
			}
		}

		// Get current location of the mobile device
		Location currentLocation = SimManager.getInstance().getMobilityModel().getLocation(task.getMobileDeviceId(), CloudSim.clock());

		// Set the location where this task was submitted
		task.setSubmittedLocation(currentLocation);

		// Add task to simulation logging system
		SimLogger.getInstance().addLog(task.getMobileDeviceId(), task.getCloudletId(), task.getTaskType(), (int) task.getCloudletLength(), (int) task.getCloudletFileSize(), (int) task.getCloudletOutputSize());

		// Use edge orchestrator to decide where to process this task
		int nextHopId = SimManager.getInstance().getEdgeOrchestrator().getDeviceToOffload(task);

		// Handle task submission based on orchestrator decision
		if (nextHopId == SimSettings.CLOUD_DATACENTER_ID) {
			// Task assigned to cloud - calculate WAN upload delay
			double WanDelay = networkModel.getUploadDelay(task.getMobileDeviceId(), nextHopId, task);

			if (WanDelay > 0) {
				if (!reserveBeforeUpload(task, nextHopId, WanDelay)) {
					return;
				}
				// Start network upload and schedule task arrival after delay
				networkModel.uploadStarted(currentLocation, nextHopId);
				SimLogger.getInstance().taskStarted(task.getCloudletId(), CloudSim.clock());
				SimLogger.getInstance().setUploadDelay(task.getCloudletId(), WanDelay, NETWORK_DELAY_TYPES.WAN_DELAY);
				uploadDelayByTaskId.put(task.getCloudletId(), WanDelay);
				schedule(getId(), WanDelay, REQUEST_RECEIVED_BY_CLOUD, task);
			} else {
				// WAN bandwidth not available - reject task
				SimLogger.getInstance().rejectedDueToBandwidth(task.getCloudletId(), CloudSim.clock(), SimSettings.VM_TYPES.CLOUD_VM.ordinal(), NETWORK_DELAY_TYPES.WAN_DELAY);
				notifyDagTaskFailed(task);
			}
		} else if (nextHopId == SimSettings.GENERIC_EDGE_DEVICE_ID) {
			// Task assigned to edge server - calculate upload delay to the selected datacenter
			int dc = task.getEdgeDcIndex();
			int dest = dc >= 0 ? dc : nextHopId;
			double edgeDelay = networkModel.getUploadDelay(task.getMobileDeviceId(), dest, task);

			if (edgeDelay > 0) {
				if (!reserveBeforeUpload(task, nextHopId, edgeDelay)) {
					return;
				}
				// Start network upload and schedule task arrival after delay
				networkModel.uploadStarted(currentLocation, dest);
				SimLogger.getInstance().taskStarted(task.getCloudletId(), CloudSim.clock());
				SimLogger.getInstance().setUploadDelay(task.getCloudletId(), edgeDelay, NETWORK_DELAY_TYPES.WLAN_DELAY);
				uploadDelayByTaskId.put(task.getCloudletId(), edgeDelay);
				schedule(getId(), edgeDelay, REQUEST_RECEIVED_BY_EDGE_DEVICE, task);
			} else {
				// WLAN bandwidth not available - reject task
				SimLogger.getInstance().rejectedDueToBandwidth( task.getCloudletId(), CloudSim.clock(), SimSettings.VM_TYPES.EDGE_VM.ordinal(), NETWORK_DELAY_TYPES.WLAN_DELAY);
				notifyDagTaskFailed(task);
			}
		} else {
			// Unknown orchestrator decision - terminate simulation
			SimLogger.printLine("Unknown nextHopId! Terminating simulation...");
			System.exit(1);
		}
	}

	private boolean reserveBeforeUpload(Task task, int datacenterId, double uploadDelaySec) {
		DagRuntimeManager drm = DagRuntimeManager.getInstance();
		if (drm == null || !drm.estimatesBeforeUpload()) {
			return true;
		}

		Vm vm = SimManager.getInstance().getEdgeOrchestrator().getVmToOffload(task, datacenterId);
		if (vm == null) {
			SimLogger.getInstance().rejectedDueToVMCapacity(task.getCloudletId(), CloudSim.clock(),
					getVmTypeForDatacenter(datacenterId));
			notifyDagTaskFailed(task);
			return false;
		}

		assignVm(task, vm, datacenterId);
		NetworkModel network = SimManager.getInstance().getNetworkModel();
		drm.recordEstimatedReward(task, vm.getMips(), vm.getCloudletScheduler().getCloudletExecList().size(),
				uploadDelaySec, getEstimatedDownloadDelay(network, task),
				(CloudSim.clock() + uploadDelaySec) * 1000.0);
		return true;
	}

	private void assignVm(Task task, Vm vm, int datacenterId) {
		task.setAssociatedDatacenterId(datacenterId == SimSettings.CLOUD_DATACENTER_ID
				? SimSettings.CLOUD_DATACENTER_ID : vm.getHost().getDatacenter().getId());
		task.setAssociatedHostId(vm.getHost().getId());
		task.setAssociatedVmId(vm.getId());
	}

	/**
	 * Submits a task to a specific VM in the designated datacenter.
	 * Handles VM selection, resource assignment, and task binding.
	 * 
	 * @param task         The task to be submitted
	 * @param delay        Additional delay before task execution
	 * @param datacenterId The target datacenter ID (cloud or edge)
	 */
	private void submitTaskToVm(Task task, double delay, int datacenterId) {
		DagRuntimeManager drm = DagRuntimeManager.getInstance();
		if (drm != null && drm.hasEstimatedReward(task)) {
			// Keep the VM and reservation committed before this input transfer began.
			uploadDelayByTaskId.remove(task.getCloudletId());
			schedule(getId(), delay, ASSIGNED_VM_SUBMIT, task);
			return;
		}
		// Use orchestrator to select appropriate VM for this task
		Vm selectedVM = SimManager.getInstance().getEdgeOrchestrator().getVmToOffload(task, datacenterId);

		if (selectedVM != null) {
			NetworkModel networkModel = SimManager.getInstance().getNetworkModel();
			int activeCloudletsBeforeSubmit = selectedVM.getCloudletScheduler().getCloudletExecList().size();

			assignVm(task, selectedVM, datacenterId);

			double uploadDelaySec = uploadDelayByTaskId.remove(task.getCloudletId());
			double estimatedDownloadDelaySec = getEstimatedDownloadDelay(networkModel, task);
			if (DagRuntimeManager.getInstance() != null) {
				DagRuntimeManager.getInstance().recordRewardAtArrival(task,
						selectedVM.getMips(), activeCloudletsBeforeSubmit, uploadDelaySec,
						estimatedDownloadDelaySec);
			}

			schedule(getId(), delay, ASSIGNED_VM_SUBMIT, task);
		} else {
			uploadDelayByTaskId.remove(task.getCloudletId());
			SimLogger.getInstance().rejectedDueToVMCapacity(task.getCloudletId(), CloudSim.clock(),
					getVmTypeForDatacenter(datacenterId));
			notifyDagTaskFailed(task);
		}
	}

	private void submitTaskToAssignedVm(Task task) {
		Vm selectedVM = findAssignedVm(task);
		if (selectedVM == null) {
			SimLogger.getInstance().rejectedDueToVMCapacity(task.getCloudletId(), CloudSim.clock(), getVmTypeForDatacenter(task.getAssociatedDatacenterId()));
			notifyDagTaskFailed(task);
			return;
		}

		getCloudletList().add(task);
		bindCloudletToVm(task.getCloudletId(), selectedVM.getId());
		schedule(getVmsToDatacentersMap().get(task.getVmId()), 0, CloudSimTags.CLOUDLET_SUBMIT, task);

		SimLogger.getInstance().taskAssigned(task.getCloudletId(), selectedVM.getHost().getDatacenter().getId(), selectedVM.getHost().getId(), selectedVM.getId(), getVmTypeForDatacenter(task.getAssociatedDatacenterId()));
	}

	private Vm findAssignedVm(Task task) {
		if (task.getAssociatedDatacenterId() == SimSettings.CLOUD_DATACENTER_ID) {
			for (int hostId = 0; hostId < SimSettings.getInstance().getNumOfCloudHost(); hostId++) {
				List<CloudVM> hostVms = SimManager.getInstance().getCloudServerManager().getVmList(hostId);
				for (Vm vm : hostVms) {
					if (vm.getId() == task.getAssociatedVmId()) {
						return vm;
					}
				}
			}
		} else {
			for (int hostId = 0; hostId < SimSettings.getInstance().getNumOfEdgeHosts(); hostId++) {
				List<EdgeVM> hostVms = SimManager.getInstance().getEdgeServerManager().getVmList(hostId);
				for (Vm vm : hostVms) {
					if (vm.getHost().getDatacenter().getId() == task.getAssociatedDatacenterId() && vm.getId() == task.getAssociatedVmId()) {
						return vm;
					}
				}
			}
		}
		return null;
	}

	private double getEstimatedDownloadDelay(NetworkModel networkModel, Task task) {
		if (task.getAssociatedDatacenterId() == SimSettings.CLOUD_DATACENTER_ID) {
			return networkModel.getDownloadDelay(SimSettings.CLOUD_DATACENTER_ID, task.getMobileDeviceId(), task);
		}
		return networkModel.getDownloadDelay(getEdgeDcRef(task), task.getMobileDeviceId(), task);
	}

	private int getEdgeDcRef(Task task) {
		return task.getEdgeDcIndex() >= 0 ? task.getEdgeDcIndex() : task.getAssociatedHostId();
	}

	private int getVmTypeForDatacenter(int datacenterId) {
		return datacenterId == SimSettings.CLOUD_DATACENTER_ID ? SimSettings.VM_TYPES.CLOUD_VM.ordinal() : SimSettings.VM_TYPES.EDGE_VM.ordinal();
	}

	private void notifyDagTaskFailed(Task task) {
		if (DagRuntimeManager.getInstance() != null) {
			DagRuntimeManager.getInstance().onTaskFailed(task);
		}
	}

	/**
	 * Creates an EdgeCloudSim Task from TaskProperty specifications.
	 * Configures resource utilization models and assigns task metadata.
	 * 
	 * @param edgeTask Task properties defining requirements and constraints
	 * @return Configured Task object ready for execution
	 */
	private Task createTask(TaskProperty edgeTask) {
		// Use full utilization model for RAM and bandwidth (standard approach)
		UtilizationModel utilizationModel = new UtilizationModelFull();
		// Use custom CPU utilization model for realistic resource modeling
		UtilizationModel utilizationModelCPU = getCpuUtilizationModel();

		// Create EdgeCloudSim task with specified parameters
		Task task = new Task(edgeTask.getMobileDeviceId(), ++taskIdCounter, edgeTask.getLength(), edgeTask.getPesNumber(), edgeTask.getInputFileSize(), edgeTask.getOutputFileSize(), utilizationModelCPU, utilizationModel, utilizationModel);

		// Set task ownership and classification
		task.setUserId(this.getId());
		task.setTaskType(edgeTask.getTaskType());

		// Associate task with CPU utilization model for dynamic utilization calculation
		if (utilizationModelCPU instanceof CpuUtilizationModel_Custom) {
			((CpuUtilizationModel_Custom) utilizationModelCPU).setTask(task);
		}

		return task;
	}
}
