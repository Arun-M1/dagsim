package edu.boun.edgecloudsim.dagsim;

import edu.boun.edgecloudsim.edge_client.Task;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Locale;
import org.cloudbus.cloudsim.Cloudlet;
import org.cloudbus.cloudsim.Host;
import org.cloudbus.cloudsim.ResCloudlet;
import org.cloudbus.cloudsim.Vm;
import org.cloudbus.cloudsim.core.CloudSim;
import org.cloudbus.cloudsim.core.CloudSimTags;

/** Read-only, opt-in observations for one task; never schedules simulator events. */
final class ProcessingTrace {
    private final ProcessingDatacenter datacenter;
    private final String target = System.getProperty("dagsim.processingTraceTask", "");
    private ResCloudlet watched;
    private Vm vm;
    private PrintWriter output;
    private boolean completed;

    ProcessingTrace(ProcessingDatacenter datacenter) {
        this.datacenter = datacenter;
    }

    void record(String phase, int eventTag, double candidate, double chosen, String note) {
        if (target.isEmpty() || completed) return;
        if (watched == null) findTask();
        if (watched == null) return;
        if (output == null) open();

        Cloudlet task = watched.getCloudlet();
        double start = task.getExecStartTime();
        double idealFinish = start + task.getCloudletLength() / vm.getMips();
        List<Double> shares = vm.getCloudletScheduler().getCurrentMipsShare();
        double allocated = 0;
        int pes = 0;
        if (shares != null) {
            for (double share : shares) {
                if (share > 0) {
                    allocated += share;
                    pes++;
                }
            }
        }
        boolean success = task.getCloudletStatus() == Cloudlet.SUCCESS;
        output.printf(Locale.ROOT,
                "%.9f,%s,%s,%s,%d,%d,%d,%.9f,%.9f,%d,%.9f,%.9f,%.9f,%s,%s,%s,%s%n",
                CloudSim.clock() * 1000, phase, eventName(eventTag), target, task.getCloudletId(),
                datacenter.getId(), vm.getId(),
                vm.getCloudletScheduler().getPreviousTime() * 1000,
                start * 1000, watched.getRemainingCloudletLength(), vm.getMips(),
                pes == 0 ? 0 : allocated / pes, idealFinish * 1000,
                milliseconds(candidate), milliseconds(chosen), success, note);
        output.flush();
        if (success && "after_update".equals(phase)) {
            completed = true;
            close();
        }
    }

    private void findTask() {
        for (Host host : datacenter.<Host>getHostList()) {
            for (Vm candidate : host.<Vm>getVmList()) {
                for (ResCloudlet entry : candidate.getCloudletScheduler().<ResCloudlet>getCloudletExecList()) {
                    Cloudlet task = entry.getCloudlet();
                    String name = task instanceof Task ? ((Task) task).getDagTaskId() : null;
                    if (target.equals(name) || target.equals(Integer.toString(task.getCloudletId()))) {
                        watched = entry;
                        vm = candidate;
                        return;
                    }
                }
            }
        }
    }

    private void open() {
        Path file = Path.of(System.getProperty("dagsim.processingTraceFile", "processing_trace.csv"));
        try {
            output = new PrintWriter(Files.newBufferedWriter(file, StandardOpenOption.CREATE_NEW));
        } catch (IOException exception) {
            throw new IllegalStateException("Cannot create processing trace " + file, exception);
        }
        output.println("clock_ms,phase,event,task_id,cloudlet_id,datacenter_id,vm_id,"
                + "vm_previous_update_ms,actual_start_ms,rounded_remaining_mi,nominal_mips,"
                + "allocated_mips_per_pe,ideal_finish_from_actual_start_ms,candidate_check_ms,"
                + "chosen_check_ms,completed,note");
    }

    private static String milliseconds(double seconds) {
        return Double.isFinite(seconds) ? String.format(Locale.ROOT, "%.9f", seconds * 1000) : "";
    }

    private static String eventName(int tag) {
        if (tag == CloudSimTags.CLOUDLET_SUBMIT) return "CLOUDLET_SUBMIT";
        if (tag == CloudSimTags.VM_DATACENTER_EVENT) return "VM_DATACENTER_EVENT";
        return Integer.toString(tag);
    }

    void close() {
        if (output != null) output.close();
    }
}
