package edu.boun.edgecloudsim.dagsim;

import java.util.List;

import edu.boun.edgecloudsim.core.SimSettings;

public class DagOrderPreview {
    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Usage: DagOrderPreview <properties> <edge_devices.xml> <applications.xml> [limit]");
            System.exit(1);
        }

        SimSettings settings = SimSettings.getInstance();
        if (!settings.initialize(args[0], args[1], args[2])) {
            throw new IllegalStateException("Could not initialize simulation settings");
        }

        List<DagRecord> dags = DagJsonLoader.loadDagsFromPath(settings.getDagInputPath());
        int limit = args.length == 4 ? Integer.parseInt(args[3]) : 20;
        int rows = limit <= 0 ? dags.size() : Math.min(limit, dags.size());

        System.out.println("position,dag_id,submit_at_sim_ms");
        for (int i = 0; i < rows; i++) {
            DagRecord dag = dags.get(i);
            System.out.println((i + 1) + "," + dag.getDagId() + "," + dag.getSubmitAtSimMs());
        }
        if (rows < dags.size()) {
            System.out.println("... " + (dags.size() - rows) + " additional DAGs");
        }
    }
}
