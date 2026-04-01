package com.hsn.mapreduce.core;

import com.hsn.mapreduce.api.Mapper;
import com.hsn.mapreduce.api.Partitioner;
import com.hsn.mapreduce.api.Reducer;

import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Logger;


public class Worker<K1, V1, K2 extends Comparable<K2> & Serializable, V2 extends Serializable,
                    K3, V3>
        implements Runnable {

    private static final Logger log = Logger.getLogger(Worker.class.getName());
    private static final long HEARTBEAT_INTERVAL_MS = 500;
    private static final long POLL_SLEEP_MS = 50;

    private final int workerId;
    private final Master master;
    private final Mapper<K1, V1, K2, V2> mapper;
    private final Reducer<K2, V2, K3, V3> reducer;

    private final Reducer<K2, V2, K2, V2> combiner;
    private final Partitioner<K2> partitioner;
    private final int numReduceTasks;
    private final Path tempDir;

    public Worker(int workerId,
                  Master master,
                  Mapper<K1, V1, K2, V2> mapper,
                  Reducer<K2, V2, K3, V3> reducer,
                  Reducer<K2, V2, K2, V2> combiner,
                  Partitioner<K2> partitioner,
                  int numReduceTasks,
                  Path tempDir) {
        this.workerId = workerId;
        this.master = master;
        this.mapper = mapper;
        this.reducer = reducer;
        this.combiner = combiner;
        this.partitioner = partitioner;
        this.numReduceTasks = numReduceTasks;
        this.tempDir = tempDir;
    }


    @Override
    public void run() {
        ScheduledExecutorService heartbeatExec = startHeartbeat();
        try {
            loop();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            heartbeatExec.shutdownNow();
        }
    }

    private void loop() throws InterruptedException {
        while (!master.isComplete()) {

            MapTask mapTask = master.getNextMapTask(workerId);
            if (mapTask != null) {
                try {
                    executeMapTask(mapTask);
                } catch (Exception e) {
                    log.severe("Worker-" + workerId + " failed on map-"
                        + mapTask.getTaskId() + ": " + e.getMessage());

                }
                continue;
            }


            if (master.allMapsDone()) {
                ReduceTask reduceTask = master.getNextReduceTask(workerId);
                if (reduceTask != null) {
                    try {
                        executeReduceTask(reduceTask);
                    } catch (Exception e) {
                        log.severe("Worker-" + workerId + " failed on reduce-"
                            + reduceTask.getTaskId() + ": " + e.getMessage());
                    }
                    continue;
                }
            }

            if (!master.isComplete()) {
                Thread.sleep(POLL_SLEEP_MS);
            }
        }
    }



    @SuppressWarnings("unchecked")
    private void executeMapTask(MapTask task) throws Exception {
        log.fine("Worker-" + workerId + " starting map-" + task.getTaskId());

        Counters counters = new Counters();
        Context<K2, V2> ctx = new Context<>(counters);


        InputSplit<K1, V1> split = (InputSplit<K1, V1>) task.getInputSplit();
        for (KeyValue<K1, V1> record : split.records()) {
            mapper.map(record.key(), record.value(), ctx);
        }


        Map<Integer, List<KeyValue<K2, V2>>> partitioned = new HashMap<>();
        for (int p = 0; p < numReduceTasks; p++) {
            partitioned.put(p, new ArrayList<>());
        }
        for (KeyValue<K2, V2> kv : ctx.getOutput()) {
            int p = partitioner.getPartition(kv.key(), numReduceTasks);
            partitioned.get(p).add(kv);
        }


        if (combiner != null) {
            for (int p = 0; p < numReduceTasks; p++) {
                partitioned.put(p, runCombiner(partitioned.get(p), counters));
            }
        }


        List<Path> files = new ArrayList<>(numReduceTasks);
        for (int p = 0; p < numReduceTasks; p++) {
            List<KeyValue<K2, V2>> partition = partitioned.get(p);
            partition.sort(Comparator.comparing(KeyValue::key));

            Path file = tempDir.resolve("map-" + task.getTaskId() + "-part-" + p + ".dat");
            writeIntermediateFile(file, partition);
            files.add(file);
        }


        master.reportMapComplete(task.getTaskId(), files, counters);
    }


    private List<KeyValue<K2, V2>> runCombiner(List<KeyValue<K2, V2>> data, Counters counters) {
        if (data.isEmpty()) return data;

        data.sort(Comparator.comparing(KeyValue::key));

        Context<K2, V2> ctx = new Context<>(counters);
        int i = 0;
        while (i < data.size()) {
            K2 key = data.get(i).key();
            List<V2> values = new ArrayList<>();
            while (i < data.size() && data.get(i).key().equals(key)) {
                values.add(data.get(i).value());
                i++;
            }
            combiner.reduce(key, values, ctx);
        }
        return new ArrayList<>(ctx.getOutput());
    }


    @SuppressWarnings("unchecked")
    private void executeReduceTask(ReduceTask task) throws Exception {
        log.fine("Worker-" + workerId + " starting reduce-" + task.getTaskId());


        List<KeyValue<K2, V2>> allData = new ArrayList<>();
        for (Path file : task.getIntermediateFiles()) {
            allData.addAll(readIntermediateFile(file));
        }


        allData.sort(Comparator.comparing(KeyValue::key));


        Counters counters = new Counters();
        Context<K3, V3> ctx = new Context<>(counters);

        int i = 0;
        while (i < allData.size()) {
            K2 key = allData.get(i).key();
            List<V2> values = new ArrayList<>();
            while (i < allData.size() && allData.get(i).key().equals(key)) {
                values.add(allData.get(i).value());
                i++;
            }
            reducer.reduce(key, values, ctx);
        }


        Path outputFile = tempDir.resolve("output-part-" + task.getPartition() + ".txt");
        writeOutput(outputFile, ctx.getOutput());

        master.reportReduceComplete(task.getTaskId(), outputFile, counters);
    }



    private void writeIntermediateFile(Path path, List<KeyValue<K2, V2>> data) throws IOException {
        try (ObjectOutputStream oos = new ObjectOutputStream(
                new BufferedOutputStream(Files.newOutputStream(path)))) {
            oos.writeObject(data);
        }
    }


    @SuppressWarnings("unchecked")
    private List<KeyValue<K2, V2>> readIntermediateFile(Path path)
            throws IOException, ClassNotFoundException {
        try (ObjectInputStream ois = new ObjectInputStream(
                new BufferedInputStream(Files.newInputStream(path)))) {
            return (List<KeyValue<K2, V2>>) ois.readObject();
        }
    }

    private void writeOutput(Path path, List<KeyValue<K3, V3>> data) throws IOException {
        try (BufferedWriter writer = Files.newBufferedWriter(path)) {
            for (KeyValue<K3, V3> kv : data) {
                writer.write(kv.key() + "\t" + kv.value());
                writer.newLine();
            }
        }
    }


    private ScheduledExecutorService startHeartbeat() {
        ScheduledExecutorService executer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "heartbeat-worker-" + workerId);
            t.setDaemon(true);
            return t;
        });
        executer.scheduleAtFixedRate(
            () -> master.heartbeat(workerId),
            0, HEARTBEAT_INTERVAL_MS, TimeUnit.MILLISECONDS
        );
        return executer;
    }
}
