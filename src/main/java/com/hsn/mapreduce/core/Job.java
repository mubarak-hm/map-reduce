package com.hsn.mapreduce.core;

import com.hsn.mapreduce.api.Mapper;
import com.hsn.mapreduce.api.Partitioner;
import com.hsn.mapreduce.api.Reducer;

import java.io.IOException;
import java.io.Serializable;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Logger;


public class Job<K1, V1,
                 K2 extends Comparable<K2> & Serializable,
                 V2 extends Serializable,
                 K3, V3> {

    private static final Logger log = Logger.getLogger(Job.class.getName());

    private final String name;

    private List<InputSplit<K1, V1>> inputSplits;
    private Mapper<K1, V1, K2, V2> mapper;
    private Reducer<K2, V2, K3, V3> reducer;



    private Reducer<K2, V2, K2, V2> combiner = null;


    private Partitioner<K2> partitioner =
        (key, n) -> (key.hashCode() & Integer.MAX_VALUE) % n;


    private int numWorkers = 4;


    private int numReduceTasks = 2;


    private long taskTimeoutMs = 5_000;

    public Job(String name) {
        this.name = name;
    }

    public Job<K1, V1, K2, V2, K3, V3> setInputSplits(List<InputSplit<K1, V1>> splits) {
        this.inputSplits = splits;
        return this;
    }

    public Job<K1, V1, K2, V2, K3, V3> setMapper(Mapper<K1, V1, K2, V2> mapper) {
        this.mapper = mapper;
        return this;
    }

    public Job<K1, V1, K2, V2, K3, V3> setReducer(Reducer<K2, V2, K3, V3> reducer) {
        this.reducer = reducer;
        return this;
    }


    public Job<K1, V1, K2, V2, K3, V3> setCombiner(Reducer<K2, V2, K2, V2> combiner) {
        this.combiner = combiner;
        return this;
    }

    public Job<K1, V1, K2, V2, K3, V3> setPartitioner(Partitioner<K2> partitioner) {
        this.partitioner = partitioner;
        return this;
    }

    public Job<K1, V1, K2, V2, K3, V3> setNumWorkers(int numWorkers) {
        this.numWorkers = numWorkers;
        return this;
    }

    public Job<K1, V1, K2, V2, K3, V3> setNumReduceTasks(int numReduceTasks) {
        this.numReduceTasks = numReduceTasks;
        return this;
    }

    public Job<K1, V1, K2, V2, K3, V3> setTaskTimeoutMs(long ms) {
        this.taskTimeoutMs = ms;
        return this;
    }


    public JobResult run() throws InterruptedException {
        Objects.requireNonNull(mapper,      "mapper must be set");
        Objects.requireNonNull(reducer,     "reducer must be set");
        Objects.requireNonNull(inputSplits, "inputSplits must be set");
        if (inputSplits.isEmpty()) throw new IllegalStateException("No input splits provided");

        Path tempDir;
        try {
            tempDir = Files.createTempDirectory("mapreduce-" + name + "-");
        } catch (IOException e) {
            throw new RuntimeException("Failed to create temp directory", e);
        }

        log.info(String.format(
            "Starting job '%s'  splits=%d  workers=%d  reduceTasks=%d",
            name, inputSplits.size(), numWorkers, numReduceTasks));

        Master master = new Master(inputSplits, numReduceTasks, taskTimeoutMs);


        ScheduledExecutorService failureDetector = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "failure-detector");
            t.setDaemon(true);
            return t;
        });
        failureDetector.scheduleAtFixedRate(master::checkForFailures, 1, 1, TimeUnit.SECONDS);

        // Launch workers.
        ExecutorService executor = Executors.newFixedThreadPool(numWorkers, r -> {
            Thread t = new Thread(r);
            t.setDaemon(false);
            return t;
        });
        for (int i = 0; i < numWorkers; i++) {
            executor.submit(new Worker<>(
                i, master, mapper, reducer, combiner, partitioner, numReduceTasks, tempDir));
        }

        executor.shutdown();
        boolean done = executor.awaitTermination(1, TimeUnit.HOURS);
        failureDetector.shutdownNow();

        if (!done) {
            throw new RuntimeException("Job '" + name + "' timed out after 1 hour");
        }

        log.info("Job '" + name + "' complete. Output in " + tempDir);
        return new JobResult(master.getOutputFiles(), master.getGlobalCounters());
    }


    public static List<InputSplit<Long, String>> splitText(String text, int numSplits) {
        String[] lines = text.split("\n", -1);
        return distributeLines(Arrays.asList(lines), numSplits);
    }


    public static List<InputSplit<Long, String>> splitFile(Path file, int numSplits)
            throws IOException {
        List<String> lines = Files.readAllLines(file);
        return distributeLines(lines, numSplits);
    }

    private static List<InputSplit<Long, String>> distributeLines(List<String> lines,
                                                                   int numSplits) {
        int total = lines.size();
        int splitSize = Math.max(1, (int) Math.ceil((double) total / numSplits));
        int actualSplits = (int) Math.ceil((double) total / splitSize);

        List<InputSplit<Long, String>> splits = new ArrayList<>(actualSplits);
        for (int s = 0; s < actualSplits; s++) {
            int start = s * splitSize;
            int end   = Math.min(start + splitSize, total);
            List<KeyValue<Long, String>> records = new ArrayList<>(end - start);
            for (int i = start; i < end; i++) {
                records.add(new KeyValue<>((long) i, lines.get(i)));
            }
            splits.add(new InputSplit<>(s, records));
        }
        return splits;
    }
}
