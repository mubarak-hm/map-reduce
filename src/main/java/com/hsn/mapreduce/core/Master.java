package com.hsn.mapreduce.core;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;
import java.util.stream.Collectors;


public class Master {

    private static final Logger log = Logger.getLogger(Master.class.getName());

    private final List<MapTask> mapTasks;
    private final List<ReduceTask> reduceTasks;
    private final int numReduceTasks;
    private final long taskTimeoutMs;


    private final ConcurrentHashMap<Integer, Long> lastHeartbeat = new ConcurrentHashMap<>();

    private final Counters globalCounters = new Counters();


    private int completedMapCount = 0;
    private int completedReduceCount = 0;

    public Master(List<? extends InputSplit<?, ?>> splits, int numReduceTasks, long taskTimeoutMs) {
        this.numReduceTasks = numReduceTasks;
        this.taskTimeoutMs = taskTimeoutMs;

        this.mapTasks = new ArrayList<>(splits.size());
        for (InputSplit<?, ?> split : splits) {
            mapTasks.add(new MapTask(split.splitId(), split));
        }

        this.reduceTasks = new ArrayList<>(numReduceTasks);
        for (int p = 0; p < numReduceTasks; p++) {
            reduceTasks.add(new ReduceTask(p, p));
        }
    }


    public synchronized MapTask getNextMapTask(int workerId) {
        for (MapTask task : mapTasks) {
            if (task.getState() == TaskState.IDLE) {
                task.assign(workerId);
                log.fine("Assigned map-" + task.getTaskId() + " to worker-" + workerId);
                return task;
            }
        }
        return null;
    }


    public synchronized ReduceTask getNextReduceTask(int workerId) {
        if (completedMapCount < mapTasks.size()) {
            return null;
        }
        for (ReduceTask task : reduceTasks) {
            if (task.getState() == TaskState.IDLE) {
                task.assign(workerId);
                log.fine("Assigned reduce-" + task.getTaskId() + " to worker-" + workerId);
                return task;
            }
        }
        return null;
    }


    public synchronized void reportMapComplete(int taskId, List<Path> intermediateFiles,
                                               Counters workerCounters) {
        MapTask task = mapTasks.get(taskId);
        if (task.getState() == TaskState.COMPLETED) {

            return;
        }
        task.complete(intermediateFiles);
        completedMapCount++;


        for (int p = 0; p < numReduceTasks; p++) {
            reduceTasks.get(p).addIntermediateFile(intermediateFiles.get(p));
        }

        globalCounters.merge(workerCounters);
        log.info(String.format("map-%d done  [%d/%d maps complete]",
            taskId, completedMapCount, mapTasks.size()));
    }


    public synchronized void reportReduceComplete(int taskId, Path outputFile,
                                                  Counters workerCounters) {
        ReduceTask task = reduceTasks.get(taskId);
        if (task.getState() == TaskState.COMPLETED) {
            return;
        }
        task.complete(outputFile);
        completedReduceCount++;
        globalCounters.merge(workerCounters);
        log.info(String.format("reduce-%d done  [%d/%d reduces complete]",
            taskId, completedReduceCount, numReduceTasks));
    }


    public void heartbeat(int workerId) {
        lastHeartbeat.put(workerId, System.currentTimeMillis());
    }


    public synchronized void checkForFailures() {
        long now = System.currentTimeMillis();

        for (MapTask task : mapTasks) {
            if (task.getState() == TaskState.IN_PROGRESS && isTimedOut(task.getWorkerId(), now)) {
                log.warning(String.format(
                    "Worker-%d timed out on map-%d — resetting to IDLE",
                    task.getWorkerId(), task.getTaskId()));
                task.reset();
            }
        }

        for (ReduceTask task : reduceTasks) {
            if (task.getState() == TaskState.IN_PROGRESS && isTimedOut(task.getWorkerId(), now)) {
                log.warning(String.format(
                    "Worker-%d timed out on reduce-%d — resetting to IDLE",
                    task.getWorkerId(), task.getTaskId()));
                task.reset();
            }
        }
    }

    private boolean isTimedOut(int workerId, long now) {
        Long hb = lastHeartbeat.get(workerId);
        return hb == null || (now - hb) > taskTimeoutMs;
    }



    public synchronized boolean allMapsDone() {
        return completedMapCount == mapTasks.size();
    }

    public synchronized boolean isComplete() {
        return completedReduceCount == numReduceTasks;
    }

    public Counters getGlobalCounters() {
        return globalCounters;
    }


    public synchronized List<Path> getOutputFiles() {
        return reduceTasks.stream()
            .filter(t -> t.getState() == TaskState.COMPLETED)
            .sorted(Comparator.comparingInt(ReduceTask::getPartition))
            .map(ReduceTask::getOutputFile)
            .collect(Collectors.toList());
    }
}
