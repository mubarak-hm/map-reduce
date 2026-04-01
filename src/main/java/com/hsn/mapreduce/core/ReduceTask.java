package com.hsn.mapreduce.core;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;


public class ReduceTask {

    private final int taskId;
    private final int partition;

    private volatile TaskState state = TaskState.IDLE;
    private volatile int workerId = -1;
    private volatile long assignedAt = 0;


    private final List<Path> intermediateFiles = new ArrayList<>();
    private volatile Path outputFile;

    public ReduceTask(int taskId, int partition) {
        this.taskId = taskId;
        this.partition = partition;
    }

    public void assign(int workerId) {
        this.workerId = workerId;
        this.assignedAt = System.currentTimeMillis();
        this.state = TaskState.IN_PROGRESS;
    }

    public void complete(Path outputFile) {
        this.outputFile = outputFile;
        this.state = TaskState.COMPLETED;
    }

    public void reset() {
        this.state = TaskState.IDLE;
        this.workerId = -1;
        this.assignedAt = 0;
    }


    public synchronized void addIntermediateFile(Path file) {
        intermediateFiles.add(file);
    }

    public int getTaskId() { return taskId; }
    public int getPartition() { return partition; }
    public TaskState getState() { return state; }
    public int getWorkerId() { return workerId; }
    public long getAssignedAt() { return assignedAt; }
    public List<Path> getIntermediateFiles() { return Collections.unmodifiableList(intermediateFiles); }
    public Path getOutputFile() { return outputFile; }
}
