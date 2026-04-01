package com.hsn.mapreduce.core;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;


public class MapTask {

    private final int taskId;
    private final InputSplit<?, ?> inputSplit;

    private volatile TaskState state = TaskState.IDLE;
    private volatile int workerId = -1;
    private volatile long assignedAt = 0;


    private volatile List<Path> intermediateFiles = Collections.emptyList();

    public MapTask(int taskId, InputSplit<?, ?> inputSplit) {
        this.taskId = taskId;
        this.inputSplit = inputSplit;
    }


    public void assign(int workerId) {
        this.workerId = workerId;
        this.assignedAt = System.currentTimeMillis();
        this.state = TaskState.IN_PROGRESS;
    }


    public synchronized void complete(List<Path> files) {
        this.intermediateFiles = new ArrayList<>(files);
        this.state = TaskState.COMPLETED;
    }


    public void reset() {
        this.state = TaskState.IDLE;
        this.workerId = -1;
        this.assignedAt = 0;
    }

    public int getTaskId() { return taskId; }
    public InputSplit<?, ?> getInputSplit() { return inputSplit; }
    public TaskState getState() { return state; }
    public int getWorkerId() { return workerId; }
    public long getAssignedAt() { return assignedAt; }
    public List<Path> getIntermediateFiles() { return intermediateFiles; }
}
