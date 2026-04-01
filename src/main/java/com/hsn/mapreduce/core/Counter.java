package com.hsn.mapreduce.core;

import java.util.concurrent.atomic.AtomicLong;


public class Counter {

    private final String group;
    private final String name;
    private final AtomicLong value = new AtomicLong(0);

    Counter(String group, String name) {
        this.group = group;
        this.name = name;
    }


    public void increment(long amount) {
        value.addAndGet(amount);
    }


    public void increment() {
        value.incrementAndGet();
    }

    public long getValue() {
        return value.get();
    }

    public String getGroup() {
        return group;
    }

    public String getName() {
        return name;
    }


    void merge(Counter other) {
        value.addAndGet(other.getValue());
    }

    @Override
    public String toString() {
        return group + "/" + name + "=" + value.get();
    }
}
