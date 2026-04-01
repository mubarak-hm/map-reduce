package com.hsn.mapreduce.core;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;


public class Context<K, V> {

    private final List<KeyValue<K, V>> output = new ArrayList<>();
    private final Counters counters;

    public Context(Counters counters) {
        this.counters = counters;
    }


    public void write(K key, V value) {
        output.add(new KeyValue<>(key, value));
    }


    public Counter getCounter(String group, String name) {
        return counters.findCounter(group, name);
    }


    public List<KeyValue<K, V>> getOutput() {
        return Collections.unmodifiableList(output);
    }

    Counters getCounters() {
        return counters;
    }
}
