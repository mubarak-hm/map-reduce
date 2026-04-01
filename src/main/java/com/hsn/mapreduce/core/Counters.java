package com.hsn.mapreduce.core;

import java.util.Collection;
import java.util.Comparator;
import java.util.concurrent.ConcurrentHashMap;


public class Counters {

    private final ConcurrentHashMap<String, Counter> counters = new ConcurrentHashMap<>();


    public Counter findCounter(String group, String name) {
        return counters.computeIfAbsent(group + "/" + name, k -> new Counter(group, name));
    }


    public synchronized void merge(Counters other) {
        other.counters.forEach((key, incoming) ->
            counters.merge(key, incoming, (existing, inc) -> {
                existing.merge(inc);
                return existing;
            })
        );
    }

    public Collection<Counter> all() {
        return counters.values();
    }


    public void print() {
        if (counters.isEmpty()) return;
        System.out.println("=== Counters ===");
        counters.values().stream()
            .sorted(Comparator.comparing(Counter::getGroup).thenComparing(Counter::getName))
            .forEach(System.out::println);
    }
}
