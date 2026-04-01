package com.hsn.mapreduce.api;

import com.hsn.mapreduce.core.Context;


@FunctionalInterface
public interface Reducer<K2, V2, K3, V3> {
    void reduce(K2 key, Iterable<V2> values, Context<K3, V3> context);
}
