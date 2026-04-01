package com.hsn.mapreduce.api;


@FunctionalInterface
public interface Partitioner<K> {

    int getPartition(K key, int numPartitions);
}
