package com.hsn.mapreduce.core;

import java.util.List;

public record InputSplit<K, V>(int splitId, List<KeyValue<K, V>> records) {}
