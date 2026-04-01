package com.hsn.mapreduce.core;

import java.io.Serializable;


public record KeyValue<K, V>(K key, V value) implements Serializable {

    @Override
    public String toString() {
        return key + "\t" + value;
    }
}
