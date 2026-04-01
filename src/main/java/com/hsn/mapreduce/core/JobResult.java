package com.hsn.mapreduce.core;

import java.nio.file.Path;
import java.util.List;


public record JobResult(List<Path> outputFiles, Counters counters) {}
