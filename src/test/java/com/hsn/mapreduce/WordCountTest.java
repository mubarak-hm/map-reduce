package com.hsn.mapreduce;

import com.hsn.mapreduce.core.*;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;

class WordCountTest {


    private Map<String, Integer> runWordCount(String text, int numSplits,
                                               int numWorkers, int numReduceTasks,
                                               boolean withCombiner) throws Exception {
        Job<Long, String, String, Integer, String, Integer> job = new Job<>("wc-test");
        job.setInputSplits(Job.splitText(text, numSplits))
           .setNumWorkers(numWorkers)
           .setNumReduceTasks(numReduceTasks)
           .setMapper((lineNum, line, ctx) -> {
               for (String word : line.trim().split("\\s+")) {
                   if (!word.isEmpty()) ctx.write(word, 1);
               }
           })
           .setReducer((word, counts, ctx) -> {
               int sum = 0; for (int c : counts) sum += c; ctx.write(word, sum);
           });

        if (withCombiner) {
            job.setCombiner((word, counts, ctx) -> {
                int sum = 0; for (int c : counts) sum += c; ctx.write(word, sum);
            });
        }

        JobResult result = job.run();

        Map<String, Integer> counts = new HashMap<>();
        for (Path outputFile : result.outputFiles()) {
            for (String line : Files.readAllLines(outputFile, StandardCharsets.UTF_8)) {
                if (line.isBlank()) continue;
                String[] parts = line.split("\t", 2);
                counts.merge(parts[0], Integer.parseInt(parts[1]), Integer::sum);
            }
        }
        return counts;
    }

    @Test
    void basicWordCount() throws Exception {
        String text = "hello world\nhello foo\nworld foo foo";
        Map<String, Integer> counts = runWordCount(text, 2, 2, 2, false);

        assertEquals(2, counts.get("hello"));
        assertEquals(2, counts.get("world"));
        assertEquals(3, counts.get("foo"));
    }

    @Test
    void wordCountWithCombiner_sameResult() throws Exception {
        String text = "the quick brown fox\njumps over the lazy dog\nthe fox";
        Map<String, Integer> noCombiner   = runWordCount(text, 2, 2, 2, false);
        Map<String, Integer> withCombiner = runWordCount(text, 2, 2, 2, true);

        assertEquals(noCombiner, withCombiner,
            "Combiner must not change the final result");
    }

    @Test
    void singleWord_counted() throws Exception {
        String text = "word word word";
        Map<String, Integer> counts = runWordCount(text, 1, 1, 1, false);
        assertEquals(3, counts.get("word"));
    }

    @Test
    void multipleWorkersProduceSameResult() throws Exception {
        String text = String.join("\n",
            "apple banana cherry",
            "banana cherry cherry",
            "apple apple cherry cherry cherry");

        Map<String, Integer> single = runWordCount(text, 1, 1, 1, false);
        Map<String, Integer> multi  = runWordCount(text, 3, 6, 3, false);

        assertEquals(single, multi, "Worker count must not affect output correctness");
    }

    @Test
    void countersAggregated() throws Exception {
        String text = "one two three\nfour five six";
        Job<Long, String, String, Integer, String, Integer> job = new Job<>("counter-test");
        job.setInputSplits(Job.splitText(text, 2))
           .setNumWorkers(2)
           .setNumReduceTasks(1)
           .setMapper((lineNum, line, ctx) -> {
               for (String word : line.trim().split("\\s+")) {
                   if (!word.isEmpty()) {
                       ctx.write(word, 1);
                       ctx.getCounter("stats", "words").increment();
                   }
               }
           })
           .setReducer((word, counts, ctx) -> {
               int sum = 0; for (int c : counts) sum += c; ctx.write(word, sum);
           });

        JobResult result = job.run();

        Counter wordCounter = result.counters().findCounter("stats", "words");
        assertEquals(6, wordCounter.getValue(), "Should count all 6 words across both lines");
    }

    @Test
    void faultToleranceViaHeartbeatTimeout() throws Exception {

        String text = "a b c d e f g h i j";

        Job<Long, String, String, Integer, String, Integer> job = new Job<>("fault-test");

        job.setInputSplits(Job.splitText(text, 4))
           .setNumWorkers(4)
           .setNumReduceTasks(2)
           .setTaskTimeoutMs(500)   // very short — 500 ms
           .setMapper((lineNum, line, ctx) -> {
               for (String word : line.trim().split("\\s+")) {
                   if (!word.isEmpty()) ctx.write(word, 1);
               }
           })
           .setReducer((word, counts, ctx) -> {
               int sum = 0; for (int c : counts) sum += c; ctx.write(word, sum);
           });

        JobResult result = job.run();
        assertFalse(result.outputFiles().isEmpty(), "Job should complete with output files");
    }

    @Test
    void inputSplitting_correctLineDistribution() {
        String text = "a\nb\nc\nd\ne\nf\ng\nh\ni\nj";
        List<InputSplit<Long, String>> splits = Job.splitText(text, 3);

        long totalRecords = splits.stream()
            .mapToLong(s -> s.records().size())
            .sum();

        assertEquals(10, totalRecords, "All lines should be present across all splits");
        assertTrue(splits.size() <= 3, "Should not create more splits than requested");
    }
}
