package com.hsn.mapreduce.example;

import com.hsn.mapreduce.core.Job;
import com.hsn.mapreduce.core.JobResult;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;


public class WordCount {

    public static void main(String[] args) throws Exception {
        String text = """
                to be or not to be that is the question
                whether tis nobler in the mind to suffer
                the slings and arrows of outrageous fortune
                or to take arms against a sea of troubles
                and by opposing end them to die to sleep
                no more and by a sleep to say we end
                the heartache and the thousand natural shocks
                that flesh is heir to tis a consummation
                """;

        Job<Long, String, String, Integer, String, Integer> job = new Job<>("word-count");

        job.setInputSplits(Job.splitText(text, 4))
           .setNumWorkers(4)
           .setNumReduceTasks(2)
           .setMapper((lineNum, line, ctx) -> {
               for (String word : line.trim().split("\\s+")) {
                   if (!word.isEmpty()) {
                       ctx.write(word, 1);
                       ctx.getCounter("WordCount", "totalWords").increment();
                   }
               }
           })

           .setCombiner((word, counts, ctx) -> {
               int sum = 0;
               for (int c : counts) sum += c;
               ctx.write(word, sum);
           })
           .setReducer((word, counts, ctx) -> {
               int sum = 0;
               for (int c : counts) sum += c;
               ctx.write(word, sum);
           });

        JobResult result = job.run();


        System.out.println("\n=== Word Count Output ===");
        for (Path outputFile : result.outputFiles()) {
            System.out.println("--- " + outputFile.getFileName() + " ---");
            List<String> lines = Files.readAllLines(outputFile, StandardCharsets.UTF_8);
            lines.stream().sorted().forEach(System.out::println);
        }

        result.counters().print();
    }
}
