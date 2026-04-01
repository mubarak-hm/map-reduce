# MapReduce — A Mini MapReduce Framework in Java

A from-scratch, in-process implementation of the MapReduce programming model, inspired by the original Google MapReduce paper and Apache Hadoop. Built in Java 21.

---

## What Is MapReduce?

MapReduce is a programming model for processing large datasets in parallel. You write two functions:

- **Map** — takes one input record and emits intermediate key-value pairs
- **Reduce** — takes a key and all values for that key, and emits the final result

The framework handles everything else: splitting the input, routing data between workers, parallelism, sorting, and fault tolerance.

```
"hello world"  ──► map ──► ("hello",1), ("world",1)
"hello foo"    ──► map ──► ("hello",1), ("foo",1)
                                │
                    group by key & sort
                                │
          ("foo",[1])      ──► reduce ──► ("foo",2)
          ("hello",[1,1])  ──► reduce ──► ("hello",2)
          ("world",[1])    ──► reduce ──► ("world",1)
```

---

## How It Works

Input data is split into chunks → multiple workers run **map** in parallel → intermediate results are partitioned, sorted, and written to disk → workers run **reduce** in parallel → output files are produced.

```
Input
  └─► splitText() ──► InputSplits
                           └─► [Worker] map() ──► partition + sort ──► .dat files
                                                                            └─► [Worker] reduce() ──► output-part-N.txt
```

The **Master** coordinates everything: it assigns tasks to workers, detects failures via heartbeat timeouts, and merges counters from all workers into global totals.

---

## Project Structure

```
src/main/java/com/hsn/mapreduce/
├── api/
│   ├── Mapper.java          ← implement this: (key, value, ctx) → emit pairs
│   ├── Reducer.java         ← implement this: (key, [values], ctx) → emit pairs
│   └── Partitioner.java     ← optional: control which reducer gets which key
├── core/
│   ├── KeyValue.java        ← universal key-value pair (the data unit)
│   ├── InputSplit.java      ← a chunk of input assigned to one map task
│   ├── Context.java         ← output collector: ctx.write(key, value)
│   ├── Counter / Counters   ← named metrics, merged across workers
│   ├── TaskState.java       ← IDLE → IN_PROGRESS → COMPLETED
│   ├── MapTask.java         ← tracks state of one map task
│   ├── ReduceTask.java      ← tracks state of one reduce task
│   ├── Master.java          ← assigns tasks, handles fault tolerance
│   ├── Worker.java          ← runs map and reduce tasks in a thread
│   ├── Job.java             ← fluent builder to configure and launch a job
│   └── JobResult.java       ← output files + aggregated counters
└── example/
    └── WordCount.java       ← complete runnable example
```

---

## The Three Interfaces You Implement

### Mapper
```java
void map(K1 key, V1 value, Context<K2, V2> ctx)
```
Called once per input record. Emit zero or more pairs via `ctx.write(key, value)`.

### Reducer
```java
void reduce(K2 key, Iterable<V2> values, Context<K3, V3> ctx)
```
Called once per unique key with **all values for that key** collected across the whole dataset. The same interface doubles as the optional **combiner** (a local pre-aggregation step that runs before data is written to disk).

### Partitioner
```java
int getPartition(K key, int numPartitions)
```
Routes each key to a specific reduce task. Default: `hashCode % numPartitions`. Override only if you need custom routing.

---

## Word Count Example

```java
Job<Long, String, String, Integer, String, Integer> job = new Job<>("word-count");
//       └─────────────┘  └──────────────────────┘  └──────────────────────────┘
//         input type          intermediate type            output type
//      (lineNum → line)      (word → 1)                (word → count)

job.setInputSplits(Job.splitText(text, 4))
   .setNumWorkers(4)
   .setNumReduceTasks(2)
   .setMapper((lineNum, line, ctx) -> {
       for (String word : line.trim().split("\\s+"))
           if (!word.isEmpty()) ctx.write(word, 1);
   })
   .setCombiner((word, counts, ctx) -> {          // optional — reduces disk I/O
       int sum = 0; for (int c : counts) sum += c;
       ctx.write(word, sum);
   })
   .setReducer((word, counts, ctx) -> {
       int sum = 0; for (int c : counts) sum += c;
       ctx.write(word, sum);
   });

JobResult result = job.run();
result.counters().print();
```

---

## Fault Tolerance

Each worker pings `master.heartbeat(workerId)` every **500ms**. A background thread checks for failures every second — if a worker hasn't heartbeat'd within `taskTimeoutMs` (default: 5s), its task is reset to `IDLE` and reassigned to another worker.

---

## Running

```bash
# Run the word count example
mvn compile exec:java -Dexec.mainClass="com.hsn.mapreduce.example.WordCount"

# Run tests
mvn test
```

---

## Configuration

| Setter | Default | Description |
|---|---|---|
| `setInputSplits(splits)` | required | Input data chunks |
| `setMapper(mapper)` | required | Map function |
| `setReducer(reducer)` | required | Reduce function |
| `setCombiner(combiner)` | `null` | Local pre-aggregation (must be associative & commutative) |
| `setPartitioner(p)` | `hashCode % N` | Key routing to reducers |
| `setNumWorkers(n)` | `4` | Parallel worker threads |
| `setNumReduceTasks(n)` | `2` | Number of reducers = number of output files |
| `setTaskTimeoutMs(ms)` | `5000` | Timeout before a stalled task is reassigned |
