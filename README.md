# Student Academic Performance Analysis Using Apache Spark RDDs

## Project structure
```
build.sbt
project/build.properties
src/main/scala/StudentAnalysis.scala   (Student case class + all RDD operations)
data/students.csv                      (200 records, synthetic dataset)
README.md
```

## Requirements
Java 11 or 17, sbt 1.9+, Scala 2.12 (sbt downloads Scala + Spark 3.5.1 automatically).

## Run
```
sbt run                         # uses data/students.csv, local[4]
sbt "run data/students.csv --keep-ui"   # keeps Spark UI at localhost:4040 for 10 min (to see DAG)
```
Or package and submit to a cluster:
```
sbt package
spark-submit --class StudentAnalysis --master yarn target/scala-2.12/studentrddanalysis_2.12-1.0.jar data/students.csv
```

## Dataset
`data/students.csv`: columns StudentID, Name, Department, Semester, Marks. Synthetic data (200 students, 5 departments, semesters 1-8, marks 30-100) generated for this assignment; no external source.

## Task coverage
| Task | Where |
|---|---|
| 1 Student entity class | `case class Student` |
| 2 Create objects, convert to RDD | TASK 2 section (`sc.parallelize`) |
| 3 Display / filter >75 / dept count / average / highest | TASK 3a-3e |
| 4 Transformations vs actions | TASK 4 |
| 5 Lazy evaluation | TASK 5 (timing of definition vs action) |
| 6 DAG | TASK 6 (`toDebugString` + Spark UI) |
| 7 Distribution across cluster | TASK 7 + explanation below |

## 4. Transformations vs Actions
- **Transformations** (`filter`, `map`, `reduceByKey`, `mapValues`) build a new RDD from an existing one. They are lazy: no data is processed.
- **Actions** (`count`, `collect`, `reduce`) force Spark to run a job and return a result to the driver.
- Narrow transformations (`filter`, `map`) need data from one parent partition only. Wide ones (`reduceByKey`, `sortByKey`) need a shuffle.

## 5. Lazy evaluation
Spark only records the lineage when transformations are called. Execution starts at an action. Output of TASK 5 shows that defining four chained transformations takes almost no time, while `count()` takes noticeably longer because the work actually happens there. Benefits: Spark can pipeline narrow transformations in a single pass, avoid computing unused data, and recover lost partitions by replaying lineage.

## 6. DAG
Each action creates a job; Spark turns the lineage into a DAG of stages, split at shuffle boundaries. For the example pipeline `filter -> map -> reduceByKey -> sortByKey`:
- Stage 0: parallelize, filter, map (pipelined, narrow) ending with a shuffle write.
- Stage 1: reduceByKey (shuffle read + aggregate), shuffle write for sort.
- Stage 2: sortByKey result stage.
`toDebugString` prints this lineage; the Spark UI (port 4040, Jobs/Stages tab) shows the same graph visually.

## 7. Distribution across the cluster
1. The **driver** runs `main`, creates the SparkContext and builds the DAG.
2. The **DAGScheduler** splits it into stages; the **TaskScheduler** creates one task per partition.
3. The **cluster manager** (YARN / Standalone / Kubernetes; `local[*]` here) allocates **executors** on worker nodes.
4. Tasks are sent to executors, which process their partition in parallel, preferring nodes that hold the data (data locality).
5. Shuffles move data between executors between stages (e.g. all records of one department go to the same partition).
6. Results of actions are returned to the driver; failed tasks are re-run using lineage.
The TASK 7 output shows how the 200 records are split across 4 partitions and which thread processed each.
