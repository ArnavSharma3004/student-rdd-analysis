import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.rdd.RDD
import scala.io.Source

// Task 1: Entity class
case class Student(studentId: Int, name: String, department: String, semester: Int, marks: Double)

object StudentAnalysis {

  def header(t: String): Unit = println("\n" + "=" * 70 + "\n" + t + "\n" + "=" * 70)

  def main(args: Array[String]): Unit = {
    val path = if (args.nonEmpty) args(0) else "data/students.csv"
    val keepUi = args.contains("--keep-ui")

    val conf = new SparkConf().setAppName("Student Academic Performance Analysis")
    if (!conf.contains("spark.master")) conf.setMaster("local[4]")
    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    // ---------- Task 2: create Student objects and convert collection to RDD ----------
    header("TASK 2: Create Student objects -> RDD")
    val src = Source.fromFile(path)
    val students: Seq[Student] = try {
      src.getLines().drop(1).filter(_.trim.nonEmpty).map { l =>
        val c = l.split(",").map(_.trim)
        Student(c(0).toInt, c(1), c(2), c(3).toInt, c(4).toDouble)
      }.toList
    } finally src.close()
    println(s"Created ${students.size} Student objects in a local Scala collection")

    val studentsRDD: RDD[Student] = sc.parallelize(students, numSlices = 4)
    println(s"Converted to RDD with ${studentsRDD.getNumPartitions} partitions")

    // ---------- Task 3: RDD operations ----------
    header("TASK 3a: Display all student records")
    studentsRDD.collect().foreach(println)

    header("TASK 3b: Students who scored more than 75 marks")
    val toppers = studentsRDD.filter(_.marks > 75)
    toppers.collect().foreach(println)
    println(s"Count: ${toppers.count()}")

    header("TASK 3c: Number of students in each department")
    studentsRDD.map(s => (s.department, 1)).reduceByKey(_ + _)
      .sortByKey().collect().foreach { case (d, n) => println(f"$d%-20s $n") }

    header("TASK 3d: Average marks of students")
    val (sum, cnt) = studentsRDD.map(s => (s.marks, 1L)).reduce((a, b) => (a._1 + b._1, a._2 + b._2))
    println(f"Overall average marks = ${sum / cnt}%.2f")
    println("Average marks per department:")
    studentsRDD.map(s => (s.department, (s.marks, 1)))
      .reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2))
      .mapValues { case (m, n) => m / n }
      .sortByKey().collect().foreach { case (d, a) => println(f"  $d%-20s $a%.2f") }

    header("TASK 3e: Student with the highest marks")
    val best = studentsRDD.reduce((a, b) => if (a.marks >= b.marks) a else b)
    println(s"Top student: $best")

    // ---------- Task 4: Transformations vs Actions ----------
    header("TASK 4: Transformations vs Actions")
    println("Transformations (lazy, return a new RDD): map, filter, reduceByKey, mapValues")
    println("Actions (trigger execution, return a value to driver): count, collect, reduce, take")
    val t = studentsRDD.filter(_.marks > 60).map(s => (s.department, s.marks))
    println(s"'t' is only a recipe, type = ${t.getClass.getSimpleName} (nothing computed yet)")
    println(s"Action count() now runs the job -> ${t.count()} records")

    // ---------- Task 5: Lazy evaluation ----------
    header("TASK 5: Lazy evaluation")
    var t0 = System.nanoTime()
    val chain = studentsRDD
      .filter(_.marks > 50)
      .map(s => s.copy(marks = s.marks + 5))   // grace marks
      .filter(_.department == "Computer Science")
      .map(s => (s.name, s.marks))
    println(f"Defining 4 chained transformations took ${(System.nanoTime() - t0) / 1e6}%.2f ms (no work done)")
    t0 = System.nanoTime()
    val n = chain.count()
    println(f"Action count() = $n took ${(System.nanoTime() - t0) / 1e6}%.2f ms (work happens here)")

    // ---------- Task 6: DAG / lineage ----------
    header("TASK 6: DAG / lineage (toDebugString)")
    val dagRDD = studentsRDD.filter(_.marks > 50)
      .map(s => (s.department, s.marks))
      .reduceByKey(_ + _)          // shuffle -> stage boundary
      .sortByKey()                 // another shuffle
    println(dagRDD.toDebugString)
    dagRDD.collect()
    println("\nIndentation changes / '+-' in the lineage mark shuffle (stage) boundaries.")
    println("Open the Spark UI (http://localhost:4040) -> Jobs -> DAG Visualization.")

    // ---------- Task 7: Distribution ----------
    header("TASK 7: How processing is distributed (partitions -> tasks)")
    studentsRDD.mapPartitionsWithIndex { (idx, it) =>
      Iterator((idx, it.size, Thread.currentThread().getName))
    }.collect().foreach { case (i, n, th) =>
      println(s"Partition $i holds $n students, processed by thread/executor task '$th'")
    }

    if (keepUi) {
      println("\nSpark UI at http://localhost:4040 - press Ctrl+C to stop")
      Thread.sleep(10 * 60 * 1000)
    }
    sc.stop()
  }
}
