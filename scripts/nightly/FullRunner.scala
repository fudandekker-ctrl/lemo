import org.apache.spark.sql.SparkSession
import com.fasterxml.jackson.databind.ObjectMapper
import java.nio.file.{Files, Paths, StandardCopyOption}
import java.nio.charset.StandardCharsets
import java.util.concurrent.{Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.JavaConverters._

object FullRunner {
  def write(path: String, data: String): Unit = {
    val tmp = Paths.get(path + ".tmp")
    Files.write(tmp, data.getBytes(StandardCharsets.UTF_8))
    Files.move(tmp, Paths.get(path), StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE)
  }
  def main(args: Array[String]): Unit = {
    val root = args(0)
    val out = root + "/spark-results"
    val mapper = new ObjectMapper()
    val config = mapper.readTree(Files.readAllBytes(Paths.get(root, "run.json")))
    val parquetPrefix = config.path("spark_parquet_prefix").asText("")
    val queryTimeout = config.path("query_timeout_seconds").asLong(300L)
    val spark = SparkSession.builder.appName("lemo-nightly-" + config.get("run_id").asText()).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val timer = Executors.newSingleThreadScheduledExecutor()
    try {
      val tables = config.get("manifest").get("tables").elements()
      while (tables.hasNext) {
        val table = tables.next()
        val fields = table.get("fields").elements()
        val ddl = scala.collection.mutable.ArrayBuffer[String]()
        while (fields.hasNext) {
          val field = fields.next()
          val kind = field.get("type").asText() match { case "VARCHAR" => "STRING"; case other => other }
          ddl += ("`" + field.get("name").asText() + "` " + kind)
        }
        val name = table.get("name").asText()
        val paths = if (parquetPrefix.isEmpty) Seq(root + "/dataset/" + name) else {
          table.get("files").elements().asScala.map(file => parquetPrefix + file.get("file").asText()).toVector
        }
        spark.read.schema(ddl.mkString(", ")).parquet(paths: _*).createOrReplaceTempView(name)
      }
      val readyDeadline = System.currentTimeMillis() + 120000
      while (spark.sparkContext.getExecutorMemoryStatus.size < 3 && System.currentTimeMillis() < readyDeadline) Thread.sleep(200)
      require(spark.sparkContext.getExecutorMemoryStatus.size >= 3, "two executors not ready")
      write(root + "/spark.ready", spark.sparkContext.applicationId)
      for (round <- 0 until 4) {
        while (!Files.exists(Paths.get(root, "turn-spark-" + round))) Thread.sleep(250)
        for (q <- 1 to 99) {
          val name = "q" + q + "-r" + round
          val sql = new String(Files.readAllBytes(Paths.get(root, "dataset/queries/q%02d.sql".format(q))), StandardCharsets.UTF_8)
          spark.sparkContext.setJobGroup(name, name, true)
          val timedOut = new AtomicBoolean(false)
          val cancel = timer.schedule(new Runnable { def run(): Unit = { timedOut.set(true); spark.sparkContext.cancelJobGroup(name) } }, queryTimeout, TimeUnit.SECONDS)
          val epoch = System.currentTimeMillis()
          val start = System.nanoTime()
          try {
            val frame = spark.sql(sql)
            val rows = frame.collect()
            val elapsed = (System.nanoTime() - start).toDouble / 1e9
            cancel.cancel(false)
            write(out + "/" + name + "-actual.json", mapper.writeValueAsString(rows.map(r => (0 until r.length).map(i => if (r.isNullAt(i)) null else r.get(i).toString).toArray)))
            write(out + "/" + name + "-schema.json", frame.schema.json)
            write(out + "/" + name + "-timing.json", s"""{"query":$q,"round":$round,"status":"succeeded","seconds":$elapsed,"begin_ms":$epoch,"rows":${rows.length},"spark_version":"${spark.version}","errors":[]}""")
          } catch { case error: Exception =>
            val elapsed = (System.nanoTime() - start).toDouble / 1e9
            val status = if (timedOut.get()) "timeout" else "failed"
            val errors = mapper.writeValueAsString(Array(error.toString.take(12000)))
            write(out + "/" + name + "-timing.json", s"""{"query":$q,"round":$round,"status":"$status","seconds":$elapsed,"begin_ms":$epoch,"rows":0,"errors":$errors}""")
          } finally { cancel.cancel(false); spark.sparkContext.clearJobGroup() }
          val settleDeadline = System.currentTimeMillis() + 60000
          while (spark.sparkContext.statusTracker.getExecutorInfos.map(_.numRunningTasks).sum > 0 && System.currentTimeMillis() < settleDeadline) Thread.sleep(200)
          require(spark.sparkContext.statusTracker.getExecutorInfos.map(_.numRunningTasks).sum == 0, "tasks did not settle")
        }
        write(root + "/spark-round" + round + ".done", "complete")
      }
    } catch { case error: Throwable => write(root + "/harness-error", error.toString); throw error }
    finally { timer.shutdownNow(); spark.stop() }
  }
}
