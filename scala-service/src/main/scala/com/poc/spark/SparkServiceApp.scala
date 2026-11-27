package com.poc.spark

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.Executors

/**
 * Scala Spark service (port 9090).
 *
 *   POST /spark/jobs    <- called by the Java service: {"jobId":"..","jobDir":".."}
 *   GET  /spark/health  <- simple health check
 *
 * After every Spark step it calls the Java service back (see StatusReporter).
 * Uses the JDK's built-in HTTP server, so no web framework is needed.
 */
object SparkServiceApp {

  private val log = LoggerFactory.getLogger(getClass)

  def main(args: Array[String]): Unit = {
    val port           = sys.env.getOrElse("SPARK_SERVICE_PORT", "9090").toInt
    val javaServiceUrl = sys.env.getOrElse("JAVA_SERVICE_URL", "http://localhost:8080")


    val spark = SparkSession.builder()
      .appName("asset-spark-service")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
      .config("spark.hadoop.dfs.client.use.datanode.hostname", "true")
      .config("spark.local.dir", sys.env.getOrElse("SPARK_LOCAL_DIR", System.getProperty("user.home") + "/spark-temp"))  // <-- new
      .getOrCreate()

    val pipeline = new AssetPipeline(spark, new StatusReporter(javaServiceUrl))

    // Jobs run one at a time on this background thread, so the HTTP request returns immediately.
    val worker = Executors.newSingleThreadExecutor()

    val server = HttpServer.create(new InetSocketAddress(port), 0)

    server.createContext("/spark/health", (ex: HttpExchange) => respond(ex, 200, """{"status":"UP"}"""))

    server.createContext("/spark/jobs", (ex: HttpExchange) => {
      if (ex.getRequestMethod != "POST") {
        respond(ex, 405, """{"error":"use POST"}""")
      } else {
        val body = new String(ex.getRequestBody.readAllBytes(), UTF_8)
        (jsonField(body, "jobId"), jsonField(body, "jobDir")) match {
          case (Some(jobId), Some(jobDir)) =>
            log.info(s"Accepted job $jobId")
            worker.execute(() => pipeline.run(jobId, jobDir))
            respond(ex, 202, s"""{"jobId":"$jobId","message":"accepted"}""")
          case _ =>
            respond(ex, 400, """{"error":"jobId and jobDir are required"}""")
        }
      }
    })

    server.start()
    log.info(s"Scala Spark service running on http://localhost:$port  (Spark UI: http://localhost:4040)")
  }

  private def respond(ex: HttpExchange, status: Int, json: String): Unit = {
    val bytes = json.getBytes(UTF_8)
    ex.getResponseHeaders.add("Content-Type", "application/json")
    ex.sendResponseHeaders(status, bytes.length.toLong)
    val out = ex.getResponseBody
    try out.write(bytes) finally out.close()
  }

  /** Reads "name":"value" from a flat JSON body (keeps the POC free of JSON libraries). */
  private def jsonField(json: String, name: String): Option[String] =
    s""""$name"\\s*:\\s*"([^"]*)"""".r.findFirstMatchIn(json).map(_.group(1))
}
