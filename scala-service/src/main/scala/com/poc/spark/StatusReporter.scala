package com.poc.spark

import org.slf4j.LoggerFactory

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}

/** Scala -> Java REST call: tells the Java service which stage a job is in. */
class StatusReporter(javaServiceUrl: String) {

  private val log    = LoggerFactory.getLogger(getClass)
  private val client = HttpClient.newHttpClient()

  /** state = STARTED | DONE | FAILED */
  def report(jobId: String, stage: String, state: String, message: String): Unit = {
    log.info(s"[$jobId] $stage $state - $message")
    val json = s"""{"stage":"$stage","state":"$state","message":"${escape(message)}"}"""
    val request = HttpRequest.newBuilder(URI.create(s"$javaServiceUrl/api/jobs/$jobId/events"))
      .header("Content-Type", "application/json")
      .POST(HttpRequest.BodyPublishers.ofString(json))
      .build()
    try {
      client.send(request, HttpResponse.BodyHandlers.discarding())
    } catch {
      case e: Exception => log.warn(s"Could not send status to Java service: ${e.getMessage}")
    }
  }

  private def escape(s: String): String =
    Option(s).getOrElse("")
      .take(500)
      .replace("\\", "\\\\")
      .replace("\"", "\\\"")
      .replace("\n", " ")
      .replace("\r", " ")
      .replace("\t", " ")
}
