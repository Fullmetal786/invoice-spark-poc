package com.poc.invoice;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.Map;

/** Java -> Scala REST call: "please process this job". */
@Component
public class SparkClient {

    private final RestClient rest;

    public SparkClient(@Value("${poc.scala-service-url}") String scalaServiceUrl) {
        this.rest = RestClient.create(scalaServiceUrl);
    }

    public void startJob(String jobId, String jobDir) {
        rest.post()
                .uri("/spark/jobs")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("jobId", jobId, "jobDir", jobDir))
                .retrieve()
                .toBodilessEntity();
    }
}
