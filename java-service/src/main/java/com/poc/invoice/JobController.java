package com.poc.invoice;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/jobs")
public class JobController {

    public record JobEventRequest(String stage, String state, String message) {}

    private final JobStore jobs;
    private final ReportService reportService;

    public JobController(JobStore jobs, ReportService reportService) {
        this.jobs = jobs;
        this.reportService = reportService;
    }

    @GetMapping
    public List<JobStatus> all() {
        return jobs.all();
    }

    @GetMapping("/{jobId}")
    public ResponseEntity<?> one(@PathVariable String jobId) {
        JobStatus job = jobs.get(jobId);
        return job == null
                ? ResponseEntity.status(404).body(Map.of("error", "Unknown jobId " + jobId))
                : ResponseEntity.ok(job);
    }

    /**
     * Scala -> Java REST callback. The Scala service calls this after each Spark step.
     * When the last Spark step (RECONCILIATION) is DONE, Java consumes Spark's output and builds the Excel report.
     */
    @PostMapping("/{jobId}/events")
    public ResponseEntity<?> event(@PathVariable String jobId, @RequestBody JobEventRequest req) {
        JobStatus job = jobs.get(jobId);
        if (job == null) {
            return ResponseEntity.status(404).body(Map.of("error", "Unknown jobId " + jobId));
        }
        job.addEvent(req.stage(), req.state(), req.message());

        if ("RECONCILIATION".equals(req.stage()) && "DONE".equals(req.state())) {
            reportService.generateAsync(jobId);
        }
        return ResponseEntity.ok(Map.of("received", true));
    }
}
