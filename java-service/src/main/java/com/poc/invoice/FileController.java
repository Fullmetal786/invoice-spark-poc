package com.poc.invoice;

import org.springframework.core.io.InputStreamResource;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.io.InputStream;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@RestController
public class FileController {

    /** Spark output folders that can be downloaded with GET /api/jobs/{jobId}/outputs/{name} */
    private static final Map<String, String> OUTPUTS = Map.of(
            "rejected", "01_validated/rejected",
            "transformed", "02_transformed/assets_csv",
            "reconciliation", "03_reconciliation/checks",
            "counterparty-summary", "03_reconciliation/counterparty_summary");

    private static final MediaType XLSX =
            MediaType.parseMediaType("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet");

    private final HdfsService hdfs;
    private final JobStore jobs;
    private final SparkClient sparkClient;

    public FileController(HdfsService hdfs, JobStore jobs, SparkClient sparkClient) {
        this.hdfs = hdfs;
        this.jobs = jobs;
        this.sparkClient = sparkClient;
    }

    /** Postman: POST /api/files/upload  (form-data, key = file, type = File) */
    @PostMapping("/api/files/upload")
    public ResponseEntity<Map<String, String>> upload(@RequestParam("file") MultipartFile file) throws IOException {
        String name = file.getOriginalFilename();
        if (file.isEmpty() || name == null || !name.toLowerCase().endsWith(".csv")) {
            return ResponseEntity.badRequest().body(Map.of("error", "Please upload a non-empty .csv file"));
        }

        String jobId = "job-" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))
                + "-" + UUID.randomUUID().toString().substring(0, 4);
        String jobDir = hdfs.jobDir(jobId);
        String inputPath = jobDir + "/00_input/input.csv";

        // 1. Save the uploaded file into HDFS
        try (InputStream in = file.getInputStream()) {
            hdfs.write(inputPath, in);
        }
        JobStatus job = jobs.create(jobId, name);
        job.addEvent("UPLOADED", "DONE", "Stored in HDFS: " + inputPath);

        // 2. Ask the Scala Spark service to process it (it runs in the background)
        try {
            sparkClient.startJob(jobId, jobDir);
        } catch (Exception e) {
            job.addEvent("VALIDATION", "FAILED", "Could not reach Scala service: " + e.getMessage());
        }

        return ResponseEntity.accepted().body(Map.of(
                "jobId", jobId,
                "status", job.getStatus(),
                "statusUrl", "/api/jobs/" + jobId,
                "reportUrl", "/api/reports/" + jobId));
    }

    /** Postman: GET /api/reports/{jobId}  -> use "Send and Download" */
    @GetMapping("/api/reports/{jobId}")
    public ResponseEntity<?> downloadReport(@PathVariable String jobId) throws IOException {
        String path = hdfs.jobDir(jobId) + "/04_report/asset_report.xlsx";
        if (hdfs.exists(path)) {
            return fileResponse(hdfs.open(path), "asset_report_" + jobId + ".xlsx", XLSX);
        }
        JobStatus job = jobs.get(jobId);
        if (job == null) {
            return ResponseEntity.status(404).body(Map.of("error", "Unknown jobId " + jobId));
        }
        return ResponseEntity.status(409).body(Map.of(
                "error", "Report not ready yet",
                "status", job.getStatus(),
                "currentStage", job.getCurrentStage()));
    }

    /** Download the input or any intermediate Spark output as CSV. */
    @GetMapping("/api/jobs/{jobId}/outputs/{name}")
    public ResponseEntity<?> downloadOutput(@PathVariable String jobId, @PathVariable String name) throws IOException {
        String jobDir = hdfs.jobDir(jobId);
        Optional<String> path;
        if ("input".equals(name)) {
            String input = jobDir + "/00_input/input.csv";
            path = hdfs.exists(input) ? Optional.of(input) : Optional.empty();
        } else if (OUTPUTS.containsKey(name)) {
            path = hdfs.findPartFile(jobDir + "/" + OUTPUTS.get(name));
        } else {
            return ResponseEntity.badRequest().body(Map.of(
                    "error", "Unknown output. Use one of: input, " + String.join(", ", OUTPUTS.keySet())));
        }
        if (path.isEmpty()) {
            return ResponseEntity.status(404).body(Map.of("error", "Output not available (yet) or empty"));
        }
        return fileResponse(hdfs.open(path.get()), jobId + "_" + name + ".csv", MediaType.parseMediaType("text/csv"));
    }

    private ResponseEntity<InputStreamResource> fileResponse(InputStream in, String fileName, MediaType type) {
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"" + fileName + "\"")
                .contentType(type)
                .body(new InputStreamResource(in));
    }
}
