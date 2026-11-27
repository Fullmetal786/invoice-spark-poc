package com.poc.invoice;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Status of one uploaded file. Stages in order:
 * UPLOADED -> VALIDATION -> TRANSFORMATION -> RECONCILIATION -> REPORT -> COMPLETED
 * (VALIDATION, TRANSFORMATION, RECONCILIATION are reported by the Scala service)
 */
public class JobStatus {

    public record JobEvent(String stage, String state, String message, String time) {}

    private final String jobId;
    private final String fileName;
    private final Instant createdAt = Instant.now();
    private volatile String currentStage = "UPLOADED";
    private volatile String status = "IN_PROGRESS"; // IN_PROGRESS | COMPLETED | FAILED
    private final List<JobEvent> events = new CopyOnWriteArrayList<>();

    public JobStatus(String jobId, String fileName) {
        this.jobId = jobId;
        this.fileName = fileName;
    }

    /** state = STARTED | DONE | FAILED */
    public void addEvent(String stage, String state, String message) {
        events.add(new JobEvent(stage, state, message, Instant.now().toString()));
        currentStage = stage;
        if ("FAILED".equals(state)) {
            status = "FAILED";
        } else if ("COMPLETED".equals(stage)) {
            status = "COMPLETED";
        }
    }

    public String getJobId() { return jobId; }
    public String getFileName() { return fileName; }
    public String getCreatedAt() { return createdAt.toString(); }
    public String getCurrentStage() { return currentStage; }
    public String getStatus() { return status; }
    public List<JobEvent> getEvents() { return events; }

    Instant createdAtInstant() { return createdAt; }
}
