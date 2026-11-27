package com.poc.invoice;

import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** In-memory job registry (kept simple for the POC; it is lost when the Java service restarts). */
@Component
public class JobStore {

    private final Map<String, JobStatus> jobs = new ConcurrentHashMap<>();

    public JobStatus create(String jobId, String fileName) {
        JobStatus job = new JobStatus(jobId, fileName);
        jobs.put(jobId, job);
        return job;
    }

    public JobStatus get(String jobId) {
        return jobs.get(jobId);
    }

    public List<JobStatus> all() {
        return jobs.values().stream()
                .sorted(Comparator.comparing(JobStatus::createdAtInstant).reversed())
                .toList();
    }
}
