package com.poc.invoice;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.Optional;

/** Small wrapper around the Hadoop FileSystem API (works with hdfs:// and file://). */
@Service
public class HdfsService {

    private final FileSystem fs;
    private final String rootPath; // e.g. hdfs://localhost:8020/poc

    public HdfsService(@Value("${poc.hdfs-uri}") String hdfsUri,
                       @Value("${poc.base-dir}") String baseDir) throws IOException {
        Configuration conf = new Configuration();
        conf.set("fs.defaultFS", hdfsUri);
        conf.set("dfs.client.use.datanode.hostname", "true"); // needed for HDFS running in Docker
        conf.set("dfs.replication", "1");
        conf.set("ipc.client.connect.max.retries", "2");       // fail fast if HDFS is down
        this.fs = FileSystem.get(URI.create(hdfsUri), conf);
        this.rootPath = hdfsUri.replaceAll("/+$", "") + baseDir;
    }

    /** Every upload gets its own folder: /poc/jobs/{jobId} */
    public String jobDir(String jobId) {
        return rootPath + "/jobs/" + jobId;
    }

    public void write(String path, InputStream in) throws IOException {
        try (FSDataOutputStream out = fs.create(new Path(path), true)) {
            in.transferTo(out);
        }
    }

    public void write(String path, byte[] data) throws IOException {
        write(path, new ByteArrayInputStream(data));
    }

    public boolean exists(String path) throws IOException {
        return fs.exists(new Path(path));
    }

    public InputStream open(String path) throws IOException {
        return fs.open(new Path(path));
    }

    /**
     * Spark writes a FOLDER, e.g. vendor_summary/part-00000-xxxx.csv (+ _SUCCESS).
     * Because Spark used coalesce(1), there is exactly one part file. Find it.
     */
    public Optional<String> findPartFile(String dir) throws IOException {
        Path folder = new Path(dir);
        if (!fs.exists(folder)) {
            return Optional.empty();
        }
        for (FileStatus status : fs.listStatus(folder)) {
            String name = status.getPath().getName();
            if (status.isFile() && name.startsWith("part-") && status.getLen() > 0) {
                return Optional.of(status.getPath().toString());
            }
        }
        return Optional.empty();
    }
}
