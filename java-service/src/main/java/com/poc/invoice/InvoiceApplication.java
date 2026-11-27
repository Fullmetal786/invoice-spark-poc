package com.poc.invoice;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Java service (port 8080).
 *  - Postman uploads an asset CSV here
 *  - Stores it in HDFS and asks the Scala Spark service (REST) to process it
 *  - Receives progress updates from the Scala service (REST callback)
 *  - Reads Spark's final output from HDFS and builds an Excel report
 *  - Lets Postman / the UI download the report and intermediate files
 *  - Serves the monitoring UI at http://localhost:8080
 */
@SpringBootApplication
public class InvoiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(InvoiceApplication.class, args);
    }
}
