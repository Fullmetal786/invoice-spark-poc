package com.poc.invoice;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.poi.ss.usermodel.*;
import org.apache.poi.xssf.usermodel.XSSFWorkbook;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 */
@Service
public class ReportService {

    /** A CSV file read into memory: column names + rows. */
    record CsvData(List<String> headers, List<List<String>> rows) {
        static CsvData empty() { return new CsvData(List.of(), List.of()); }
    }

    /** Columns shown with #,##0.00 formatting */
    private static final Set<String> MONEY_COLUMNS = Set.of("expected", "actual", "difference");

    private static final Logger log = LoggerFactory.getLogger(ReportService.class);

    private final HdfsService hdfs;
    private final JobStore jobs;

    public ReportService(HdfsService hdfs, JobStore jobs) {
        this.hdfs = hdfs;
        this.jobs = jobs;
    }

    public void generateAsync(String jobId) {
        CompletableFuture.runAsync(() -> generate(jobId)); // don't block the Scala callback
    }

    void generate(String jobId) {
        JobStatus job = jobs.get(jobId);
        job.addEvent("REPORT", "STARTED", "Reading Spark outputs from HDFS and building Excel");
        try {
            String jobDir = hdfs.jobDir(jobId);
            CsvData checks       = readSparkCsv(jobDir + "/03_reconciliation/checks");
            CsvData counterparty = readSparkCsv(jobDir + "/03_reconciliation/counterparty_summary");
            CsvData transformed  = readSparkCsv(jobDir + "/02_transformed/assets_csv");
            CsvData rejected     = readSparkCsv(jobDir + "/01_validated/rejected");

            byte[] excel = buildWorkbook(job, checks, counterparty, transformed, rejected);

            String reportPath = jobDir + "/04_report/asset_report.xlsx";
            hdfs.write(reportPath, excel);
            job.addEvent("REPORT", "DONE", "Saved " + reportPath);
            job.addEvent("COMPLETED", "DONE", "Download: GET /api/reports/" + jobId);
        } catch (Exception e) {
            log.error("Report failed for {}", jobId, e);
            job.addEvent("REPORT", "FAILED", e.getMessage());
        }
    }

    private CsvData readSparkCsv(String sparkOutputDir) throws IOException {
        Optional<String> part = hdfs.findPartFile(sparkOutputDir);
        if (part.isEmpty()) {
            return CsvData.empty();
        }
        CSVFormat format = CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).build();
        try (Reader reader = new InputStreamReader(hdfs.open(part.get()), StandardCharsets.UTF_8);
             CSVParser parser = format.parse(reader)) {
            List<List<String>> rows = new ArrayList<>();
            for (CSVRecord record : parser) {
                rows.add(record.toList());
            }
            return new CsvData(parser.getHeaderNames(), rows);
        }
    }

    private byte[] buildWorkbook(JobStatus job, CsvData checks, CsvData counterparty,
                                 CsvData transformed, CsvData rejected) throws IOException {
        try (XSSFWorkbook wb = new XSSFWorkbook(); ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            Font bold = wb.createFont();
            bold.setBold(true);

            CellStyle header = wb.createCellStyle();
            header.setFont(bold);
            header.setFillForegroundColor(IndexedColors.GREY_25_PERCENT.getIndex());
            header.setFillPattern(FillPatternType.SOLID_FOREGROUND);

            CellStyle money = wb.createCellStyle();
            money.setDataFormat(wb.createDataFormat().getFormat("#,##0.00"));

            CellStyle label = wb.createCellStyle();
            label.setFont(bold);

            long matched = countWhere(checks, "status", "MATCHED");
            int totalChecks = checks.rows().size();

            // ---- Sheet 1: Overview ----
            Sheet overview = wb.createSheet("Overview");
            Object[][] lines = {
                    {"Asset Reconciliation Report", null},
                    {"Job ID", job.getJobId()},
                    {"Source file", job.getFileName()},
                    {"Generated at", LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))},
                    {null, null},
                    {"Assets processed", transformed.rows().size()},
                    {"Rejected records", rejected.rows().size()},
                    {"Total amount (INR)", sum(transformed, "amount_inr")},
                    {"Eligible amount (INR)", sum(transformed, "eligible_amount_inr")},
                    {"Ineligible amount (INR)", sum(transformed, "ineligible_amount_inr")},
                    {"Overdue assets", (int) countWhere(transformed, "status", "OVERDUE")},
                    {null, null},
                    {"Reconciliation checks matched", matched + " of " + totalChecks},
                    {"Reconciliation result", matched == totalChecks ? "ALL MATCHED" : "MISMATCH FOUND"},
            };
            for (int i = 0; i < lines.length; i++) {
                Row row = overview.createRow(i);
                if (lines[i][0] != null) {
                    Cell cell = row.createCell(0);
                    cell.setCellValue((String) lines[i][0]);
                    cell.setCellStyle(label);
                }
                Object value = lines[i][1];
                Cell cell = row.createCell(1);
                if (value instanceof Double d) {
                    cell.setCellValue(d);
                    cell.setCellStyle(money);
                } else if (value instanceof Integer n) {
                    cell.setCellValue(n);
                } else if (value != null) {
                    cell.setCellValue(value.toString());
                }
            }
            overview.autoSizeColumn(0);
            overview.autoSizeColumn(1);

            // ---- Other sheets: the Spark outputs as tables ----
            writeTable(wb, "Reconciliation", checks, header, money);
            writeTable(wb, "Counterparty Summary", counterparty, header, money);
            writeTable(wb, "Transformed Assets", transformed, header, money);
            writeTable(wb, "Rejected Records", rejected, header, money);

            wb.write(out);
            return out.toByteArray();
        }
    }

    private void writeTable(Workbook wb, String sheetName, CsvData data, CellStyle header, CellStyle money) {
        Sheet sheet = wb.createSheet(sheetName);
        if (data.headers().isEmpty()) {
            sheet.createRow(0).createCell(0).setCellValue("No records");
            return;
        }
        Row headerRow = sheet.createRow(0);
        for (int c = 0; c < data.headers().size(); c++) {
            Cell cell = headerRow.createCell(c);
            cell.setCellValue(data.headers().get(c));
            cell.setCellStyle(header);
        }
        for (int r = 0; r < data.rows().size(); r++) {
            Row row = sheet.createRow(r + 1);
            List<String> values = data.rows().get(r);
            for (int c = 0; c < values.size(); c++) {
                String value = values.get(c);
                String column = data.headers().get(c);
                Cell cell = row.createCell(c);
                Double number = toNumber(value);
                if (number != null && !column.endsWith("_id") && !column.endsWith("_code")) {
                    cell.setCellValue(number);
                    if (column.contains("amount") || MONEY_COLUMNS.contains(column)) {
                        cell.setCellStyle(money);
                    }
                } else {
                    cell.setCellValue(value == null ? "" : value);
                }
            }
        }
        sheet.createFreezePane(0, 1);
        for (int c = 0; c < data.headers().size(); c++) {
            sheet.autoSizeColumn(c);
        }
    }

    private static double sum(CsvData data, String column) {
        int idx = data.headers().indexOf(column);
        if (idx < 0) return 0;
        double total = 0;
        for (List<String> row : data.rows()) {
            Double n = toNumber(row.get(idx));
            if (n != null) total += n;
        }
        return total;
    }

    private static long countWhere(CsvData data, String column, String value) {
        int idx = data.headers().indexOf(column);
        if (idx < 0) return 0;
        return data.rows().stream().filter(row -> value.equals(row.get(idx))).count();
    }

    private static Double toNumber(String value) {
        if (value == null || value.isBlank()) return null;
        try {
            return Double.valueOf(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
