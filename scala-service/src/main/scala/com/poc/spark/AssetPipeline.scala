package com.poc.spark

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.slf4j.LoggerFactory

/**
 * Step-by-step processing of an asset file. Each step READS the previous step's output
 * from HDFS and WRITES its own output to HDFS:
 *
 *   00_input/input.csv                       (uploaded by Java)
 *     -> Step 1 VALIDATION     -> 01_validated/valid                    (parquet)
 *                                 01_validated/rejected                 (csv)
 *     -> Step 2 TRANSFORMATION -> 02_transformed/assets                 (parquet, for step 3)
 *                                 02_transformed/assets_csv             (csv, for people / Java)
 *     -> Step 3 RECONCILIATION -> 03_reconciliation/checks              (csv)
 *                                 03_reconciliation/counterparty_summary (csv)
 *
 * Step 4 (Excel report) is done by the Java service, which consumes these outputs.
 */
class AssetPipeline(spark: SparkSession, reporter: StatusReporter) {

  private val log = LoggerFactory.getLogger(getClass)

  /** Columns the input file MUST have (after cleaning the header: "Ineligible flag" -> "ineligible_flag") */
  private val RequiredColumns = Seq(
    "currency", "amount", "asset_date", "due_date", "asset_id",
    "asset_type", "classification", "ineligible_flag", "counterparty_code")

  private val RejectedColumns = RequiredColumns :+ "error_reason"

  def run(jobId: String, jobDir: String): Unit = {
    var stage = "VALIDATION"
    try {
      reporter.report(jobId, stage, "STARTED", "Checking required columns and validating records")
      val (validCount, rejectedCount) = step1Validate(jobDir)
      reporter.report(jobId, stage, "DONE", s"All required columns present. $validCount valid, $rejectedCount rejected")

      stage = "TRANSFORMATION"
      reporter.report(jobId, stage, "STARTED", "Converting to INR, calculating tenor, due status and eligibility")
      val transformedCount = step2Transform(jobDir)
      reporter.report(jobId, stage, "DONE", s"$transformedCount assets transformed")

      stage = "RECONCILIATION"
      reporter.report(jobId, stage, "STARTED", "Comparing row counts and amounts across all steps")
      val (matched, mismatched) = step3Reconcile(jobDir)
      reporter.report(jobId, stage, "DONE", s"$matched checks matched, $mismatched mismatched")
    } catch {
      case e: Exception =>
        log.error(s"Job $jobId failed in stage $stage", e)
        reporter.report(jobId, stage, "FAILED", e.getMessage)
    }
  }

  // ---------------------------------------------------------------------------
  // STEP 1: column check + row validation
  // ---------------------------------------------------------------------------
  private def step1Validate(jobDir: String): (Long, Long) = {
    val raw = spark.read
      .option("header", "true")            // first line = column names
      .csv(s"$jobDir/00_input/input.csv")  // every column is read as a String

    // 1a. Clean the header names so SQL is easy: "Asset Date" -> "asset_date"
    val input = raw.toDF(raw.columns.map(cleanColumnName): _*)

    // 1b. Column check: if a required column is missing, stop the whole job here
    val missing = RequiredColumns.filterNot(c => input.columns.contains(c))
    if (missing.nonEmpty) {
      throw new IllegalArgumentException(
        s"Missing required columns: ${missing.mkString(", ")}. Columns found in file: ${raw.columns.mkString(", ")}")
    }
    input.createOrReplaceTempView("raw_assets")

    // 1c. Row check. The inner query prepares helper columns (duplicate count, parsed amount and dates).
    //     CASE WHEN gives each bad row the FIRST rule it breaks (NULL = row is valid).
    val checked = spark.sql(
      s"""
        |SELECT r.*,
        |  CASE
        |    WHEN asset_id IS NULL OR trim(asset_id) = ''                                  THEN 'MISSING_ASSET_ID'
        |    WHEN dup_count > 1                                                              THEN 'DUPLICATE_ASSET_ID'
        |    WHEN currency IS NULL OR upper(trim(currency)) NOT IN ('INR','USD','EUR','GBP') THEN 'UNSUPPORTED_CURRENCY'
        |    WHEN amount_value IS NULL OR amount_value <= 0                                  THEN 'INVALID_AMOUNT'
        |    WHEN asset_dt IS NULL                                                           THEN 'INVALID_ASSET_DATE'
        |    WHEN due_dt IS NULL                                                             THEN 'INVALID_DUE_DATE'
        |    WHEN due_dt < asset_dt                                                          THEN 'DUE_DATE_BEFORE_ASSET_DATE'
        |    WHEN ineligible_flag IS NULL OR upper(trim(ineligible_flag)) NOT IN ('YES','NO') THEN 'INVALID_INELIGIBLE_FLAG'
        |    WHEN counterparty_code IS NULL OR trim(counterparty_code) = ''                  THEN 'MISSING_COUNTERPARTY_CODE'
        |    ELSE NULL
        |  END AS error_reason
        |FROM (
        |  SELECT *,
        |    COUNT(*) OVER (PARTITION BY asset_id)                  AS dup_count,
        |    CAST(regexp_replace(amount, ',', '') AS DECIMAL(20,2)) AS amount_value,
        |    ${parseDate("asset_date")}                             AS asset_dt,
        |    ${parseDate("due_date")}                               AS due_dt
        |  FROM raw_assets
        |) r
        |""".stripMargin)
    checked.cache() // used twice below (valid + rejected)
    checked.createOrReplaceTempView("checked_assets")

    // Valid rows get clean values and real data types (decimal, date)
    val valid = spark.sql(
      """
        |SELECT trim(asset_id)                  AS asset_id,
        |       trim(asset_type)                AS asset_type,
        |       trim(classification)            AS classification,
        |       trim(counterparty_code)         AS counterparty_code,
        |       upper(trim(currency))           AS currency,
        |       amount_value                    AS amount,
        |       asset_dt                        AS asset_date,
        |       due_dt                          AS due_date,
        |       initcap(trim(ineligible_flag))  AS ineligible_flag
        |FROM checked_assets
        |WHERE error_reason IS NULL
        |""".stripMargin)

    // Rejected rows keep the ORIGINAL text values, plus the reason
    val rejected = spark.sql(
      s"SELECT ${RejectedColumns.mkString(", ")} FROM checked_assets WHERE error_reason IS NOT NULL")

    valid.write.mode("overwrite").parquet(s"$jobDir/01_validated/valid")
    writeCsv(rejected, s"$jobDir/01_validated/rejected")

    val counts = (valid.count(), rejected.count())
    checked.unpersist()
    counts
  }

  // ---------------------------------------------------------------------------
  // STEP 2: input = step 1 output. Transform / derive new columns (no joins)
  // ---------------------------------------------------------------------------
  private def step2Transform(jobDir: String): Long = {
    spark.read.parquet(s"$jobDir/01_validated/valid").createOrReplaceTempView("valid_assets")

    // Read from the inside out:
    //   level 1 (with_rate): pick the FX rate for each currency (fixed POC rates)
    //   level 2 (t)        : INR amount, tenor, days to due, eligibility
    //   level 3 (outer)    : buckets and amounts that use level 2 columns
    val transformed = spark.sql(
      """
        |SELECT t.*,
        |  CASE WHEN eligibility = 'ELIGIBLE'   THEN amount_inr ELSE CAST(0 AS DECIMAL(20,2)) END AS eligible_amount_inr,
        |  CASE WHEN eligibility = 'INELIGIBLE' THEN amount_inr ELSE CAST(0 AS DECIMAL(20,2)) END AS ineligible_amount_inr,
        |  CASE
        |    WHEN tenor_days <= 30  THEN '0-30 days'
        |    WHEN tenor_days <= 90  THEN '31-90 days'
        |    WHEN tenor_days <= 180 THEN '91-180 days'
        |    ELSE '180+ days'
        |  END AS tenor_bucket,
        |  CASE
        |    WHEN days_to_due < 0   THEN 'OVERDUE'
        |    WHEN days_to_due <= 30 THEN 'DUE_SOON'
        |    ELSE 'ACTIVE'
        |  END AS status
        |FROM (
        |  SELECT asset_id, asset_type, classification, counterparty_code,
        |         currency, amount, fx_rate,
        |         CAST(ROUND(amount * fx_rate, 2) AS DECIMAL(20,2)) AS amount_inr,
        |         asset_date, due_date,
        |         datediff(due_date, asset_date)     AS tenor_days,
        |         datediff(due_date, current_date()) AS days_to_due,
        |         ineligible_flag,
        |         CASE
        |           WHEN ineligible_flag = 'Yes'                              THEN 'INELIGIBLE'
        |           WHEN lower(classification) IN ('restricted', 'high risk') THEN 'INELIGIBLE'
        |           ELSE 'ELIGIBLE'
        |         END AS eligibility,
        |         CASE
        |           WHEN ineligible_flag = 'Yes'                              THEN 'Ineligible flag = Yes'
        |           WHEN lower(classification) IN ('restricted', 'high risk') THEN concat('Classification = ', classification)
        |           ELSE ''
        |         END AS eligibility_reason
        |  FROM (
        |    SELECT *,
        |      CAST(CASE currency
        |             WHEN 'INR' THEN 1.0
        |             WHEN 'USD' THEN 84.50
        |             WHEN 'EUR' THEN 89.20
        |             WHEN 'GBP' THEN 106.80
        |           END AS DECIMAL(10,4)) AS fx_rate
        |    FROM valid_assets
        |  ) with_rate
        |) t
        |""".stripMargin)

    // Parquet for the next Spark step, CSV for people and for the Java report
    transformed.write.mode("overwrite").parquet(s"$jobDir/02_transformed/assets")
    writeCsv(spark.read.parquet(s"$jobDir/02_transformed/assets"), s"$jobDir/02_transformed/assets_csv")

    spark.read.parquet(s"$jobDir/02_transformed/assets").count()
  }

  // ---------------------------------------------------------------------------
  // STEP 3: reconciliation. Re-read the outputs of ALL previous steps and check
  //         that no rows or money were lost or changed by mistake on the way.
  // ---------------------------------------------------------------------------
  private def step3Reconcile(jobDir: String): (Long, Long) = {
    spark.read.option("header", "true").csv(s"$jobDir/00_input/input.csv").createOrReplaceTempView("raw_input")
    spark.read.parquet(s"$jobDir/01_validated/valid").createOrReplaceTempView("valid_assets")
    spark.read
      .option("header", "true")
      .schema(StructType(RejectedColumns.map(StructField(_, StringType)))) // schema given, so an empty file is OK
      .csv(s"$jobDir/01_validated/rejected")
      .createOrReplaceTempView("rejected_assets")
    spark.read.parquet(s"$jobDir/02_transformed/assets").createOrReplaceTempView("transformed_assets")

    // Each check = expected value vs actual value. Difference within 1 = MATCHED.
    val checks = spark.sql(
      """
        |WITH counts AS (
        |  SELECT (SELECT COUNT(*) FROM raw_input)          AS input_rows,
        |         (SELECT COUNT(*) FROM valid_assets)       AS valid_rows,
        |         (SELECT COUNT(*) FROM rejected_assets)    AS rejected_rows,
        |         (SELECT COUNT(*) FROM transformed_assets) AS transformed_rows
        |),
        |valid_by_ccy AS (
        |  SELECT currency, SUM(amount) AS amount
        |  FROM valid_assets GROUP BY currency
        |),
        |transformed_by_ccy AS (
        |  SELECT currency, SUM(amount) AS amount, SUM(amount_inr) AS amount_inr, MAX(fx_rate) AS fx_rate
        |  FROM transformed_assets GROUP BY currency
        |),
        |checks AS (
        |  SELECT 1 AS check_no, 'Row count: input rows = valid + rejected' AS check_name,
        |         CAST(input_rows AS DECIMAL(20,2))                 AS expected,
        |         CAST(valid_rows + rejected_rows AS DECIMAL(20,2)) AS actual
        |  FROM counts
        |  UNION ALL
        |  SELECT 2, 'Row count: valid rows = transformed rows',
        |         CAST(valid_rows AS DECIMAL(20,2)), CAST(transformed_rows AS DECIMAL(20,2))
        |  FROM counts
        |  UNION ALL
        |  SELECT 3, concat('Amount ', COALESCE(v.currency, t.currency), ': validated = transformed'),
        |         CAST(COALESCE(v.amount, 0) AS DECIMAL(20,2)), CAST(COALESCE(t.amount, 0) AS DECIMAL(20,2))
        |  FROM valid_by_ccy v
        |  FULL OUTER JOIN transformed_by_ccy t ON v.currency = t.currency
        |  UNION ALL
        |  SELECT 4, concat('INR conversion ', currency, ': amount x fx_rate = amount_inr'),
        |         CAST(amount * fx_rate AS DECIMAL(20,2)), CAST(amount_inr AS DECIMAL(20,2))
        |  FROM transformed_by_ccy
        |  UNION ALL
        |  SELECT 5, 'Eligible + ineligible = total amount_inr',
        |         CAST(COALESCE(SUM(amount_inr), 0) AS DECIMAL(20,2)),
        |         CAST(COALESCE(SUM(eligible_amount_inr) + SUM(ineligible_amount_inr), 0) AS DECIMAL(20,2))
        |  FROM transformed_assets
        |)
        |SELECT check_no, check_name, expected, actual,
        |       actual - expected AS difference,
        |       CASE WHEN abs(actual - expected) <= 1 THEN 'MATCHED' ELSE 'MISMATCH' END AS status
        |FROM checks
        |ORDER BY check_no, check_name
        |""".stripMargin)

    // Exposure per counterparty: GROUP BY + RANK() window function
    val counterpartySummary = spark.sql(
      """
        |SELECT counterparty_code, asset_count, total_amount_inr, eligible_amount_inr,
        |       ineligible_amount_inr, overdue_assets,
        |       RANK() OVER (ORDER BY total_amount_inr DESC) AS exposure_rank
        |FROM (
        |  SELECT counterparty_code,
        |         COUNT(*)                                          AS asset_count,
        |         CAST(SUM(amount_inr)            AS DECIMAL(20,2)) AS total_amount_inr,
        |         CAST(SUM(eligible_amount_inr)   AS DECIMAL(20,2)) AS eligible_amount_inr,
        |         CAST(SUM(ineligible_amount_inr) AS DECIMAL(20,2)) AS ineligible_amount_inr,
        |         SUM(CASE WHEN status = 'OVERDUE' THEN 1 ELSE 0 END) AS overdue_assets
        |  FROM transformed_assets
        |  GROUP BY counterparty_code
        |) c
        |ORDER BY exposure_rank
        |""".stripMargin)

    checks.cache()
    writeCsv(checks, s"$jobDir/03_reconciliation/checks")
    writeCsv(counterpartySummary, s"$jobDir/03_reconciliation/counterparty_summary")

    val matched    = checks.filter("status = 'MATCHED'").count()
    val mismatched = checks.filter("status = 'MISMATCH'").count()
    checks.unpersist()
    (matched, mismatched)
  }

  // ---------------------------------------------------------------------------
  // helpers
  // ---------------------------------------------------------------------------

  /** "Ineligible flag" -> "ineligible_flag", "Counterparty Code" -> "counterparty_code" */
  private def cleanColumnName(name: String): String =
    name.replace("﻿", "")          // Excel "CSV UTF-8" adds an invisible BOM to the first header
      .trim.toLowerCase
      .replaceAll("[^a-z0-9]+", "_")
      .replaceAll("^_+|_+$", "")

  /**
   * SQL expression that tries several date formats and returns NULL if none match.
   * "10-02-26" = 10 Feb 2026 (day-month-year, as Excel shows it in India).
   * Two-digit-year formats are tried first on purpose.
   */
  private def parseDate(column: String): String =
    Seq("d-M-yy", "d-M-yyyy", "d/M/yy", "d/M/yyyy", "yyyy-MM-dd")
      .map(format => s"to_date(trim($column), '$format')")
      .mkString("COALESCE(", ", ", ")")

  /** coalesce(1) = one output file, easy to download and to read from Java. */
  private def writeCsv(df: org.apache.spark.sql.DataFrame, path: String): Unit =
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(path)
}
