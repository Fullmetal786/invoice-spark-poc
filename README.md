# Asset Spark POC (Java + Scala Spark + HDFS)

Upload an asset CSV from Postman. Spark processes it step by step (validate → transform → reconcile),
the UI shows which stage it is in, and you can download an Excel report.

## How it works

```
 Postman / UI
     |  POST /api/files/upload (CSV)
     v
+-----------------------+   1. POST /spark/jobs  (Java -> Scala)   +----------------------------+
|  java-service :8080   | ---------------------------------------> |  scala-service :9090       |
|  Spring Boot          |                                          |  Spark (local mode)        |
|  - upload/download    | <--------------------------------------- |  - step 1 validate         |
|  - job status + UI    |   2. POST /api/jobs/{id}/events          |  - step 2 transform        |
|  - Excel report       |      (Scala -> Java, after every step)   |  - step 3 reconcile        |
+-----------+-----------+                                          +-------------+--------------+
            |                                                                    |
            v                                HDFS                                v
   /poc/jobs/{jobId}/00_input/input.csv                       (Java)
                    /01_validated/valid (parquet), rejected (csv)            (Spark step 1)
                    /02_transformed/assets (parquet), assets_csv (csv)       (Spark step 2)
                    /03_reconciliation/checks, counterparty_summary (csv)    (Spark step 3)
                    /04_report/asset_report.xlsx                             (Java step 4)
```

**Stages in the UI:** Uploaded → 1. Validate → 2. Transform → 3. Reconcile → 4. Excel report → Done

## Input file

CSV with these headers (same as the Excel sheet). Header case and spaces don't matter.

```
Currency,Amount,Asset Date,Due Date,Asset ID,Asset Type,Classification,Ineligible flag,Counterparty Code
INR,25000,10-02-26,11-11-26,AST-10002,akerbpasst,Standard,No,C-101
```
Dates are day-month-year (`10-02-26` = 10 Feb 2026). `10-02-2026`, `10/02/2026` and `2026-02-10` also work.
From Excel, use **File → Save As → CSV**.

## What each step does

All Spark code is in `scala-service/src/main/scala/com/poc/spark/AssetPipeline.scala`.

### Step 1: Validate
1. **Column check:** headers are cleaned (`Ineligible flag` → `ineligible_flag`). If any required column is missing, the job stops with `FAILED: Missing required columns: ...`. Try `sample-data/assets_missing_columns.csv`.
2. **Row check:** each bad row gets the first rule it breaks:
   `MISSING_ASSET_ID`, `DUPLICATE_ASSET_ID`, `UNSUPPORTED_CURRENCY` (only INR/USD/EUR/GBP), `INVALID_AMOUNT`, `INVALID_ASSET_DATE`, `INVALID_DUE_DATE`, `DUE_DATE_BEFORE_ASSET_DATE`, `INVALID_INELIGIBLE_FLAG` (must be Yes/No), `MISSING_COUNTERPARTY_CODE`.
3. Valid rows are saved as Parquet with real types (decimal, date). Rejected rows are saved as CSV with `error_reason`.

### Step 2: Transform (reads the step 1 output)
| New column | Logic |
|---|---|
| `fx_rate`, `amount_inr` | Fixed POC rates: INR 1, USD 84.50, EUR 89.20, GBP 106.80 |
| `tenor_days`, `tenor_bucket` | Due date − asset date → 0-30 / 31-90 / 91-180 / 180+ days |
| `days_to_due`, `status` | Due date − today → OVERDUE / DUE_SOON (≤30 days) / ACTIVE |
| `eligibility`, `eligibility_reason` | INELIGIBLE if the flag = Yes or the classification is Restricted / High Risk |
| `eligible_amount_inr`, `ineligible_amount_inr` | Amount split by eligibility |

### Step 3: Reconcile (re-reads the outputs of all earlier steps)
Checks that no rows or money were lost or changed by mistake. Each check has expected, actual, difference and status (MATCHED if the difference is ≤ 1):
1. Input rows = valid + rejected rows
2. Valid rows = transformed rows
3. Amount per currency: validated = transformed
4. INR conversion per currency: amount × fx_rate = amount_inr
5. Eligible + ineligible = total amount_inr

It also builds a **counterparty summary** (asset count, total, eligible and ineligible INR, overdue count, exposure rank).

### Step 4: Excel report (Java)
Sheets: Overview, Reconciliation, Counterparty Summary, Transformed Assets, Rejected Records.

## Sample data

`sample-data/assets.csv` has 24 rows: **14 valid, 10 rejected**. The rejected rows are: missing ID, JPY currency, amount `abc`, negative amount, date `31-02-26`, due date before asset date, flag `Maybe`, missing counterparty, and a duplicate `AST-10023` (both rows).

## Run it

Prerequisites: JDK 17, Docker, and the hosts entry `127.0.0.1 datanode`.

```powershell
docker compose up -d                       # wait until http://localhost:9870 shows 1 live DataNode
.\gradlew.bat :scala-service:run           # window 1
.\gradlew.bat :java-service:bootRun        # window 2
```
Then open http://localhost:8080, or import `postman/asset-spark-poc.postman_collection.json` and re-select the file in request 1.

Stop with Ctrl+C in both windows, then `docker compose stop`. `down` deletes the HDFS data.

To run without HDFS: `.\gradlew.bat :java-service:bootRun --args="--poc.hdfs-uri=file:///C:/tmp/poc-hdfs"` (Spark on Windows then needs `winutils`).

## API (Java service, port 8080)

| Method | URL | |
|---|---|---|
| POST | `/api/files/upload` | form-data `file` → `jobId` |
| GET | `/api/jobs`, `/api/jobs/{jobId}` | job status + event log |
| GET | `/api/reports/{jobId}` | Excel report (Postman: Send and Download) |
| GET | `/api/jobs/{jobId}/outputs/{name}` | `input`, `rejected`, `transformed`, `reconciliation`, `counterparty-summary` |

## Troubleshooting

- **`Incompatible clusterIDs`** in the datanode log: run `docker compose down`, then `docker compose up -d`.
- **`addBlock` / `Connection refused ...:9866`**: the hosts entry `127.0.0.1 datanode` is missing. Restart Java after adding it.
- **Job stuck at Uploaded**: the Scala service is not running.
- **`Missing required columns`**: check the header row of your CSV (Excel → Save As → CSV).
