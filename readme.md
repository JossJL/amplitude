# Amplitude Data Extraction & Medallion Pipeline (EU Residency)

A containerised Python ETL pipeline that extracts historical event data from the **Amplitude Export API (EU Data Center)**, uploads compressed hourly partitions idempotently to **AWS S3**, and models the raw JSON payloads into a **Snowflake Dynamic Tables** star schema (Bronze → Silver).

## Table of Contents

- [Design Considerations & Constraints](#design-considerations--constraints)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Setup & Environment Configuration](#setup--environment-configuration)
- [Running Locally](#running-locally)
- [Docker & Kestra Orchestration](#docker--kestra-orchestration)
- [Snowflake Bronze → Silver Modeling](#snowflake-bronze--silver-modeling)
- [Architecture Diagram](#architecture-diagram)

---

## Design Considerations & Constraints

1. **EU Data Residency:** Targets the European Amplitude endpoint (`https://analytics.eu.amplitude.com/api/2/export`) instead of the US base URL.
2. **4 GB Volume Limit (HTTP 400):** Automatically chunks requests into **24-hour intervals** (`T00` to `T23`) to avoid payload-size failures.
3. **Target-Side Existence Check (Idempotency):** Before uploading, `utils/s3_check.py` compares local partitions against existing S3 objects so re-runs skip already-loaded files and prevent duplication.
4. **Precision Date Windowing:** Accepts explicit `start_date` and `end_date` arguments for deterministic backfills and targeted retries.
5. **In-Memory Archive Handling:** Streams `.zip` payloads into RAM via `io.BytesIO` and flattens nested archive folders directly into date-partitioned output directories (`data/YYYYMMDD/`).

---

## Project Structure

```text
amplitude/
├── main.py                      # Pipeline orchestrator (extract -> S3 delta check -> upload)
├── utils/
│   ├── extract.py               # Amplitude EU Export API chunked extraction & unzipping
│   ├── s3_check.py              # Target-side S3 existence / delta check (idempotency)
│   ├── load.py                  # Boto3 S3 upload and optional local cleanup
│   └── helpers.py               # Timestamped file & console logging setup
├── docker/
│   ├── dockerfile               # Python 3.12-slim container image for orchestrated runs
│   ├── builddocker.sh           # Helper script to build the amplitude:1.0 Docker image
│   └── encode_env.sh            # Base64-encodes .env entries for Kestra SECRET_* variables
├── snowflake/
│   └── transform.sql            # Snowflake Dynamic Tables (Silver layer), procedures & task
├── json/
│   ├── example.json             # Annotated sample Amplitude event payload schema
│   └── user_properties.json     # Sample user_properties JSON structure
├── .env.example                 # Template environment configuration
├── requirements.txt             # Pinned Python dependencies
└── readme.md
```

---

## Prerequisites

- **Python 3.12+** (or Docker)
- **Amplitude Project Credentials:** API Key and Secret Key for your Amplitude project (`Settings > Projects > [Project Name]`).
- **AWS Credentials:** An IAM user/role with `s3:PutObject`, `s3:ListBucket`, and `s3:HeadObject` permissions on your target S3 bucket.
- **Snowflake** *(optional)* for executing `snowflake/transform.sql`.

---

## Setup & Environment Configuration

1. Clone the repository and create a virtual environment:

   ```bash
   git clone https://github.com/JossJL/amplitude.git
   cd amplitude
   python3 -m venv venv
   source venv/bin/activate  # Windows: venv\Scripts\activate
   ```

2. Install dependencies:

   ```bash
   pip install -r requirements.txt
   ```

3. Copy `.env.example` to `.env` and fill in your credentials (never commit `.env`):

   ```bash
   cp .env.example .env
   ```

   ```ini
   AMP_API_KEY=your_amplitude_api_key
   AMP_SECRET_KEY=your_amplitude_secret_key
   AWS_ACCESS_KEY=your_aws_access_key
   AWS_SECRET_KEY=your_aws_secret_key
   AWS_BUCKET_NAME=your_target_s3_bucket_name
   ```

---

## Running Locally

Execute the orchestrator from the repository root:

```bash
python main.py
```

By default, `main.py`:
1. Configures timestamped logging under `logs/`.
2. Calls `amplitude_api_extract()` in `utils/extract.py` for the configured `start_date` and `end_date` window (`unzip=True` to decompress `.json.gz` into raw `.json`, or `False` to keep compressed).
3. Runs `compare_to_bucket()` in `utils/s3_check.py` to filter out files already present in S3.
4. Calls `load_to_aws()` in `utils/load.py` to upload pending files and optionally delete local copies (`delete_data=True`).

### Output Layout (runtime, Git-ignored)

```text
data/
└── YYYYMMDD/
    └── <ProjectID>_YYYY-MM-DD_HH#1.json(.gz)
logs/
└── amplitude_pipeline_YYYY-MM-DD_HHMMSS.log
```

---

## Docker & Kestra Orchestration

The `docker/` directory packages the pipeline for scheduled orchestration (such as **Kestra**):

```bash
cd docker
./builddocker.sh
```

`docker/encode_env.sh` converts a local `.env2` file into Base64-encoded `SECRET_*` entries suitable for Kestra secret configuration (`.env2` and `.env_encoded` are Git-ignored).

---

## Snowflake Bronze → Silver Modeling

`snowflake/transform.sql` builds a dimensional **Silver layer** on top of a raw `amplitude_bronze` VARIANT table using **Snowflake Dynamic Tables**:

- **`amplitude_base_dt`** — Unnests JSON fields, generates collision-resistant MD5 surrogate keys (`record_id`, `unique_session_id`, `location_id`, `device_lookup_id`, `user_id`, `page_id`, `device_key_id`), and deduplicates retries via `QUALIFY ROW_NUMBER()`.
- **Dimensions:** `session`, `users`, `geography`, `devices`, `device_lookup`, `pages`, `user_properties`.
- **Fact:** `events` (retaining `event_properties` as a degenerate dimension plus pipeline metadata `extract_date` and `load_time`).
- **Operations:** Stored procedures to `suspend_dynamic_tables()`, `resume_dynamic_tables()`, and `refresh_dynamic_tables()`, plus a daily CRON task (`schedule_daily_dt_refresh`).

> **Note:** Replace `ANALYTICS_WH` in `snowflake/transform.sql` with your target Snowflake warehouse name before running.

---

## Architecture Diagram

```text
    [ PHASE 1: SYSTEM INITIATION ]
+---------------------------------------------------------------+
|                 EXECUTION TRIGGER (main.py)                   |
|  • Loads credentials from .env (or Docker / Kestra secrets)   |
|  • Loops dynamically through start_date and end_date          |
+-------------------------------|-------------------------------+
                                |
                                v
[ PHASE 2: INGESTION HANDSHAKE ]
+---------------------------------------------------------------+
|               AMPLITUDE API REQUEST (EU)                      |
|  • Endpoint: https://analytics.eu.amplitude.com/api/2/export  |
|  • Auth: HTTP Basic Auth via AMP_API_KEY / AMP_SECRET_KEY     |
|  • Query Windows: 24-hour chunks (YYYYMMDDT00 -> YYYYMMDDT23) |
+-------------------------------|-------------------------------+
                                |
                                v
[ PHASE 3: IN-MEMORY BINARY STREAM ]
+---------------------------------------------------------------+
|                   VOLATILE STORAGE HANDLING                   |
|  • Streams .zip payload directly into RAM via io.BytesIO()    |
|  • Flattens nested project-ID paths via os.path.basename()    |
|  • Writes hourly blocks to data/YYYYMMDD/                     |
+-------------------------------|-------------------------------+
                                |
                                v
[ PHASE 4: IDEMPOTENT AWS S3 LOAD ]
+---------------------------------------------------------------+
|         utils/s3_check.py  ->  utils/load.py                  |
|  • Checks target S3 bucket for existing files (delta check)   |
|  • Skips already-uploaded files; uploads missing partitions   |
|  • Optionally cleans local data directory post-upload         |
+-------------------------------|-------------------------------+
                                |
                                v
[ PHASE 5: SNOWFLAKE MEDALLION MODELING ]
+---------------------------------------------------------------+
|                  snowflake/transform.sql                      |
|  • amplitude_bronze -> amplitude_base_dt (MD5 keys & dedupe)  |
|  • Incremental Dynamic Tables (events + dim tables)           |
|  • Stored procedures & scheduled refresh task                 |
+---------------------------------------------------------------+
```
