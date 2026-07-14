# Amplitude Data Extraction Pipeline (EU Residency)

A Python script designed to systematically extract historical event data from the Amplitude Export API. This pipeline is tailored specifically for the Amplitude EU Data Center, utilizing day-by-day chunking to avoid payload size constraints.

## Table of Contents

- [Design Considerations & Constraints](#design-considerations--constraints)
- [Prerequisites](#prerequisites)
- [Setup](#setup)
- [Environment Configuration](#environment-configuration)
- [Running the script](#running-the-script-and-configuration)
- [Output Structure](#output-structure)

---

## Design Considerations & Constraints

When extracting data from Amplitude at scale, several platform limitations must be accounted for natively in the architecture:

1. **EU Data Residency:** The project uses the dedicated European endpoint (`https://analytics.eu.amplitude.com`) instead of the standard US base URL.
2. **4GB Volume Limit (HTTP 400):** Amplitude enforces a strict 4GB limit per API request. To mitigate this without risking job failure, this pipeline automatically chunks requests into **24-hour intervals** (`T00` to `T23`).
3. **Target-Side Existence Check (Idempotency):** The script checks AWS S3 for existing files before uploading. If a file is already present (a "delta check"), it skips the upload. This allows the pipeline to be safely re-run without duplicating data.
4. **Precision Date Windowing:** Instead of a simple "days to pull" loop, the pipeline uses explicit `start_date` and `end_date` parameters, ensuring surgical precision for historical backfills or specific time-window retries.
5. **Compressed Payload Resolution:** The API returns a binary zipped archive (`.zip`) containing compressed daily/hourly non-blocking JSON Lines (NDJSON). This script handles decompression entirely in-memory (`io.BytesIO`) to optimize processing time and eliminate redundant disk write/read cycles.

---

## Prerequisites

- **Python 3.8+** installed.
- **Amplitude Project Credentials:** You must possess both an **API Key** and a **Secret Key** for your specific Amplitude project (found under _Settings > Projects > [Project Name]_).
- **AWS Credentials:** An IAM User with **Programmatic Access** and permissions to use `s3:PutObject` and `s3:ListBucket` (or `s3:HeadObject`) on your target bucket.

---

## Setup

1. **Create directory using GitHub desktop or in the command line with Git**
2. **Set up a clean virtual environment (optional but recommended)**

```bash
python3 -m venv venv
   source venv/bin/activate  # On Windows use: venv\Scripts\activate
```

3. **Install required external packages from requirements.txt**

```bash
pip install -r requirements.txt
```

## Environment Configuration

Securely store your Amplitude and AWS credentials inside an environment configuration file. Create a file named .env in the root directory of your project:

```bash
# Amplitude API Credentials (Keep secret, do not commit to Git)
AMP_API_KEY=your_alphanumeric_api_key_here
AMP_SECRET_KEY=your_alphanumeric_secret_key_here

# AWS Credentials
AWS_ACCESS_KEY=your_aws_access_key
AWS_SECRET_KEY=your_aws_secret_key
AWS_BUCKET_NAME=your_target_s3_bucket_name
```

## Running the script and configuration

The pipeline is split into a modular architecture: etl_functions.py handles the heavy lifting, while main.py acts as the orchestrator.

To run the pipeline, execute the orchestrator from your terminal:

```bash
python amplitude_extract_load.py
```

**Configuration**
To change the target dates or pipeline behavior (like keeping files zipped or deleting local files post-upload), open amplitude_extract_load.py and modify the arguments passed to the functions in the execution block at the bottom of the script:

## Output Structure

```plaintext
your_project_folder/
│
├── data/
│   ├── YYYYMMDD/               # Date Partition Folder (e.g., 20260708)
│   │   ├── ProjectID_2026-07-08_00#1.json.gz   # Hourly compressed block
│   │   ├── ProjectID_2026-07-08_01#1.json.gz
│   │   └── ...
│   └── YYYYMMDD/               # Prior Historical Target Day
│
├── logs/
│   └── amplitude_pipeline_YYYY-MM-DD_HHMMSS.log   # Timestamped run logs
│
├── etl_functions.py            # Core extraction and load logic
├── main.py                     # Orchestrator script to trigger the pipeline
└── .env                        # Hidden credentials file
```

## Diagram


```
    [ PHASE 1: SYSTEM INITIATION ]
+---------------------------------------------------------------+
|                       EXECUTION TRIGGER                       |
|  • Starts script run via main.py                              |
|  • Loops dynamically through start_date and end_date          |
+-------------------------------|-------------------------------+
                                |
                                v
[ PHASE 2: INGESTION HANDSHAKE ]
+---------------------------------------------------------------+
|                  AMPLITUDE API REQUEST (EU)                   |
|  • Destination: https://analytics.eu.amplitude.com            |
|  • Auth: HTTP Basic Auth using .env variables                 |
|  • Query Windows: Chunked explicitly into day payloads        |
|    (start_period = YYYYMMDDT00  -->  end_period = YYYYMMDDT23)|
+-------------------------------|-------------------------------+
                                |
                                v
[ PHASE 3: VOLATILE STORAGE HANDLING ]
+---------------------------------------------------------------+
|                   IN-MEMORY BINARY STREAM                     |
|  • Downloads binary .zip file directly into RAM (stream=True) |
|  • Wrapped in io.BytesIO() to mimic a disk file in memory     |
|  • Eliminates slow and cluttered local temporary zip writes   |
+-------------------------------|-------------------------------+
                                |
                                v
[ PHASE 4: PATH EXTRACTION & FLATTENING ]
+---------------------------------------------------------------+
|                 ZIPFILE MEMBER INTERCEPTION                   |
|  • Iterates through zip members one-by-one                    |
|  • Applies os.path.basename() to intercept inner paths        |
|  • REMOVES the nested random Project ID Folder Step!          |
|  • Unpacks target hourly files directly into root location:   |
|    └─ data/YYYYMMDD/[hourly_blocks].json.gz                   |
+-------------------------------|-------------------------------+
                                |
                                v
                  [ PROCESSING TOGGLE WINDOW ]
                                |
              +-----------------+-----------------+
              | (unzip = False)                   | (unzip = True)
              v                                   v
+-----------------------------+     +-----------------------------+
|  GOLD STANDARD COMPRESSED   |     |   LOCAL RAW TEXT CONVERSION |
|  • Keeps files as .json.gz  |     |  • Loops through file list  |
|  • Low bandwidth overhead   |     |  • Decompresses via gzip    |
|  • Ready for cloud scale    |     |  • Generates raw text .json |
|                             |     |  • Purges .json.gz variants |
+-----------------------------+     +-----------------------------+
                                |
                                v
[ PHASE 5: IDEMPOTENT AWS S3 UPLOAD ]
+---------------------------------------------------------------+
|                    TARGET-SIDE DELTA CHECK                    |
|  • Connects to AWS via boto3                                  |
|  • Checks head_object for existing files (HTTP 404 handler)   |
|  • SKIPS upload if file is already present in S3 bucket       |
|  • UPLOADS missing files and optionally cleans local storage  |
+---------------------------------------------------------------+
```