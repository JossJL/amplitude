# Amplitude Data Extraction Pipeline (EU Residency)

A Python script designed to systematically extract historical event data from the Amplitude Export API. This pipeline is tailored specifically for the Amplitude EU Data Center, utilizing day-by-day chunking to avoid payload size constraints.

## Table of Contents

- [Design Considerations & Constraints](#design-considerations--constraints)
- [Prerequisites](#prerequisites)
- [Setup](#setup)
- [Environment Configuration](#environment-configuration)
- [Running the script](#running-the-script-and-configuration)
- [Output Structure](#output-structure)
- [Error Handling & Resilience](#error-handling--resilience)

---

## Design Considerations & Constraints

When extracting data from Amplitude at scale, several platform limitations must be accounted for natively in the architecture:

1. **EU Data Residency:** The project uses the dedicated European endpoint (`https://analytics.eu.amplitude.com`) instead of the standard US base URL.
2. **4GB Volume Limit (HTTP 400):** Amplitude enforces a strict 4GB limit per API request. To mitigate this without risking job failure, this pipeline automatically chunks requests into **24-hour intervals** (`T00` to `T23`).
3. **2-Hour Ingestion Delay Buffer:** Event data takes up to 2 hours to become fully extractable via the Export API after ingestion. To prevent missing data points or partial data sets, the pipeline executes backwards starting from **yesterday** (`today - 1 day`), ensuring clean, complete data captures.
4. **Compressed Payload Resolution:** The API returns a binary zipped archive (`.zip`) containing compressed daily/hourly non-blocking JSON Lines (NDJSON). This script handles decompression entirely in-memory (`io.BytesIO`) to optimize processing time and eliminate redundant disk write/read cycles.

---

## Prerequisites

- **Python 3.8+** installed.
- **Amplitude Project Credentials:** You must possess both an **API Key** and a **Secret Key** for your specific Amplitude project (found under _Settings > Projects > [Project Name]_).

---

## Setup

1. **Create directory using GitHub desktop or in the command line with Git**
2. **Set up a clean virtual environment (optional but recommended)**

```bash
python3 -m venv venv
   source venv/bin/activate  # On Windows use: venv\Scripts\activate
```

3. **Install required external packages**

```bash
pip install requests python-dotenv
```

## Environment Configuration

Securely store your Amplitude credentials inside an environment configuration file. Create a file named .env in the root directory of your project:

```bash
#Amplitude API Credentials (Keep secret, do not commit to Git)
AMP_API_KEY=your_alphanumeric_api_key_here
AMP_SECRET_KEY=your_alphanumeric_secret_key_here
```

## Running the script and configuration

By default, the script pulls the last 3 days of data (starting from yesterday). To change this, you can alter the days_to_pull variable to reflect the days of data you wish to extract.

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
│   └── YYYY-MM-DD_HHMMSS.log   # Timestamped run logs
│
└── extract_amplitude.py
```

## Diagram

========================================================================================
AMPLITUDE DATA EXTRACTION & S3 PIPELINE
========================================================================================

    [ PHASE 1: SYSTEM INITIATION ]
    +---------------------------------------------------------------+
    |                       EXECUTION TRIGGER                       |
    |  • Starts script run. Automatically targets Yesterday (UTC)   |
    |  • Loops dynamically through execution window (e.g., 3 Days)  |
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
    |   GOLD STANDARD COMPRESSED  |     |   LOCAL RAW TEXT CONVERSION |
    |  • Keeps files as .json.gz  |     |  • Loops through file list  |
    |  • Low bandwidth overhead   |     |  • Decompresses via gzip    |
    |  • Ready for cloud scale    |     |  • Generates raw text .json |
    |                             |     |  • Purges .json.gz variants |
    +-----------------------------+     +-----------------------------+
