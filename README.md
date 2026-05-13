# Spark SQL — Elasticsearch Reader

Export data from an Elasticsearch index to partitioned CSV files using PySpark. Two connectors are provided: the Elasticsearch-Hadoop connector and the official Elastic SQL JDBC driver.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Scripts](#scripts)
  - [spark_elastic_reader.py](#spark_elastic_readerpy)
  - [spark_elastic_reader_jdbc.py](#spark_elastic_reader_jdbcpy)
- [Output Structure](#output-structure)
- [CSV Columns](#csv-columns)
- [Configuration](#configuration)
- [Prerequisites](#prerequisites)
- [Steps to Run](#steps-to-run)
  - [Option A — ES-Hadoop Connector](#option-a--es-hadoop-connector)
  - [Option B — JDBC Connector (recommended)](#option-b--jdbc-connector-recommended)
- [Spark Cluster UI](#spark-cluster-ui)
- [Troubleshooting](#troubleshooting)

---

## Overview

This project reads log data from an Elasticsearch index and exports it to CSV files partitioned by date and hour. It is designed to handle large indices (tens of millions of documents) without exhausting Spark memory or triggering Elasticsearch scroll timeouts.

Two read strategies are available:

| Strategy           | Script                         | Connector                            | Best For                      |
| ------------------ | ------------------------------ | ------------------------------------ | ----------------------------- |
| ES-Hadoop          | `spark_elastic_reader.py`      | `elasticsearch-spark-30_2.12:8.13.4` | Full snapshot, no time bounds |
| JDBC (recommended) | `spark_elastic_reader_jdbc.py` | `x-pack-sql-jdbc-8.15.4.jar`         | Daily/hourly bounded exports  |

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      Docker Compose                         │
│                                                             │
│  ┌──────────────┐   spark://spark-master:7077               │
│  │ spark-master │◄──────────────────────────────────┐       │
│  │  :8080 UI    │                                   │       │
│  │  :7077 RPC   │                                   │       │
│  └──────────────┘                                   │       │
│                                                     │       │
│  ┌──────────────┐                                   │       │
│  │ spark-worker │──────────────────────────────────►│       │
│  └──────────────┘                                   │       │
│                                                     │       │
│  ┌─────────────────────┐    ┌──────────────────────┐│       │
│  │   spark-submit      │    │  spark-submit-jdbc   ││       │
│  │   (ES-Hadoop)       │    │  (JDBC)              ││       │
│  │   local[*]          │    │  local[1]            ││       │
│  │   :4040 UI          │    │  :4041 UI            ││       │
│  └──────────┬──────────┘    └──────────┬───────────┘│       │
│             │                          │             │       │
└─────────────┼──────────────────────────┼─────────────┘       │
              │                          │
              ▼                          ▼
     ┌─────────────────────────────────────────┐
     │         Elasticsearch (HTTPS :443)       │
     │         Index: cos-api                   │
     └─────────────────────────────────────────┘
              │                          │
              ▼                          ▼
     ./output/output_csv/        ./output/output_csv/
     part-XXXX.csv               YYYY-MM-DD/h00/ … h23/
```

The `spark-submit` and `spark-submit-jdbc` containers run in `local[*]` / `local[1]` mode — they start their own embedded Spark context and submit the job directly, without requiring the master/worker cluster. The `spark-master` and `spark-worker` services are present for standalone cluster mode if needed.

---

## Scripts

### spark_elastic_reader.py

Reads the entire index using the **Elasticsearch-Hadoop** connector. The connector opens a scroll context per shard and parallelises reads across Spark partitions.

**Key behaviour:**

- Reads all documents in the index in a single pass.
- Flattens nested `StructType`, `ArrayType`, and `MapType` columns to JSON strings so the output is valid CSV.
- Repartitions the DataFrame so each output file holds `~100 000` rows (147 part files for a 14.6M-row index).
- Writes all part files in parallel to `./output/output_csv/`.

**Connector settings:**

| Option                | Value  | Purpose                                                    |
| --------------------- | ------ | ---------------------------------------------------------- |
| `es.nodes.wan.only`   | `true` | Connects to the endpoint URL directly (required for cloud) |
| `es.net.ssl`          | `true` | Enables HTTPS                                              |
| `es.scroll.size`      | `1000` | Documents per scroll batch                                 |
| `es.http.timeout`     | `60s`  | Per-request HTTP timeout                                   |
| `es.http.retries`     | `3`    | Retry count on transient errors                            |
| `es.scroll.keepalive` | `10m`  | Scroll context TTL on the ES cluster                       |

---

### spark_elastic_reader_jdbc.py

Reads the index using the **Elastic SQL JDBC driver** with time-bounded `SELECT` queries. This is the recommended approach for large indices because it:

- Never opens a full scroll context — ES SQL uses cursor-based pagination.
- Splits the export range into **daily** windows, and automatically into **hourly** sub-windows when a day exceeds `HOURLY_SPLIT_THRESHOLD` (50 000 rows).
- Writes each hourly slice immediately after fetching, so only one hour of data lives in Spark memory at a time.
- Retries each day up to `MAX_RETRIES` (3) times with a `RETRY_DELAY_SECS` (60 s) back-off.
- Writes a structured summary log to `./output/export_summary.log`.

**Query shape per hourly slice:**

```sql
SELECT * FROM "cos-api"
WHERE "@timestamp" >= '2026-05-03T00:00:00Z'
  AND "@timestamp" <  '2026-05-03T01:00:00Z'
```

**Hourly split decision:**

1. If `ALWAYS_HOURLY_SPLIT=true`, skip the probe and always write hour-by-hour.
2. Otherwise, run a lightweight probe (`SELECT 1 … LIMIT 50001`). If the probe returns ≥ 50 000 rows the day is split into hourly slices; otherwise the whole day is written in one query.

**JDBC settings:**

| Option            | Value        | Purpose                                           |
| ----------------- | ------------ | ------------------------------------------------- |
| `fetchsize`       | `5000`       | Rows per cursor page (ES SQL pagination)          |
| `queryTimeout`    | `3600`       | Spark waits up to 1 hour per JDBC operation       |
| `connect.timeout` | `600000 ms`  | TCP connect timeout (prevents AWS NLB idle drops) |
| `network.timeout` | `3600000 ms` | Socket read timeout                               |

---

## Output Structure

```
output/
├── export_summary.log          # Per-day status, row counts, and elapsed time
└── output_csv/
    └── 2026-05-03/             # One folder per date (JDBC) or flat files (ES-Hadoop)
        ├── h00/
        │   ├── _SUCCESS
        │   └── part-00000-*.csv
        ├── h01/
        │   └── part-00000-*.csv
        └── …
            └── h23/
```

Each hourly folder contains exactly **one CSV part file** (`coalesce(1)`) with a header row.

---

## CSV Columns

The exported CSV contains the following 29 columns from the `cos-api` index:

| #   | Column                        | Description                           |
| --- | ----------------------------- | ------------------------------------- |
| 1   | `@timestamp`                  | Event timestamp (UTC)                 |
| 2   | `agent.name`                  | Elastic agent name                    |
| 3   | `data_stream.dataset`         | Data stream dataset                   |
| 4   | `data_stream.namespace`       | Data stream namespace                 |
| 5   | `data_stream.type`            | Data stream type                      |
| 6   | `exceptionData`               | Raw exception payload                 |
| 7   | `exceptions.Message`          | Exception message                     |
| 8   | `exceptions.StackTraceString` | Full stack trace                      |
| 9   | `fields.0`                    | First structured log field            |
| 10  | `fields.SourceContext`        | Log source context                    |
| 11  | `id`                          | Document ID                           |
| 12  | `insertedAt`                  | Insertion timestamp                   |
| 13  | `message`                     | Log message                           |
| 14  | `messageTemplate`             | Serilog/NLog message template         |
| 15  | `processingMachine`           | Host that processed the request       |
| 16  | `requestClientId`             | Client identifier                     |
| 17  | `requestContentBody`          | Request body payload                  |
| 18  | `requestContentLength`        | Content-Length header value           |
| 19  | `requestContentType`          | Content-Type header value             |
| 20  | `requestHeaders`              | Full request headers (JSON)           |
| 21  | `requestIpAddress`            | Client IP address                     |
| 22  | `requestMethod`               | HTTP method (GET, POST, …)            |
| 23  | `requestTimestamp`            | Timestamp when the request arrived    |
| 24  | `requestTokenHash`            | Hashed authentication token           |
| 25  | `requestUri`                  | Request URI path                      |
| 26  | `responseContentBody`         | Response body payload                 |
| 27  | `responseReasonPhrase`        | HTTP reason phrase (OK, Not Found, …) |
| 28  | `responseStatusCode`          | HTTP status code                      |
| 29  | `responseTimestamp`           | Timestamp when the response was sent  |

---

## Configuration

All settings are loaded from the `.env` file in the project root.

```env
# Elasticsearch connection
ELASTIC_ENDPOINT=https://<cluster-id>.vpce.us-east-1.aws.elastic-cloud.com:443
ELASTIC_INDEX=cos-api
ELASTIC_USER=<username>
ELASTIC_PASSWORD=<password>

# Spark mode: local[*] for embedded, spark://localhost:7077 for Docker cluster
SPARK_MASTER=spark://localhost:7077

# JDBC time window (inclusive lower, inclusive upper, format: YYYY-MM-DD HH:MM:SS)
JDBC_LOWER_BOUND=2026-05-03 00:00:00
JDBC_UPPER_BOUND=2026-05-03 23:59:59

# Set to true to skip the probe and always write hour-by-hour (safe for large indices)
ALWAYS_HOURLY_SPLIT=true
```

> **Security note:** Never commit `.env` to version control. Add it to `.gitignore`.

---

## Prerequisites

- Docker Desktop (or Docker Engine + Docker Compose plugin)
- The JDBC JAR placed at `./jars/x-pack-sql-jdbc-8.15.4.jar`

Download the JAR from the official Elastic Maven repository:

```bash
curl -L -o jars/x-pack-sql-jdbc-8.15.4.jar \
  "https://artifacts.elastic.co/maven/org/elasticsearch/plugin/x-pack-sql-jdbc/8.15.4/x-pack-sql-jdbc-8.15.4.jar"
```

---

## Steps to Run

### Option A — ES-Hadoop Connector

Reads the full index in one pass and writes flat partitioned CSV files.

```bash
# 1. Configure credentials
cp .env.example .env   # then edit .env

# 2. Start the cluster and submit the job
docker compose up spark-master spark-worker spark-submit

# 3. Watch progress (Spark UI)
#    http://localhost:4040   — driver job progress
#    http://localhost:8080   — master cluster view

# 4. Output is written to ./output/output_csv/
```

### Option B — JDBC Connector (recommended)

Exports a bounded date range, split by day and automatically by hour for large days.

```bash
# 1. Configure credentials and time window in .env
#    Set JDBC_LOWER_BOUND and JDBC_UPPER_BOUND
#    Set ALWAYS_HOURLY_SPLIT=true for known large indices

# 2. Download the JDBC JAR (one-time step)
curl -L -o jars/x-pack-sql-jdbc-8.15.4.jar \
  "https://artifacts.elastic.co/maven/org/elasticsearch/plugin/x-pack-sql-jdbc/8.15.4/x-pack-sql-jdbc-8.15.4.jar"

# 3. Start the cluster and submit the JDBC job
docker compose up spark-master spark-worker spark-submit-jdbc

# 4. Watch progress
#    http://localhost:4041   — JDBC driver job progress
#    http://localhost:8080   — master cluster view

# 5. Output is written to ./output/output_csv/YYYY-MM-DD/h00/ … h23/
#    Summary log: ./output/export_summary.log
```

**Run only the JDBC job (skip master/worker):**

```bash
docker compose up spark-submit-jdbc
```

The container runs in `local[1]` mode with an embedded Spark context and does not require the master or worker.

---

## Spark Cluster UI

| URL                     | Service                      |
| ----------------------- | ---------------------------- |
| `http://localhost:8080` | Spark Master web UI          |
| `http://localhost:4040` | ES-Hadoop job (spark-submit) |
| `http://localhost:4041` | JDBC job (spark-submit-jdbc) |

---

## Troubleshooting

| Symptom                                    | Likely Cause                             | Fix                                                                            |
| ------------------------------------------ | ---------------------------------------- | ------------------------------------------------------------------------------ |
| `Connection reset` / timeout on large days | AWS NLB idle-connection timeout (~350 s) | Set `ALWAYS_HOURLY_SPLIT=true` to keep queries small                           |
| `ClassNotFoundException: EsDriver`         | JDBC JAR missing or wrong path           | Verify `./jars/x-pack-sql-jdbc-8.15.4.jar` exists                              |
| Spark OOM on driver                        | Full-day read with millions of rows      | Set `ALWAYS_HOURLY_SPLIT=true`; each hour is coalesced immediately             |
| Empty CSV files                            | Time window produces no data             | Check `JDBC_LOWER_BOUND` / `JDBC_UPPER_BOUND` and the index `@timestamp` range |
| `ivy download` failures (ES-Hadoop)        | No internet access inside container      | Pre-cache the JAR or use a Nexus/Artifactory mirror                            |


