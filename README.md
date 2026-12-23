# YouTube Trending Data Pipeline

A completed, cloud-native ETL pipeline that ingests YouTube trending video data across 10 regions, transforms it through a Medallion Architecture (**Bronze → Silver → Gold**), enforces a data quality gate, and produces analytics-ready aggregations — all orchestrated by **AWS Step Functions**.

![YouTube Trending Data Pipeline Architecture](YouTube%20Trending%20Data%20Pipeline.png)

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Data Flow](#data-flow)
  - [Bronze Layer (Raw Data)](#bronze-layer-raw-data)
  - [Silver Layer (Cleansed Data)](#silver-layer-cleansed-data)
  - [Data Quality Gate](#data-quality-gate)
  - [Gold Layer (Business Aggregations)](#gold-layer-business-aggregations)
- [Prerequisites](#prerequisites)
- [AWS Infrastructure Setup](#aws-infrastructure-setup)
- [Configuration](#configuration)
- [Deployment](#deployment)
- [Running the Pipeline](#running-the-pipeline)
- [Monitoring and Alerting](#monitoring-and-alerting)
- [Supported Regions](#supported-regions)
- [Data Sources](#data-sources)
- [Notes & Known Quirks](#notes--known-quirks)

---

## Overview

This pipeline automates the end-to-end process of collecting, cleaning, and analyzing YouTube trending video data. It replaces manual Kaggle dataset downloads with live **YouTube Data API v3** integration and produces three business analytics tables in the Gold layer:

- **`trending_analytics`** — daily trending metrics per region (video counts, views, likes, dislikes, comments, engagement rates, unique channels/categories)
- **`channel_analytics`** — channel-level performance, trending frequency, and regional rankings
- **`category_analytics`** — category-level breakdowns over time with view share percentages

The ingestion Lambda supports 10 regions and can be triggered on a schedule via **Amazon EventBridge**.

---

## Architecture

The pipeline follows the Medallion Architecture pattern with three data layers:

```text
Data Sources          Bronze              Silver            Quality Gate          Gold              Analytics
┌──────────┐     ┌──────────────┐    ┌──────────────┐    ┌────────────┐    ┌──────────────┐    ┌──────────┐
│ YouTube  │     │              │    │              │    │            │    │  trending_   │    │          │
│ API v3   │────>│  Raw JSON    │───>│  Cleansed    │───>│  DQ Lambda │───>│  analytics   │───>│  Athena  │
│          │     │  (S3)        │    │  Parquet     │    │  Validates │    │              │    │          │
├──────────┤     │              │    │  (S3)        │    │  Silver    │    │  channel_    │    ├──────────┤
│ Kaggle   │     │  Raw CSV     │    │              │    │  tables    │    │  analytics   │    │  Quick-  │
│ Dataset  │────>│  (S3)        │    │  Reference   │    │            │    │              │    │  Sight   │
│          │     │              │    │  Parquet     │    │            │    │  category_   │    │          │
└──────────┘     └──────────────┘    └──────────────┘    └────────────┘    │  analytics   │    └──────────┘
                                                               │           └──────────────┘
                                                          fail │
                                                               ▼
                                                         ┌────────────┐
                                                         │  SNS Alert │
                                                         └────────────┘
```

Orchestration is handled by **AWS Step Functions** ([`pipeline_orchestration.json`](pipeline_orchestration.json)), which coordinates ingestion, parallel Silver transformations, the data quality gate, Gold aggregations, retries, and SNS notifications.

---

## Tech Stack

| Component | Technology |
| --- | --- |
| Compute | AWS Lambda, AWS Glue (PySpark) |
| Storage | Amazon S3 (Parquet, Snappy) |
| Orchestration | AWS Step Functions |
| Scheduling | Amazon EventBridge |
| Metadata | AWS Glue Data Catalog |
| Query Engine | Amazon Athena |
| Alerting | Amazon SNS |
| Monitoring | Amazon CloudWatch |
| Security | AWS IAM |
| Languages | Python 3.12+, PySpark, SQL |
| Libraries | Pandas, AWS SDK for pandas (`awswrangler`), Boto3 |
| Data Format | Parquet (Snappy compression) |

---

## Project Structure

```text
youtube-data-pipeline/
│
├── Glue_Jobs/
│   ├── bronze_to_silver_stats.py        # PySpark job: Bronze → Silver statistics (Parquet)
│   └── silver_to_gold_stats.py          # PySpark job: Silver → Gold analytics tables
│
├── lambda/
│   ├── lambda_func1.py                  # Ingestion Lambda: YouTube API v3 → Bronze S3
│   └── lambda_func.py                   # Reference Lambda: category JSON → Silver Parquet
│
├── data/                                # Historical Kaggle trending & category reference data
│   ├── {REGION}videos.csv               # Trending video CSVs (10 regions)
│   └── {REGION}_category_id.json        # Category ID-to-name JSON mappings (10 regions)
│
├── scripts/
│   ├── aws_copy.sh                      # Uploads Kaggle CSV & JSON files to Bronze S3
│   └── information.md                   # Local config notes (gitignored)
│
├── src/youtube_data_pipeline/
│   └── __init__.py                      # Python package stub (uv project layout)
│
├── data_quality_check.py                # Placeholder path for DQ script (see Notes below)
├── pipeline_orchestration.json          # AWS Step Functions state machine definition
├── pyproject.toml                       # Project metadata (requires Python >=3.12)
├── .python-version                      # Python version pin (3.12)
├── .gitignore                           # Ignores venv, caches, and scripts/information.md
├── YouTube Trending Data Pipeline.png   # Architecture diagram
└── README.md
```

---

## Data Flow

### Bronze Layer (Raw Data)

The ingestion Lambda ([`lambda/lambda_func1.py`](lambda/lambda_func1.py)) fetches live data from the YouTube Data API v3 for each configured region (lowercased in S3 partitions):

- **Trending videos** — top 50 `mostPopular` videos per region (`part=snippet,statistics,contentDetails`)
- **Category mappings** — video category ID-to-name reference data (`part=snippet`)

Raw JSON responses (enriched with `_pipeline_metadata`) are stored in S3 using Hive-style partitioning:

```text
s3://<bronze-bucket>/youtube/raw_statistics/region=<region>/date=YYYY-MM-DD/hour=HH/<YYYYMMDD_HHMMSS>.json
s3://<bronze-bucket>/youtube/raw_statistics_reference_data/region=<region>/date=YYYY-MM-DD/<region>_category_id.json
```

If any region fails during ingestion, the Lambda logs the error, continues processing remaining regions, and publishes a partial-failure alert to SNS (when `SNS_ALERT_TOPIC_ARN` is configured).

Historical Kaggle CSV and JSON datasets can also be uploaded to the Bronze bucket using [`scripts/aws_copy.sh`](scripts/aws_copy.sh).

### Silver Layer (Cleansed Data)

Two transformations run in parallel via Step Functions:

1. **Statistics (`Glue_Jobs/bronze_to_silver_stats.py`)**
   - Reads from the Bronze Glue Data Catalog table (`--bronze_database`.`--bronze_table`)
   - Supports both flattened YouTube API JSON (`snippet.title` / `snippet__title`) and Kaggle CSV schemas
   - Drops rows with null `video_id`, trims/lowercases `region`, and fills null numeric fields with `0`
   - Parses `trending_date` (`yy.dd.MM` or standard date format) into `trending_date_parsed`
   - Computes derived metrics:
     - `like_ratio` = `round(likes / views * 100, 4)`
     - `engagement_rate` = `round((likes + dislikes + comment_count) / views * 100, 4)`
   - Adds metadata columns: `_processed_at`, `_job_name`
   - Deduplicates per `(video_id, region, trending_date_parsed)` keeping the latest `_processed_at`
   - Logs inline DQ warnings (null counts on `video_id`, `title`, `channel_title`, `views`, and negative views)
   - Writes Snappy-compressed Parquet (`glueparquet`) partitioned by `region` to `s3://<silver-bucket>/youtube/statistics/` and updates the Glue Data Catalog

2. **Reference Data (`lambda/lambda_func.py`)**
   - Triggered by S3 events or invoked with an S3 record payload
   - Reads raw category JSON using `boto3` + `json.loads` and flattens `items` with `pandas.json_normalize` (avoiding `awswrangler.s3.read_json` mixed-type parsing issues)
   - Validates non-empty data and deduplicates categories on `id`
   - Adds `_ingestion_timestamp`, `_source_file`, and extracts `region` from the S3 key
   - Writes Parquet to `s3://<silver-bucket>/youtube/reference_data/` partitioned by `region` using `overwrite_partitions` (idempotent) with schema evolution enabled

### Data Quality Gate

Before Gold aggregation runs, Step Functions invokes the `yt-data-pipeline-data-quality-dev` Lambda with:

```json
{
  "layer": "silver",
  "database": "yt_pipeline_silver_dev",
  "tables": ["clean_statistics", "clean_reference_data"]
}
```

The `EvaluateDataQuality` Choice state checks `$.dq_result.Payload.quality_passed == true`:

- **Pass** → proceeds to `RunSilverToGoldGlueJob`
- **Fail** → halts the pipeline and publishes `$.dq_result` to SNS via `NotifyDQFailure`

Checks performed by the DQ gate include row count thresholds, null percentages on critical columns, schema validation, value range checks, and data freshness.

### Gold Layer (Business Aggregations)

The Glue job ([`Glue_Jobs/silver_to_gold_stats.py`](Glue_Jobs/silver_to_gold_stats.py)) reads `clean_statistics` from Silver, optionally left-joins `clean_reference_data` for human-readable category names (defaulting missing names to `"Unknown"`), and writes three Snappy-compressed Parquet tables partitioned by `region` into the Gold Glue Data Catalog:

#### 1. `trending_analytics`

Path: `s3://<gold-bucket>/youtube/trending_analytics/` — daily trending metrics per region.

| Column | Description |
| --- | --- |
| `region` | Country code partition (lowercased) |
| `trending_date_parsed` | Date of trending snapshot |
| `total_videos` | Count of trending video records |
| `total_views` | Sum of views |
| `total_likes` | Sum of likes |
| `total_dislikes` | Sum of dislikes |
| `total_comments` | Sum of comments |
| `avg_views_per_video` | Average views per trending video |
| `avg_like_ratio` | Average like-to-view percentage |
| `avg_engagement_rate` | Average engagement rate percentage |
| `max_views` | Maximum views among trending videos |
| `unique_channels` | Distinct channel count |
| `unique_categories` | Distinct category count |
| `_aggregated_at` | Timestamp when the aggregation ran |

#### 2. `channel_analytics`

Path: `s3://<gold-bucket>/youtube/channel_analytics/` — channel performance and ranking per region.

| Column | Description |
| --- | --- |
| `channel_title` | YouTube channel name |
| `region` | Country code partition |
| `total_videos` | Distinct videos that trended |
| `total_views` | Sum of views across trending appearances |
| `total_likes` | Sum of likes |
| `total_comments` | Sum of comments |
| `avg_views_per_video` | Average views per trending record |
| `avg_engagement_rate` | Average engagement rate percentage |
| `peak_views` | Highest single-record view count |
| `times_trending` | Total trending appearances |
| `first_trending` | Earliest `trending_date_parsed` |
| `last_trending` | Latest `trending_date_parsed` |
| `categories` | Set/array of `category_name` values for the channel |
| `rank_in_region` | Channel rank by `total_views` descending within each region |
| `_aggregated_at` | Timestamp when the aggregation ran |

#### 3. `category_analytics`

Path: `s3://<gold-bucket>/youtube/category_analytics/` — category breakdowns over time with view share.

| Column | Description |
| --- | --- |
| `category_name` | Video category name (`"Unknown"` if reference lookup unavailable) |
| `category_id` | YouTube numeric category ID |
| `region` | Country code partition |
| `trending_date_parsed` | Date of trending snapshot |
| `video_count` | Count of trending video records in category |
| `total_views` | Sum of views for the category |
| `total_likes` | Sum of likes |
| `total_comments` | Sum of comments |
| `avg_engagement_rate` | Average engagement rate percentage |
| `unique_channels` | Distinct channel count in category |
| `view_share_pct` | Category's share of total region/day views (rounded to 2 decimals) |
| `_aggregated_at` | Timestamp when the aggregation ran |

---

## Prerequisites

- **AWS Account** with permissions to create and manage S3, Lambda, Glue, Step Functions, EventBridge, Athena, SNS, CloudWatch, and IAM resources
- **YouTube Data API v3 key** from the Google Cloud Console
- **AWS CLI** configured with appropriate credentials
- **Python 3.12+** (pinned in [`.python-version`](.python-version) and [`pyproject.toml`](pyproject.toml))

---

## AWS Infrastructure Setup

Create the S3 buckets:

```bash
aws s3 mb s3://yt-data-pipeline-bronze-<region>-<env>
aws s3 mb s3://yt-data-pipeline-silver-<region>-<env>
aws s3 mb s3://yt-data-pipeline-gold-<region>-<env>
aws s3 mb s3://yt-data-pipeline-script-<region>-<env>
```

Create the Glue Data Catalog databases:

```bash
aws glue create-database --database-input '{"Name": "yt_pipeline_bronze_<env>"}'
aws glue create-database --database-input '{"Name": "yt_pipeline_silver_<env>"}'
aws glue create-database --database-input '{"Name": "yt_pipeline_gold_<env>"}'
```

Create an SNS topic and subscribe an email endpoint for alerts:

```bash
aws sns create-topic --name yt-data-pipeline-alerts-<env>
aws sns subscribe \
  --topic-arn <topic-arn> \
  --protocol email \
  --notification-endpoint <your-email>
```

---

## Configuration

### Environment Variables

#### Ingestion Lambda (`lambda/lambda_func1.py`)

| Variable | Required | Description | Default / Example |
| --- | --- | --- | --- |
| `YOUTUBE_API_KEY` | Yes | YouTube Data API v3 key | `AIzaSy...` |
| `S3_BUCKET_BRONZE` | Yes | Bronze S3 bucket name | `yt-data-pipeline-bronze-<region>-<env>` |
| `YOUTUBE_REGIONS` | No | Comma-separated region codes | `US,GB,CA,DE,FR,IN,JP,KR,MX,RU` |
| `SNS_ALERT_TOPIC_ARN` | No | SNS topic ARN for partial-failure alerts | `""` |

#### Reference Data Lambda (`lambda/lambda_func.py`)

| Variable | Required | Description | Default |
| --- | --- | --- | --- |
| `S3_BUCKET_SILVER` | Yes | Silver S3 bucket name | — |
| `GLUE_DB_SILVER` | No | Silver Glue database name | `yt_pipeline_silver_dev` |
| `GLUE_TABLE_REFERENCE` | No | Silver reference Glue table name | `clean_reference_data` |
| `SNS_ALERT_TOPIC_ARN` | No | SNS topic ARN for failure alerts | `""` |

### Glue Job Parameters

#### `Glue_Jobs/bronze_to_silver_stats.py`

| Parameter | Description |
| --- | --- |
| `--bronze_database` | Bronze Glue database name |
| `--bronze_table` | Bronze statistics table name |
| `--silver_bucket` | Silver S3 bucket name |
| `--silver_database` | Silver Glue database name |
| `--silver_table` | Silver statistics table name |

#### `Glue_Jobs/silver_to_gold_stats.py`

| Parameter | Description |
| --- | --- |
| `--silver_database` | Silver Glue database name |
| `--gold_bucket` | Gold S3 bucket name |
| `--gold_database` | Gold Glue database name |

---

## Deployment

### 1. Upload Glue job scripts to S3

```bash
aws s3 cp Glue_Jobs/bronze_to_silver_stats.py s3://yt-data-pipeline-script-<region>-<env>/glue_jobs/
aws s3 cp Glue_Jobs/silver_to_gold_stats.py s3://yt-data-pipeline-script-<region>-<env>/glue_jobs/
```

### 2. Package and deploy Lambda functions

```bash
# Ingestion Lambda (lambda/lambda_func1.py)
cd lambda
zip ingestion.zip lambda_func1.py
aws lambda create-function \
  --function-name yt-data-pipeline-youtube-ingestion-<env> \
  --runtime python3.12 \
  --handler lambda_func1.lambda_handler \
  --zip-file fileb://ingestion.zip \
  --role <lambda-execution-role-arn> \
  --timeout 300 \
  --memory-size 256

# Reference Data Lambda (lambda/lambda_func.py)
# Requires AWS SDK for pandas (awswrangler) layer attached
zip reference.zip lambda_func.py
aws lambda create-function \
  --function-name yt-data-pipeline-json-to-parquet-<env> \
  --runtime python3.12 \
  --handler lambda_func.lambda_handler \
  --zip-file fileb://reference.zip \
  --role <lambda-execution-role-arn> \
  --timeout 300 \
  --memory-size 256
```

Deploy the Data Quality Lambda as `yt-data-pipeline-data-quality-<env>` so it matches the Step Functions definition.

### 3. Create Glue jobs

```bash
aws glue create-job \
  --name yt-data-pipeline-bronze-to-silver-<env> \
  --role <glue-role-arn> \
  --command '{"Name":"glueetl","ScriptLocation":"s3://yt-data-pipeline-script-<region>-<env>/glue_jobs/bronze_to_silver_stats.py"}' \
  --glue-version "4.0" \
  --number-of-workers 2 \
  --worker-type G.1X

aws glue create-job \
  --name yt-data-pipeline-silver-to-gold-<env> \
  --role <glue-role-arn> \
  --command '{"Name":"glueetl","ScriptLocation":"s3://yt-data-pipeline-script-<region>-<env>/glue_jobs/silver_to_gold_stats.py"}' \
  --glue-version "4.0" \
  --number-of-workers 2 \
  --worker-type G.1X
```

### 4. Deploy Step Functions state machine

Update the Lambda ARNs, Glue job/database/bucket arguments, and SNS `TopicArn` inside [`pipeline_orchestration.json`](pipeline_orchestration.json) for your AWS account/region, then create the state machine:

```bash
aws stepfunctions create-state-machine \
  --name yt-data-pipeline \
  --definition file://pipeline_orchestration.json \
  --role-arn <step-functions-role-arn>
```

### 5. (Optional) Upload historical Kaggle data

From the `data/` directory, review bucket name/region inside [`scripts/aws_copy.sh`](scripts/aws_copy.sh) and run the upload commands.

---

## Running the Pipeline

### Automated (EventBridge)

Schedule the Step Functions state machine (for example, every 6 hours):

```bash
aws events put-rule \
  --name yt-pipeline-schedule \
  --schedule-expression "rate(6 hours)"

aws events put-targets \
  --rule yt-pipeline-schedule \
  --targets '[{"Id":"1","Arn":"<state-machine-arn>","RoleArn":"<eventbridge-role-arn>"}]'
```

### Manual

```bash
aws stepfunctions start-execution \
  --state-machine-arn <state-machine-arn>
```

### Execution Flow & Retries

Defined in [`pipeline_orchestration.json`](pipeline_orchestration.json):

1. **`IngestFromYouTubeAPI`** — invokes ingestion Lambda (3 retries, 30s interval, 2x backoff on Lambda service/throttling errors; catches all errors → `NotifyIngestionFailure`)
2. **`WaitForS3Consistency`** — 10-second wait for newly written S3 objects
3. **`ProcessInParallel`** — runs in parallel (catches all errors → `NotifyTransformFailure`):
   - **`TransformReferenceData`** — invokes reference data Lambda (2 retries, 15s interval, 2x backoff)
   - **`RunBronzeToSilverGlueJob`** — runs `bronze_to_silver_stats.py` synchronously (2 retries, 60s interval, 2x backoff)
4. **`RunDataQualityChecks`** — invokes DQ Lambda on `clean_statistics` and `clean_reference_data` (2 retries, 15s interval, 2x backoff)
5. **`EvaluateDataQuality`** — checks `$.dq_result.Payload.quality_passed == true` (otherwise → `NotifyDQFailure`)
6. **`RunSilverToGoldGlueJob`** — runs `silver_to_gold_stats.py` synchronously (2 retries, 60s interval, 2x backoff; catches all errors → `NotifyGoldFailure`)
7. **`NotifySuccess`** — publishes completion message to SNS

---

## Monitoring and Alerting

- **Step Functions Console** — visual execution graph, history, and step-level status
- **CloudWatch Logs** — detailed logs from Lambda functions and Glue jobs
- **SNS Notifications** — email alerts on success, ingestion failure, transform failure, DQ warning, or Gold failure
- **Amazon Athena** — query Gold tables directly for analytics and validation:

```sql
-- Top 10 trending channels in the US
SELECT channel_title, total_views, times_trending, rank_in_region
FROM yt_pipeline_gold_dev.channel_analytics
WHERE region = 'us'
ORDER BY total_views DESC
LIMIT 10;
```

---

## Supported Regions

| Code | Country |
| --- | --- |
| `US` | United States |
| `GB` | United Kingdom |
| `CA` | Canada |
| `DE` | Germany |
| `FR` | France |
| `IN` | India |
| `JP` | Japan |
| `KR` | South Korea |
| `MX` | Mexico |
| `RU` | Russia |

---

## Data Sources

- **YouTube Data API v3** — live trending video and category data (primary)
- **Kaggle YouTube Trending Dataset** — historical CSV and category JSON files stored in [`data/`](data/) for backfill and testing

---

## Notes & Known Quirks

- **`data_quality_check.py`**: The copy currently committed at the repo root is identical to [`Glue_Jobs/bronze_to_silver_stats.py`](Glue_Jobs/bronze_to_silver_stats.py) rather than the deployed `yt-data-pipeline-data-quality-dev` Lambda source code.
- **Region pushdown filter**: [`Glue_Jobs/bronze_to_silver_stats.py`](Glue_Jobs/bronze_to_silver_stats.py) currently pushes down `region in ('ca','gb','us', 'in')` when reading from the Bronze catalog. Expand that predicate to process all 10 regions.
- **Step Functions configuration**: [`pipeline_orchestration.json`](pipeline_orchestration.json) contains environment-specific AWS ARNs (`ap-south-1`), and the `TopicArn` values include a subscription suffix (`:<uuid>`) — replace with your own SNS Topic ARN before deploying.
- **Historical upload script**: [`scripts/aws_copy.sh`](scripts/aws_copy.sh) uses Windows-style relative paths (`.\...`), targets `ap-southeast-2`, and uploads both CSV and category JSON files under `youtube/raw_statistics/region=<code>/`. Adjust paths, prefix (`raw_statistics_reference_data/` for JSON if invoking the reference Lambda), bucket, and region as needed.
- **Secrets**: `scripts/information.md` is intentionally excluded via [`.gitignore`](.gitignore) so local credentials and configuration notes stay out of version control.
