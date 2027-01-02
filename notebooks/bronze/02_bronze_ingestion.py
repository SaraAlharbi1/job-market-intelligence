# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer — Job Market Data Ingestion
# MAGIC
# MAGIC ## Overview
# MAGIC This notebook implements a reusable ingestion
# MAGIC pipeline that retrieves job postings from the
# MAGIC JSearch REST API and persists raw responses
# MAGIC into Delta Lake.
# MAGIC
# MAGIC ## Objectives
# MAGIC - Securely retrieve data from the external API.
# MAGIC - Preserve raw JSON responses and ingestion metadata.
# MAGIC - Validate API responses and stored data.
# MAGIC - Prevent duplicate ingestion of the same API response.
# MAGIC - Support scheduled and repeatable execution.
# MAGIC
# MAGIC ## Source
# MAGIC JSearch API via RapidAPI.
# MAGIC
# MAGIC ## Destination
# MAGIC `job_market_intelligence.bronze.raw_job_responses`
# MAGIC
# MAGIC ## Data Grain
# MAGIC One row per API response.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pipeline Configuration
# MAGIC
# MAGIC Define centralized configuration settings for
# MAGIC API connectivity, request parameters, secret
# MAGIC references, and the Bronze destination table.
# MAGIC
# MAGIC Separating configuration from execution logic
# MAGIC improves maintainability and reusability.

# COMMAND ----------

config = {
    "source": "JSearch",

    "api_url": "https://jsearch.p.rapidapi.com/search-v2",
    "api_host": "jsearch.p.rapidapi.com",
    "endpoint": "/search-v2",

    "secret_scope": "job-market-intelligence",
    "secret_key": "rapidapi-key",

    "request_params": {
        "query": "Data Engineer in Saudi Arabia",
        "num_pages": "1",
        "country": "sa",
        "date_posted": "all"
    },

    "timeout": 60,

    "target_table": (
        "job_market_intelligence.bronze.raw_job_responses"
    )
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import Dependencies
# MAGIC
# MAGIC Import the libraries required for API integration,
# MAGIC JSON processing, ingestion metadata generation,
# MAGIC logging, and Delta Lake operations.

# COMMAND ----------

import requests
import json
import uuid
import logging

from datetime import datetime, timezone
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Pipeline Logging
# MAGIC
# MAGIC Configure a dedicated logger to capture
# MAGIC pipeline execution events, timestamps,
# MAGIC severity levels, and error messages.

# COMMAND ----------

logger = logging.getLogger("bronze_ingestion")
logger.setLevel(logging.INFO)

if not logger.handlers:
    handler = logging.StreamHandler()

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    handler.setFormatter(formatter)
    logger.addHandler(handler)

logger.propagate = False

logger.info("Bronze ingestion pipeline initialized.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Secure API Authentication
# MAGIC
# MAGIC Retrieve the API credential from Databricks
# MAGIC Secrets and construct the required authentication
# MAGIC headers without exposing sensitive information.
# MAGIC
# MAGIC Encapsulate authentication logic in a reusable
# MAGIC function to support secure pipeline execution.

# COMMAND ----------

def get_api_headers(config: dict) -> dict:
    """Retrieve credentials and construct API headers."""

    try:
        api_key = dbutils.secrets.get(
            scope=config["secret_scope"],
            key=config["secret_key"]
        )

        headers = {
            "x-rapidapi-key": api_key,
            "x-rapidapi-host": config["api_host"]
        }

        logger.info("API headers prepared successfully.")

        return headers

    except Exception:
        logger.error("Failed to prepare API authentication headers.")
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## API Data Extraction
# MAGIC
# MAGIC Implement a reusable function to retrieve job
# MAGIC market data from the JSearch REST API.
# MAGIC
# MAGIC Handle HTTP errors, connection failures, and
# MAGIC request timeouts while logging extraction events.

# COMMAND ----------

def fetch_jobs(
    config: dict,
    headers: dict
) -> requests.Response:
    """Retrieve raw job data from the JSearch API."""

    logger.info(
        "Fetching jobs for query: %s",
        config["request_params"]["query"]
    )

    try:
        response = requests.get(
            url=config["api_url"],
            headers=headers,
            params=config["request_params"],
            timeout=config["timeout"]
        )

        response.raise_for_status()

        logger.info(
            "API request successful. HTTP status: %s",
            response.status_code
        )

        return response

    except requests.exceptions.Timeout:
        logger.error("API request timed out.")
        raise

    except requests.exceptions.ConnectionError:
        logger.error("Failed to connect to the API.")
        raise

    except requests.exceptions.HTTPError as error:
        logger.error(
            "API request failed. HTTP status: %s",
            error.response.status_code
        )
        raise

    except requests.exceptions.RequestException:
        logger.error("Unexpected API request failure.")
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## API Response Validation
# MAGIC
# MAGIC Validate the JSON response, API status,
# MAGIC request identifier, and job records structure
# MAGIC before preparing data for Bronze ingestion.
# MAGIC
# MAGIC Reject invalid responses and log validation
# MAGIC results to ensure reliable pipeline execution.

# COMMAND ----------

def validate_response(response: requests.Response) -> dict:
    """Validate the API response and return parsed JSON."""

    try:
        data = response.json()

        if not isinstance(data, dict):
            raise ValueError("Expected a JSON object.")

        if data.get("status") != "OK":
            raise ValueError("API returned an unsuccessful status.")

        request_id = data.get("request_id")

        if not isinstance(request_id, str) or not request_id.strip():
            raise ValueError("Missing or invalid request ID.")

        payload = data.get("data")

        if not isinstance(payload, dict):
            raise ValueError("Missing or invalid data object.")

        jobs = payload.get("jobs")

        if not isinstance(jobs, list):
            raise ValueError("Missing or invalid jobs array.")

        if not jobs:
            logger.warning("API returned zero jobs.")

        logger.info(
            "Response validation passed. Job count: %s",
            len(jobs)
        )

        return data

    except ValueError as error:
        logger.error("Response validation failed: %s", error)
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Ingestion Record Preparation
# MAGIC
# MAGIC Combine the validated API response with
# MAGIC ingestion metadata to create a structured
# MAGIC Bronze record.
# MAGIC
# MAGIC Preserve the original JSON response to support
# MAGIC traceability, auditing, and downstream
# MAGIC data processing.
# MAGIC
# MAGIC Each record represents one API response.

# COMMAND ----------

def build_bronze_record(
    config: dict,
    response: requests.Response,
    data: dict
) -> dict:
    """Prepare a raw API response for Bronze ingestion."""

    bronze_record = {
        "ingestion_id": str(uuid.uuid4()),
        "request_id": data["request_id"],
        "source": config["source"],
        "endpoint": config["endpoint"],
        "search_query": config["request_params"]["query"],
        "request_params": json.dumps(config["request_params"]),
        "http_status_code": response.status_code,
        "api_status": data["status"],
        "job_count": len(data["data"]["jobs"]),
        "raw_response": response.text,
        "ingested_at": datetime.now(timezone.utc)
    }

    logger.info(
        "Bronze record prepared. Request ID: %s | Job count: %s",
        bronze_record["request_id"],
        bronze_record["job_count"]
    )

    return bronze_record

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze DataFrame Creation
# MAGIC
# MAGIC Convert the prepared ingestion record into
# MAGIC a PySpark DataFrame using the schema of the
# MAGIC existing Bronze Delta table.
# MAGIC
# MAGIC Reuse the target table schema to maintain
# MAGIC schema consistency and reduce duplicated
# MAGIC schema definitions.
# MAGIC
# MAGIC Validate record fields before creating
# MAGIC the DataFrame.

# COMMAND ----------

def create_bronze_dataframe(
    config: dict,
    bronze_record: dict
):
    """Convert a Bronze record into a Spark DataFrame."""

    bronze_schema = spark.table(
        config["target_table"]
    ).schema

    expected_fields = set(bronze_schema.fieldNames())
    actual_fields = set(bronze_record.keys())

    if expected_fields != actual_fields:
        missing_fields = expected_fields - actual_fields
        unexpected_fields = actual_fields - expected_fields

        logger.error(
            "Schema mismatch. Missing: %s | Unexpected: %s",
            missing_fields,
            unexpected_fields
        )

        raise ValueError("Bronze record schema mismatch.")

    bronze_df = spark.createDataFrame(
        [bronze_record],
        schema=bronze_schema
    )

    logger.info(
        "Bronze DataFrame created. Column count: %s",
        len(bronze_df.columns)
    )

    return bronze_df

# COMMAND ----------

# MAGIC %md
# MAGIC ## Idempotent Bronze Ingestion
# MAGIC
# MAGIC Persist validated API responses into the Bronze
# MAGIC Delta table using an insert-only MERGE operation.
# MAGIC
# MAGIC Use the source and request identifier as a
# MAGIC composite matching key to prevent repeated
# MAGIC insertion of the same API response.
# MAGIC
# MAGIC Preserve existing raw records to maintain
# MAGIC historical data and ingestion traceability.

# COMMAND ----------

def ingest_bronze(
    config: dict,
    bronze_df
) -> None:
    """Insert new API responses into the Bronze Delta table."""

    target_table = config["target_table"]

    logger.info(
        "Starting Bronze ingestion into: %s",
        target_table
    )

    try:
        delta_table = DeltaTable.forName(
            spark,
            target_table
        )

        (
            delta_table.alias("target")
            .merge(
                bronze_df.alias("incoming"),
                """
                target.source = incoming.source
                AND target.request_id = incoming.request_id
                """
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        logger.info("Bronze MERGE completed successfully.")

    except Exception:
        logger.error("Bronze ingestion failed.")
        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Pipeline Execution
# MAGIC
# MAGIC Orchestrate the complete Bronze ingestion
# MAGIC workflow through a centralized execution function.
# MAGIC
# MAGIC Coordinate authentication, API extraction,
# MAGIC response validation, record preparation,
# MAGIC DataFrame creation, and Delta Lake ingestion.
# MAGIC
# MAGIC Capture pipeline execution status and duration
# MAGIC while propagating failures to support monitoring
# MAGIC and future automated scheduling.

# COMMAND ----------

from time import perf_counter

def run_bronze_pipeline(config: dict) -> dict:
    """Execute the complete Bronze ingestion pipeline."""

    start_time = perf_counter()

    logger.info("Bronze pipeline execution started.")

    try:
        # 1. Authentication
        headers = get_api_headers(config)

        # 2. API extraction
        response = fetch_jobs(config, headers)

        # 3. Response validation
        data = validate_response(response)

        # 4. Record preparation
        bronze_record = build_bronze_record(
            config,
            response,
            data
        )

        # 5. DataFrame creation
        bronze_df = create_bronze_dataframe(
            config,
            bronze_record
        )

        # 6. Delta Lake ingestion
        ingest_bronze(config, bronze_df)

        # 7. Post-ingestion validation
        validate_bronze_ingestion(config, bronze_record)

        duration = round(
            perf_counter() - start_time,
            2
        )

        result = {
            "status": "SUCCESS",
            "request_id": bronze_record["request_id"],
            "job_count": bronze_record["job_count"],
            "duration_seconds": duration,
            "target_table": config["target_table"]
        }

        logger.info(
            "Bronze pipeline completed in %.2f seconds.",
            duration
        )

        return result

    except Exception:
        duration = perf_counter() - start_time

        logger.error(
            "Bronze pipeline failed after %.2f seconds.",
            duration
        )

        raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Post-Ingestion Data Integrity Validation
# MAGIC
# MAGIC Verify that the API response has been persisted
# MAGIC correctly in the Bronze Delta table.
# MAGIC
# MAGIC Validate record uniqueness, job count consistency,
# MAGIC and raw JSON integrity.
# MAGIC
# MAGIC Raise an exception if any validation check fails
# MAGIC to prevent the pipeline from reporting a false
# MAGIC success status.

# COMMAND ----------

from pyspark.sql import functions as F

def validate_bronze_ingestion(
    config: dict,
    bronze_record: dict
) -> None:
    """Validate the persisted Bronze API response."""

    stored_df = (
        spark.table(config["target_table"])
        .filter(
            (F.col("source") == bronze_record["source"]) &
            (F.col("request_id") == bronze_record["request_id"])
        )
        .select("job_count", "raw_response")
    )

    records = stored_df.limit(2).collect()

    if len(records) != 1:
        raise ValueError(
            "Expected exactly one stored API response."
        )

    stored_record = records[0]

    if stored_record["job_count"] != bronze_record["job_count"]:
        raise ValueError("Stored job count mismatch.")

    if stored_record["raw_response"] != bronze_record["raw_response"]:
        raise ValueError("Raw response integrity check failed.")

    stored_data = json.loads(stored_record["raw_response"])

    actual_job_count = len(stored_data["data"]["jobs"])

    if actual_job_count != bronze_record["job_count"]:
        raise ValueError("JSON job count mismatch.")

    logger.info(
        "Post-ingestion validation passed. "
        "Request ID: %s | Job count: %s",
        bronze_record["request_id"],
        actual_job_count
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Execute Bronze Ingestion Pipeline
# MAGIC
# MAGIC Execute the complete Bronze ingestion workflow
# MAGIC using the centralized pipeline configuration.
# MAGIC
# MAGIC Return an execution summary containing the pipeline
# MAGIC status, request ID, ingested job count, execution
# MAGIC duration, and destination table.
# MAGIC

# COMMAND ----------

result = run_bronze_pipeline(config)

print(json.dumps(result, indent=4))
