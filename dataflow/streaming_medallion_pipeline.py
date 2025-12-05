import os
import json
from dotenv import load_dotenv
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms.window import FixedWindows

# ------------------- Load Environment Variables -------------------
load_dotenv()
PROJECT_ID = os.getenv("GCP_PROJECT")
PUBSUB_SUBSCRIPTION = os.getenv("PUBSUB_SUBSCRIPTION")
BRONZE_PATH = os.getenv("BRONZE_PATH")
SILVER_PATH = os.getenv("SILVER_PATH")
BIGQUERY_TABLE = os.getenv("BIGQUERY_TABLE")
TEMP_LOCATION = os.getenv("TEMP_LOCATION")
STAGING_LOCATION = os.getenv("STAGING_LOCATION")
REGION = os.getenv("REGION")

# ------------------- Beam Pipeline Options -------------------
pipeline_options = PipelineOptions(
    project=PROJECT_ID,
    streaming=True,
    temp_location=TEMP_LOCATION,
    staging_location=STAGING_LOCATION,
    region=REGION,
)
pipeline_options.view_as(StandardOptions).streaming = True

# ------------------- Helper Functions -------------------
def parse_json(message):
    """Decode Pub/Sub message and parse JSON into dict."""
    try:
        if isinstance(message, bytes):
            message = message.decode("utf-8")
        return json.loads(message)
    except Exception as e:
        print(f"Failed to parse JSON: {e}")
        return None

def is_valid_record(record):
    """Filter out invalid records."""
    try:
        if record is None:
            return False
        required_fields = ["patient_id", "heart_rate", "spo2", "temperature", "bp_systolic", "bp_diastolic"]
        for f in required_fields:
            if record.get(f) is None:
                return False
        if not (0 < record["spo2"] <= 100):
            return False
        if not (0 < record["heart_rate"] < 200):
            return False
        if not (30 <= record["temperature"] <= 45):
            return False
        return True
    except Exception:
        return False

def enrich_record(record):
    """Add risk score and risk level to record."""
    record["risk_score"] = (
        (record["heart_rate"]/200)*0.4 +
        (record["temperature"]/40)*0.3 +
        (1 - record["spo2"]/100)*0.3
    )
    if record["risk_score"] < 0.3:
        record["risk_level"] = "Low"
    elif record["risk_score"] < 0.6:
        record["risk_level"] = "Moderate"
    else:
        record["risk_level"] = "High"
    return record

# ------------------- Pipeline -------------------
with beam.Pipeline(options=pipeline_options) as p:

    # ------------------- Bronze Layer -------------------
    bronze_data = (
        p
        | "Read from PubSub" >> beam.io.ReadFromPubSub(subscription=PUBSUB_SUBSCRIPTION)
        | "Decode & Parse JSON" >> beam.Map(parse_json)
        | "Window Bronze Data" >> beam.WindowInto(FixedWindows(60))
    )

    # Write raw messages to Bronze GCS
    bronze_data | "Write Bronze to GCS" >> beam.io.WriteToText(
        BRONZE_PATH + "raw_data",
        file_name_suffix=".json"
    )

    # ------------------- Silver Layer -------------------
    silver_data = (
        bronze_data
        | "Filter Invalid Records" >> beam.Filter(is_valid_record)
        | "Enrich Records" >> beam.Map(enrich_record)
        | "Window Silver Data" >> beam.WindowInto(FixedWindows(60))
    )

    # Write Silver layer to GCS
    silver_data | "Write Silver to GCS" >> beam.io.WriteToText(
        SILVER_PATH + "cleaned_data",
        file_name_suffix=".json"
    )

    # ------------------- Gold Layer -------------------
    def extract_for_aggregation(record):
        return (record["patient_id"], record)

    def aggregate_records(key_values):
        patient_id, records = key_values
        count = len(records)
        avg_heart_rate = sum(r["heart_rate"] for r in records) / count
        avg_spo2 = sum(r["spo2"] for r in records) / count
        avg_temp = sum(r["temperature"] for r in records) / count
        risk_levels = [r["risk_level"] for r in records]
        if "High" in risk_levels:
            max_risk = "High"
        elif "Moderate" in risk_levels:
            max_risk = "Moderate"
        else:
            max_risk = "Low"
        return {
            "patient_id": patient_id,
            "avg_heart_rate": avg_heart_rate,
            "avg_spo2": avg_spo2,
            "avg_temperature": avg_temp,
            "max_risk_level": max_risk
        }

    gold_data = (
        silver_data
        | "Key by patient_id" >> beam.Map(extract_for_aggregation)
        | "Group by patient_id" >> beam.GroupByKey()
        | "Aggregate per patient" >> beam.Map(aggregate_records)
    )

    # Write Gold to BigQuery
    gold_data | "Write Gold to BigQuery" >> beam.io.WriteToBigQuery(
        BIGQUERY_TABLE,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
    )
