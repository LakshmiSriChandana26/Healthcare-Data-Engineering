# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "bc919f91-e951-42d7-bc60-d1d37c772c4a",
# META       "default_lakehouse_name": "LH_Healthcare_Streaming",
# META       "default_lakehouse_workspace_id": "f814b83e-6de7-471a-b73d-736c68c11aff",
# META       "known_lakehouses": [
# META         {
# META           "id": "bc919f91-e951-42d7-bc60-d1d37c772c4a"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "7d427d70-d874-4a46-adea-8f9347a06f99",
# META       "workspaceId": "aacb6658-6603-4177-bb37-3122154ffc6f"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# ============================================================
# NB_03_Stream_One_Table
# Fabric PySpark Notebook
# One table per ForEach execution
# Publishes common event envelope to Fabric Eventstream
# ============================================================


# 1. NOTEBOOK PARAMETERS

TABLE_NAME = "PatientAdmission"
EVENT_TYPE = "PatientAdmission"

MAX_RECORDS_PER_TABLE = 2       # 0 = all pending records
EVENTS_PER_SECOND = 10.0

SOURCE_SYSTEM_NAME = "HealthcareLakehouseFiles"

# Original connection parameter names retained
KAFKA_BOOTSTRAP_SERVER = "esehpnr8mg9cv4a5ydtpa5.servicebus.windows.net:9093"
KAFKA_TOPIC = "esehpnr8mg9cv4a5ydtpa5_eh"
CONNECTION_STRING = ""


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ============================================================
# NB_03_Stream_One_Table
# Fabric PySpark Streaming Notebook
# Preserves original source columns + 2 streaming columns
# ============================================================

# 1. IMPORTS

import json
import time
import uuid

from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    LongType
)

from confluent_kafka import Producer


# ============================================================
# 2. RUN IDENTIFIERS
# ============================================================

RUN_ID = str(uuid.uuid4())
NOTEBOOK_RUN_ID = str(uuid.uuid4())

PIPELINE_RUN_ID = (
    globals().get("PIPELINE_RUN_ID") or RUN_ID
)

PIPELINE_NAME = "Healthcare_Streaming_Pipeline_2"
NOTEBOOK_NAME = "NB_03_Stream_One_Table"

START_UTC = datetime.now(timezone.utc).replace(tzinfo=None)

STREAM_BATCH_ID = str(uuid.uuid4())

CHECKPOINT_TABLE = "StreamingCheckpoint"
STREAMING_LOG_TABLE = "StreamingExecutionLog"
NOTEBOOK_LOG_TABLE = "NotebookExecutionLog"

selected_count = 0
acknowledged_count = 0

checkpoint_rows = []
delivery_errors = []
execution_errors = []

producer = None
status = "Succeeded"


# ============================================================
# 3. TABLE SCHEMAS
# ============================================================

checkpoint_schema = StructType([
    StructField("table_name", StringType(), False),
    StructField("event_id", StringType(), False),
    StructField("event_time", TimestampType(), True),
    StructField("sent_at", TimestampType(), False),
    StructField("pipeline_run_id", StringType(), False)
])

streaming_log_schema = StructType([
    StructField("pipeline_run_id", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("event_type", StringType(), False),
    StructField("start_time", TimestampType(), False),
    StructField("end_time", TimestampType(), False),
    StructField("selected_count", LongType(), False),
    StructField("acknowledged_count", LongType(), False),
    StructField("status", StringType(), False),
    StructField("error_message", StringType(), True)
])

notebook_log_schema = StructType([
    StructField("notebook_run_id", StringType(), False),
    StructField("pipeline_run_id", StringType(), False),
    StructField("pipeline_name", StringType(), False),
    StructField("notebook_name", StringType(), False),
    StructField("start_time", StringType(), False),
    StructField("end_time", StringType(), False),
    StructField("status", StringType(), False),
    StructField("error_message", StringType(), True),
    StructField("source_system_name", StringType(), True)
])


# ============================================================
# 4. HELPER FUNCTIONS
# ============================================================

def utc_now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def ensure_delta_table(table_name, schema):

    if not spark.catalog.tableExists(table_name):

        (
            spark.createDataFrame([], schema)
            .write.format("delta")
            .saveAsTable(table_name)
        )


def to_json_value(value):

    if value is None:
        return None

    if hasattr(value, "isoformat"):
        return value.isoformat()

    return value


def delivery_callback(event_id, event_time):

    def callback(err, msg):

        if err:

            delivery_errors.append(
                f"{event_id}: {str(err)}"
            )

        else:

            checkpoint_rows.append((
                TABLE_NAME,
                event_id,
                event_time,
                utc_now(),
                RUN_ID
            ))

    return callback


# ============================================================
# 5. MAIN PROCESS
# ============================================================

try:

    # --------------------------------------------------------
    # 5.1 Validate parameters and credentials
    # --------------------------------------------------------

    if not TABLE_NAME or not EVENT_TYPE:

        raise ValueError(
            "TABLE_NAME and EVENT_TYPE are required."
        )

    if not SOURCE_SYSTEM_NAME:

        raise ValueError(
            "SOURCE_SYSTEM_NAME is required."
        )

    if MAX_RECORDS_PER_TABLE < 0 or EVENTS_PER_SECOND < 0:

        raise ValueError(
            "Record limit and event rate cannot be negative."
        )

    if not KAFKA_BOOTSTRAP_SERVER:

        raise RuntimeError(
            "KAFKA_BOOTSTRAP_SERVER is missing."
        )

    if not KAFKA_TOPIC:

        raise RuntimeError(
            "KAFKA_TOPIC is missing."
        )

    if not CONNECTION_STRING:

        raise RuntimeError(
            "CONNECTION_STRING is missing."
        )


    # --------------------------------------------------------
    # 5.2 Validate metadata
    # --------------------------------------------------------

    if not spark.catalog.tableExists("Meta_SourceConfig"):

        raise ValueError(
            "Meta_SourceConfig table does not exist."
        )

    metadata_count = (
        spark.table("Meta_SourceConfig")
        .filter(
            (F.col("SourceSystemName") == SOURCE_SYSTEM_NAME) &
            (F.col("TargetRawTableName") == TABLE_NAME) &
            (F.col("IsActive") == True)
        )
        .limit(2)
        .count()
    )

    if metadata_count != 1:

        raise ValueError(
            f"Expected exactly one active metadata row for {TABLE_NAME}."
        )


    # --------------------------------------------------------
    # 5.3 Read and validate source Delta table
    # --------------------------------------------------------

    if not spark.catalog.tableExists(TABLE_NAME):

        raise ValueError(
            f"Lakehouse table not found: {TABLE_NAME}"
        )

    source_df = spark.table(TABLE_NAME)

    required_cols = {
        "event_id",
        "event_time"
    }

    missing_cols = sorted(
        required_cols - set(source_df.columns)
    )

    if missing_cols:

        raise ValueError(
            f"Missing required columns: {missing_cols}"
        )

    # These are reserved streaming columns.
    # Source data must not already contain them.

    reserved_cols = {
        "target_table",
        "stream_batch_id"
    }

    conflicts = sorted(
        reserved_cols.intersection(source_df.columns)
    )

    if conflicts:

        raise ValueError(
            f"Source contains reserved streaming columns: {conflicts}"
        )

    # Keep the original source event_time unchanged.
    # Create a separate timestamp column only for
    # validation, ordering and checkpoint management.

    event_time_type = source_df.schema["event_time"].dataType

    if isinstance(event_time_type, StringType):

        source_df = source_df.withColumn(
            "_checkpoint_event_time",
            F.to_timestamp(F.col("event_time"))
        )

    elif isinstance(event_time_type, TimestampType):

        source_df = source_df.withColumn(
            "_checkpoint_event_time",
            F.col("event_time")
        )

    else:

        raise TypeError(
            f"Unsupported event_time type: {event_time_type}"
        )

    invalid_count = (
        source_df
        .filter(
            F.col("event_id").isNull() |
            F.col("_checkpoint_event_time").isNull()
        )
        .count()
    )

    if invalid_count:

        raise ValueError(
            f"{TABLE_NAME} contains {invalid_count} "
            "records with null event_id or invalid event_time."
        )

    print(
        f"Source validation passed: {TABLE_NAME}"
    )

    print(
        f"Original source columns: {source_df.columns}"
    )


    # --------------------------------------------------------
    # 5.4 Create checkpoint table if necessary
    # --------------------------------------------------------

    ensure_delta_table(
        CHECKPOINT_TABLE,
        checkpoint_schema
    )


    # --------------------------------------------------------
    # 5.5 Select pending records
    # --------------------------------------------------------

    already_sent = (
        spark.table(CHECKPOINT_TABLE)
        .filter(
            F.col("table_name") == TABLE_NAME
        )
        .select("event_id")
        .distinct()
    )

    pending = (
        source_df
        .join(
            already_sent,
            on="event_id",
            how="left_anti"
        )
        .orderBy("_checkpoint_event_time")
    )

    if MAX_RECORDS_PER_TABLE > 0:

        pending = pending.limit(
            int(MAX_RECORDS_PER_TABLE)
        )

    rows = pending.collect()

    selected_count = len(rows)

    print(
        f"{TABLE_NAME}: {selected_count} pending records selected."
    )


    # --------------------------------------------------------
    # 5.6 Configure Kafka producer
    # --------------------------------------------------------

    producer_config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVER,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": CONNECTION_STRING,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 300000
    }

    producer = Producer(producer_config)


    # --------------------------------------------------------
    # 5.7 Publish original source records to Eventstream
    # --------------------------------------------------------

    try:

        for row in rows:

            row_data = row.asDict(recursive=True)

            # Remove the internal checkpoint-only column.
            # It must not be sent to Eventstream.

            checkpoint_event_time = row_data.pop(
                "_checkpoint_event_time"
            )

            # Preserve every original source column.
            # Add only target_table and stream_batch_id.

            event_payload = {
                key: to_json_value(value)
                for key, value in row_data.items()
            }

            event_payload.update({
                "target_table": TABLE_NAME,
                "stream_batch_id": STREAM_BATCH_ID
            })

            event_id = str(event_payload["event_id"])

            producer_event = json.dumps(
                event_payload,
                default=str
            )

            while True:

                try:

                    producer.produce(
                        topic=KAFKA_TOPIC,
                        key=event_id,
                        value=producer_event,
                        callback=delivery_callback(
                            event_id,
                            checkpoint_event_time
                        )
                    )

                    break

                except BufferError:

                    producer.poll(1)

            producer.poll(0)

            if EVENTS_PER_SECOND > 0:

                time.sleep(
                    1.0 / EVENTS_PER_SECOND
                )

    finally:

        # Wait for delivery callbacks.

        remaining = producer.flush(310)

        if remaining:

            delivery_errors.append(
                f"{remaining} Kafka messages remain unconfirmed."
            )


    # --------------------------------------------------------
    # 5.8 Record acknowledged event count
    # --------------------------------------------------------

    acknowledged_count = len(checkpoint_rows)


except Exception as e:

    status = "Failed"

    execution_errors.append(str(e))

    print(
        f"NB_03 error: {str(e)}"
    )


finally:

    # ========================================================
    # 6. SAVE SUCCESSFUL CHECKPOINTS
    # ========================================================

    if checkpoint_rows:

        try:

            ensure_delta_table(
                CHECKPOINT_TABLE,
                checkpoint_schema
            )

            checkpoint_df = spark.createDataFrame(
                checkpoint_rows,
                checkpoint_schema
            )

            (
                checkpoint_df
                .write.format("delta")
                .mode("append")
                .saveAsTable(CHECKPOINT_TABLE)
            )

            print(
                f"Checkpoint records saved: {len(checkpoint_rows)}"
            )

        except Exception as e:

            status = "Failed"

            execution_errors.append(
                f"Checkpoint write failed: {str(e)}"
            )

    acknowledged_count = len(checkpoint_rows)


    # ========================================================
    # 7. SAVE STREAMING EXECUTION LOG
    # ========================================================

    END_UTC = utc_now()

    all_errors = execution_errors + delivery_errors

    error_message = "; ".join(all_errors) or None

    if delivery_errors or execution_errors:

        status = "Failed"

    try:

        ensure_delta_table(
            STREAMING_LOG_TABLE,
            streaming_log_schema
        )

        streaming_log_row = [(
            RUN_ID,
            str(TABLE_NAME or ""),
            str(EVENT_TYPE or ""),
            START_UTC,
            END_UTC,
            int(selected_count),
            int(acknowledged_count),
            status,
            error_message
        )]

        (
            spark.createDataFrame(
                streaming_log_row,
                streaming_log_schema
            )
            .write.format("delta")
            .mode("append")
            .saveAsTable(STREAMING_LOG_TABLE)
        )

        print(
            "StreamingExecutionLog updated."
        )

    except Exception as e:

        status = "Failed"

        execution_errors.append(
            f"StreamingExecutionLog write failed: {str(e)}"
        )


    # ========================================================
    # 8. SAVE COMMON NOTEBOOK EXECUTION LOG
    # ========================================================

    all_errors = execution_errors + delivery_errors

    error_message = "; ".join(all_errors) or None

    try:

        ensure_delta_table(
            NOTEBOOK_LOG_TABLE,
            notebook_log_schema
        )

        notebook_log_row = [(
            NOTEBOOK_RUN_ID,
            str(PIPELINE_RUN_ID),
            PIPELINE_NAME,
            NOTEBOOK_NAME,
            START_UTC.replace(
                tzinfo=timezone.utc
            ).isoformat(),
            utc_now().replace(
                tzinfo=timezone.utc
            ).isoformat(),
            status,
            error_message,
            str(SOURCE_SYSTEM_NAME or "")
        )]

        (
            spark.createDataFrame(
                notebook_log_row,
                notebook_log_schema
            )
            .write.format("delta")
            .mode("append")
            .saveAsTable(NOTEBOOK_LOG_TABLE)
        )

        print(
            "NotebookExecutionLog updated."
        )

    except Exception as e:

        status = "Failed"

        execution_errors.append(
            f"NotebookExecutionLog write failed: {str(e)}"
        )


# ============================================================
# 9. FINAL RESULT
# ============================================================

print({
    "table": TABLE_NAME,
    "event_type": EVENT_TYPE,
    "selected": selected_count,
    "acknowledged": acknowledged_count,
    "stream_batch_id": STREAM_BATCH_ID,
    "run_id": RUN_ID,
    "notebook_run_id": NOTEBOOK_RUN_ID,
    "pipeline_run_id": PIPELINE_RUN_ID,
    "status": status,
    "errors": execution_errors + delivery_errors
})

if status == "Failed":

    raise RuntimeError(
        "NB_03 execution failed. Check StreamingExecutionLog "
        "and NotebookExecutionLog. "
        + "; ".join(execution_errors + delivery_errors)
    )

print(
    "NB_03_Stream_One_Table completed successfully."
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
