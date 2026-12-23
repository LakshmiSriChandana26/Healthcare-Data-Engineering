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
# META       "environmentId": "d5baa3ba-4d2f-43c7-a6a6-ad84ac906e0f",
# META       "workspaceId": "aacb6658-6603-4177-bb37-3122154ffc6f"
# META     }
# META   }
# META }

# CELL ********************


# ============================================================
# NB_06_Eventstream_To_Eventhouse
#
# Fabric Eventstream Kafka Consumer
#             |
#             v
# Metadata-driven Eventhouse Router
#             |
#             v
# Dynamic Flattening and Schema Evolution
#             |
#             v
# Separate Eventhouse Destination Tables
#
# Continuous standalone Kafka consumer.
# No Healthcare_Staging dependency.
# No native Eventstream notebook parameters.
# No maximum message count.
# No idle-timeout shutdown.
# ============================================================

import json
import re
import time
import math
import pandas as pd

from collections import defaultdict
from datetime import datetime, date
from decimal import Decimal

from confluent_kafka import (
    Consumer,
    KafkaException,
    TopicPartition
)

from azure.kusto.data import (
    KustoClient,
    KustoConnectionStringBuilder
)

# ============================================================
# 1. CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = (
    "esehpn24gmwt5nu9njkq21.servicebus.windows.net:9093"
)

KAFKA_TOPIC = "esehpn24gmwt5nu9njkq21_eh"

KAFKA_USERNAME = "$ConnectionString"

# IMPORTANT:
# Generate a NEW SAS connection string after rotating
# the previously exposed key.
KAFKA_PASSWORD = ""

KAFKA_GROUP_ID = "HealthcareEventhouseRouter"

KUSTO_CLUSTER = (
    "https://trd-j65apwax38kxmqg24z.z6.kusto.fabric.microsoft.com"
)

KUSTO_DATABASE = "EH_Healthcare_Events"

METADATA_FILE = (
    "/lakehouse/default/Files/"
    "healthcare_fabric_streaming_poc/config/"
    "Healthcare_Streaming_Metadata_Config.xlsx"
)

METADATA_SHEET = "SourceConfig"

SOURCE_SYSTEM_NAME = "HealthcareLakehouseFiles"

# Batch flush threshold only.
# This is NOT a total message processing limit.
BATCH_SIZE = 200

# Polling interval in seconds.
POLL_TIMEOUT_SECONDS = 2

# Retry delay when Eventhouse writing fails.
RETRY_DELAY_SECONDS = 5

# Eventhouse controls.
CHECK_EXISTING_EVENT_IDS = True
CREATE_MISSING_TABLES = True
EVOLVE_TABLE_SCHEMAS = True

# ============================================================
# 2. VALIDATE CONFIGURATION
# ============================================================

if (
    not KAFKA_PASSWORD
    or KAFKA_PASSWORD.startswith("<")
):
    raise ValueError(
        "Configure the newly rotated Kafka SAS connection string."
    )

required_config = {
    "KAFKA_BOOTSTRAP_SERVERS": KAFKA_BOOTSTRAP_SERVERS,
    "KAFKA_TOPIC": KAFKA_TOPIC,
    "KAFKA_USERNAME": KAFKA_USERNAME,
    "KUSTO_CLUSTER": KUSTO_CLUSTER,
    "KUSTO_DATABASE": KUSTO_DATABASE
}

for name, value in required_config.items():
    if not value:
        raise ValueError(f"{name} is missing.")

print("Configuration validated.")

# ============================================================
# 3. CONNECT TO EVENTHOUSE
# ============================================================

kusto_token = notebookutils.credentials.getToken("kusto")

kcsb = (
    KustoConnectionStringBuilder
    .with_aad_application_token_authentication(
        KUSTO_CLUSTER,
        kusto_token
    )
)

kusto_client = KustoClient(kcsb)

print("Eventhouse connection initialized.")

# ============================================================
# 4. READ ACTIVE EXCEL METADATA
# ============================================================

metadata = pd.read_excel(
    METADATA_FILE,
    sheet_name=METADATA_SHEET
)

metadata.columns = (
    metadata.columns.astype(str).str.strip()
)

required_metadata_columns = [
    "SourceSystemName",
    "TargetRawTableName",
    "IsActive"
]

missing_columns = [
    column
    for column in required_metadata_columns
    if column not in metadata.columns
]

if missing_columns:
    raise ValueError(
        f"Missing Excel metadata columns: {missing_columns}"
    )

metadata["SourceSystemName"] = (
    metadata["SourceSystemName"]
    .fillna("")
    .astype(str)
    .str.strip()
)

metadata["TargetRawTableName"] = (
    metadata["TargetRawTableName"]
    .fillna("")
    .astype(str)
    .str.strip()
)

metadata["IsActive"] = (
    metadata["IsActive"]
    .astype(str)
    .str.strip()
    .str.lower()
    .isin(["true", "1", "yes"])
)

metadata = metadata[
    metadata["IsActive"]
    & metadata["TargetRawTableName"].ne("")
]

if SOURCE_SYSTEM_NAME is not None:
    metadata = metadata[
        metadata["SourceSystemName"] == SOURCE_SYSTEM_NAME
    ]

metadata = metadata.drop_duplicates(
    subset=["TargetRawTableName"]
)

allowed_tables = set(
    metadata["TargetRawTableName"].tolist()
)

if not allowed_tables:
    raise RuntimeError(
        "No active destination tables found in Excel metadata."
    )

print("Active destination tables:")
for table in sorted(allowed_tables):
    print(" -", table)

# ============================================================
# 5. VALIDATE AND NORMALIZE IDENTIFIERS
# ============================================================

def validate_identifier(name):

    name = str(name).strip()

    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        name
    ):
        raise ValueError(
            f"Invalid Kusto identifier: {name}"
        )

    return name


def safe_column_name(name):

    name = re.sub(
        r"[^A-Za-z0-9_]",
        "_",
        str(name).strip()
    )

    if not name:
        name = "unnamed_column"

    if name[0].isdigit():
        name = "c_" + name

    return validate_identifier(name)


for table in allowed_tables:
    validate_identifier(table)

# ============================================================
# 6. FLATTEN NESTED EVENT DATA
# ============================================================

def flatten_dict(data, prefix):

    output = {}

    if not isinstance(data, dict):
        return output

    for key, value in data.items():

        safe_key = safe_column_name(key)
        column_name = f"{prefix}_{safe_key}"

        if isinstance(value, dict):

            output.update(
                flatten_dict(value, column_name)
            )

        elif isinstance(value, (list, tuple)):

            # Preserve arrays as Kusto dynamic values.
            output[column_name] = value

        else:

            output[column_name] = value

    return output


def flatten_event(event):

    output = {}

    for key, value in event.items():

        safe_key = safe_column_name(key)

        if key == "payload" and isinstance(value, dict):

            output.update(
                flatten_dict(value, "payload")
            )

        elif isinstance(value, dict):

            output.update(
                flatten_dict(value, safe_key)
            )

        else:

            output[safe_key] = value

    return output

# ============================================================
# 7. NORMALIZE VALUES FOR JSON
# ============================================================

def normalize_value(value):

    if value is None:
        return None

    if isinstance(value, dict):
        return {
            str(key): normalize_value(item)
            for key, item in value.items()
        }

    if isinstance(value, (list, tuple)):
        return [
            normalize_value(item)
            for item in value
        ]

    if isinstance(value, (datetime, date)):
        return value.isoformat()

    if isinstance(value, Decimal):
        return float(value)

    if isinstance(value, float) and not math.isfinite(value):
        return None

    if hasattr(value, "item"):
        try:
            return normalize_value(value.item())
        except Exception:
            pass

    return value


# ============================================================
# 8. INFER KUSTO DATA TYPES
# ============================================================

def infer_kusto_type(column, values):

    non_null = [
        value
        for value in values
        if value is not None
    ]

    if not non_null:
        return "string"

    if column == "event_time":
        return "datetime"

    if column == "is_generated":
        return "bool"

    if any(
        isinstance(value, (dict, list, tuple))
        for value in non_null
    ):
        return "dynamic"

    if all(
        isinstance(value, bool)
        for value in non_null
    ):
        return "bool"

    if all(
        isinstance(value, int)
        and not isinstance(value, bool)
        for value in non_null
    ):
        return "long"

    if all(
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        for value in non_null
    ):
        return "real"

    return "string"


def infer_batch_schema(records):

    columns = defaultdict(list)

    for record in records:
        for column, value in record.items():
            columns[column].append(value)

    schema = {}

    for column, values in columns.items():

        schema[column] = infer_kusto_type(
            column,
            values
        )

    if "event_id" not in schema:
        raise ValueError(
            "event_id is required in the destination schema."
        )

    return schema

# ============================================================
# 9. EVENTHOUSE TABLE DISCOVERY
# ============================================================

schema_cache = {}


def get_destination_schema(table_name):

    table_name = validate_identifier(table_name)

    if table_name in schema_cache:
        return schema_cache[table_name]

    # Check whether the table exists first.
    table_check = kusto_client.execute_mgmt(
        KUSTO_DATABASE,
        (
            ".show tables "
            f"| where TableName == '{table_name}'"
        )
    )

    table_exists = (
        table_check.primary_results[0].rows_count > 0
    )

    if not table_exists:
        schema_cache[table_name] = {}
        return {}

    response = kusto_client.execute_mgmt(
        KUSTO_DATABASE,
        f".show table {table_name} schema"
    )

    schema = {}

    for row in response.primary_results[0]:

        column_name = str(row["ColumnName"])
        column_type = str(row["ColumnType"]).lower()

        schema[column_name] = column_type

    schema_cache[table_name] = schema

    return schema

# ============================================================
# 10. CREATE OR EVOLVE EVENTHOUSE TABLE
# ============================================================

def create_or_evolve_table(table_name, records):

    table_name = validate_identifier(table_name)

    inferred_schema = infer_batch_schema(records)

    existing_schema = get_destination_schema(
        table_name
    )

    # --------------------------------------------------------
    # Create missing destination table.
    # --------------------------------------------------------

    if not existing_schema:

        if not CREATE_MISSING_TABLES:
            raise RuntimeError(
                f"Eventhouse table does not exist: {table_name}"
            )

        definitions = ", ".join(
            f"{validate_identifier(column)}:{column_type}"
            for column, column_type in inferred_schema.items()
        )

        command = (
            f".create-merge table {table_name} "
            f"({definitions})"
        )

        kusto_client.execute_mgmt(
            KUSTO_DATABASE,
            command
        )

        schema_cache.pop(table_name, None)

        existing_schema = get_destination_schema(
            table_name
        )

        print(
            f"Created Eventhouse table: {table_name}"
        )

    # --------------------------------------------------------
    # Evolve existing table.
    # --------------------------------------------------------

    else:

        if "event_id" not in existing_schema:
            raise RuntimeError(
                f"{table_name} must contain event_id."
            )

        new_columns = {
            column: column_type
            for column, column_type in inferred_schema.items()
            if column not in existing_schema
        }

        if new_columns:

            if not EVOLVE_TABLE_SCHEMAS:
                raise RuntimeError(
                    f"New columns detected in {table_name}: "
                    f"{list(new_columns)}"
                )

            definitions = ", ".join(
                f"{validate_identifier(column)}:{column_type}"
                for column, column_type in new_columns.items()
            )

            command = (
                f".alter-merge table {table_name} "
                f"({definitions})"
            )

            kusto_client.execute_mgmt(
                KUSTO_DATABASE,
                command
            )

            schema_cache.pop(table_name, None)

            existing_schema = get_destination_schema(
                table_name
            )

            print(
                f"Schema evolved: {table_name} "
                f"+ {list(new_columns)}"
            )

    if not existing_schema:
        raise RuntimeError(
            f"Could not discover schema for {table_name}."
        )

    return existing_schema

# ============================================================
# 11. BUILD EVENTHOUSE APPEND QUERY
# ============================================================

def build_append_query(table_name, records, schema):

    table_name = validate_identifier(table_name)

    dynamic_records = []

    for record in records:

        selected_record = {
            column: normalize_value(record.get(column))
            for column in schema
        }

        dynamic_records.append(
            "dynamic("
            + json.dumps(
                selected_record,
                default=str,
                ensure_ascii=False,
                allow_nan=False
            )
            + ")"
        )

    rows = ",\n".join(dynamic_records)

    projections = []

    for column, column_type in schema.items():

        source = f"row[{json.dumps(column)}]"

        if column_type == "dynamic":
            expression = source

        elif column_type == "datetime":
            expression = f"todatetime({source})"

        elif column_type in ("bool", "boolean"):
            expression = f"tobool({source})"

        elif column_type in ("long", "int", "int64"):
            expression = f"tolong({source})"

        elif column_type in ("real", "double", "decimal"):
            expression = f"toreal({source})"

        elif column_type == "guid":
            expression = f"toguid({source})"

        elif column_type == "timespan":
            expression = f"totimespan({source})"

        else:
            expression = f"tostring({source})"

        projections.append(
            f"{expression} as {validate_identifier(column)}"
        )

    projection_sql = ", ".join(projections)

    query = f"""
    let Incoming =
        datatable(row:dynamic)
        [
            {rows}
        ]
        | extend event_id = tostring(row["event_id"])
        | where isnotempty(event_id)
        | summarize row=take_any(row) by event_id;

    Incoming
    | join kind=leftanti (
        {table_name}
        | where isnotempty(event_id)
        | distinct event_id
    ) on event_id
    | project {projection_sql}
    """

    if CHECK_EXISTING_EVENT_IDS:

        return (
            f".append table {table_name} <| "
            f"{query}"
        )

    # Without duplicate checking, append incoming rows directly.
    direct_query = f"""
    datatable(row:dynamic)
    [
        {rows}
    ]
    | project {projection_sql}
    """

    return (
        f".append table {table_name} <| "
        f"{direct_query}"
    )

# ============================================================
# 12. WRITE BATCH TO EVENTHOUSE
# ============================================================

def write_to_eventhouse(target_table, records):

    target_table = str(target_table).strip()

    if target_table not in allowed_tables:
        raise ValueError(
            f"Destination not registered in active metadata: "
            f"{target_table}"
        )

    if not records:
        return 0

    schema = create_or_evolve_table(
        target_table,
        records
    )

    command = build_append_query(
        target_table,
        records,
        schema
    )

    kusto_client.execute_mgmt(
        KUSTO_DATABASE,
        command
    )

    return len(records)

# ============================================================
# 13. INITIALIZE KAFKA CONSUMER
# ============================================================

consumer_config = {

    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,

    "security.protocol": "SASL_SSL",
    "sasl.mechanism": "PLAIN",

    "sasl.username": KAFKA_USERNAME,
    "sasl.password": KAFKA_PASSWORD,

    "group.id": KAFKA_GROUP_ID,

    "auto.offset.reset": "earliest",

    "enable.auto.commit": False,
    "enable.auto.offset.store": False
}

consumer = Consumer(consumer_config)

consumer.subscribe([KAFKA_TOPIC])

print("Kafka consumer subscribed:", KAFKA_TOPIC)

# ============================================================
# 14. PROCESS AND ROUTE BATCH
# ============================================================

def process_batch(messages):

    grouped_records = defaultdict(list)

    for msg in messages:

        event = json.loads(
            msg.value().decode("utf-8")
        )

        target_table = event.get("target_table")

        if not target_table:
            raise ValueError(
                "Incoming event does not contain target_table."
            )

        target_table = str(target_table).strip()

        if target_table not in allowed_tables:
            raise ValueError(
                f"Unknown or inactive destination: {target_table}"
            )

        if not event.get("event_id"):
            raise ValueError(
                "Incoming event does not contain event_id."
            )

        flattened = flatten_event(event)

        grouped_records[target_table].append(
            flattened
        )

    batch_results = {}

    # Each destination is written separately.
    for target_table, records in grouped_records.items():

        written = write_to_eventhouse(
            target_table,
            records
        )

        batch_results[target_table] = written

        print(
            f"{target_table}: "
            f"{written} events processed"
        )

    return batch_results

# ============================================================
# 15. COMMIT KAFKA OFFSETS AFTER SUCCESSFUL WRITES
# ============================================================

def commit_batch_offsets(messages):

    offsets = {}

    for msg in messages:

        key = (
            msg.topic(),
            msg.partition()
        )

        next_offset = msg.offset() + 1

        offsets[key] = max(
            offsets.get(key, 0),
            next_offset
        )

    commit_offsets = [
        TopicPartition(
            topic,
            partition,
            offset
        )
        for (
            topic,
            partition
        ), offset in offsets.items()
    ]

    consumer.commit(
        offsets=commit_offsets,
        asynchronous=False
    )

# ============================================================
# 16. FLUSH PENDING BATCH
# ============================================================

total_consumed = 0
total_successful = 0
total_failed_attempts = 0
total_batches = 0

def flush_pending_batch(pending_messages):

    global total_consumed
    global total_successful
    global total_failed_attempts
    global total_batches

    if not pending_messages:
        return

    batch_count = len(pending_messages)

    print(
        f"\nProcessing batch containing {batch_count} messages..."
    )

    # Retry indefinitely until the Eventhouse write succeeds.
    # Kafka offsets remain uncommitted during retries.
    while True:

        try:

            results = process_batch(
                pending_messages
            )

            # Commit only after all destination writes succeed.
            commit_batch_offsets(
                pending_messages
            )

            total_consumed += batch_count
            total_successful += batch_count
            total_batches += 1

            print(
                f"Batch committed successfully. "
                f"Batch size: {batch_count}"
            )

            print("Destination results:", results)

            pending_messages.clear()

            break

        except Exception as error:

            total_failed_attempts += 1

            print(
                "\nEventhouse batch processing failed."
            )

            print("Error:", str(error))

            print(
                "Kafka offsets have not been committed. "
                "Retrying the pending batch..."
            )

            time.sleep(RETRY_DELAY_SECONDS)

# ============================================================
# 17. CONTINUOUS EVENTSTREAM CONSUMER
# ============================================================

pending_messages = []

print("\n==========================================")
print("NB_06 CONTINUOUS CONSUMER STARTED")
print("Waiting for Eventstream messages...")
print("==========================================\n")

try:

    # No maximum message count.
    # No idle-timeout exit.
    while True:

        msg = consumer.poll(
            POLL_TIMEOUT_SECONDS
        )

        # ----------------------------------------------------
        # No message currently available.
        # Flush pending messages instead of waiting forever
        # for a full batch.
        # ----------------------------------------------------

        if msg is None:

            if pending_messages:
                flush_pending_batch(
                    pending_messages
                )

            continue

        # ----------------------------------------------------
        # Kafka error.
        # ----------------------------------------------------

        if msg.error():

            raise KafkaException(
                msg.error()
            )

        # ----------------------------------------------------
        # Add new message to pending batch.
        # ----------------------------------------------------

        pending_messages.append(msg)

        # ----------------------------------------------------
        # Flush when the batch threshold is reached.
        # This does not stop the consumer.
        # ----------------------------------------------------

        if len(pending_messages) >= BATCH_SIZE:

            flush_pending_batch(
                pending_messages
            )

except KeyboardInterrupt:

    print(
        "\nConsumer interrupted. "
        "Flushing pending messages before shutdown."
    )

    if pending_messages:
        flush_pending_batch(
            pending_messages
        )

finally:

    consumer.close()

    print("\nKafka consumer closed.")

# ============================================================
# 18. EXECUTION SUMMARY
# ============================================================

print("\n========== EXECUTION SUMMARY ==========")

print("Successfully processed messages:", total_successful)
print("Completed batches:", total_batches)
print("Failed batch attempts:", total_failed_attempts)

print("NB_06 consumer stopped.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
