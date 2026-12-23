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
# NB_04_Route_Events_To_Eventhouse
#
# Metadata-driven Eventhouse routing and payload flattening
#
# Responsibilities:
# 1. Read active destination tables from metadata
# 2. Check which tables have eligible staging events
# 3. Skip tables without eligible events
# 4. Verify only destinations that have events
# 5. Discover payload JSON paths for available tables
# 6. Flatten payload properties dynamically
# 7. Convert values to destination Kusto types
# 8. Deduplicate using event_id
# 9. Append into existing Eventhouse tables
# 10. Verify routed events
# 11. Maintain Lakehouse routing checkpoints
#
# NB_04 does not create or alter Eventhouse tables.
# NB_05 remains responsible for schema provisioning.
# ============================================================


# ------------------------------------------------------------
# 1. CONFIGURATION
# ------------------------------------------------------------

KUSTO_CLUSTER_URI = (
    "https://trd-j65apwax38kxmqg24z.z6.kusto.fabric.microsoft.com"
)

KUSTO_DATABASE = "EH_Healthcare_Events"

STAGING_TABLE = "Healthcare_Staging"

METADATA_TABLE = "Meta_SourceConfig"

CHECKPOINT_TABLE = "EventhouseRoutingCheckpoint"

SOURCE_SYSTEM_NAME = "HealthcareLakehouseFiles"

WATERMARK_OVERLAP_MINUTES = 5

MAX_TABLES_PER_RUN = 0

# Maximum staging records inspected per active destination.
PAYLOAD_SAMPLE_SIZE = 50000

# 0 = process all active metadata tables.


# ------------------------------------------------------------
# 2. IMPORTS
# ------------------------------------------------------------

import re
import json

from datetime import datetime, timezone, timedelta

from azure.kusto.data import (
    KustoClient,
    KustoConnectionStringBuilder
)

from pyspark.sql import functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType
)


# ------------------------------------------------------------
# 3. AUTHENTICATION
# ------------------------------------------------------------

token = notebookutils.credentials.getToken("kusto")

if not token:
    raise RuntimeError(
        "Fabric could not generate a Kusto access token."
    )

kcsb = (
    KustoConnectionStringBuilder
    .with_aad_user_token_authentication(
        KUSTO_CLUSTER_URI,
        token
    )
)

kusto_client = KustoClient(kcsb)

print("Kusto authentication initialized.")


# ------------------------------------------------------------
# 4. COMMON HELPERS
# ------------------------------------------------------------

SAFE_IDENTIFIER = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*$"
)


def validate_identifier(name):

    name = str(name or "").strip()

    if not SAFE_IDENTIFIER.fullmatch(name):
        raise ValueError(
            f"Invalid identifier: {name!r}"
        )

    return name


def escape_kusto_string(value):

    return (
        str(value)
        .replace("\\", "\\\\")
        .replace('"', '\\"')
    )


def execute_mgmt(command):

    return kusto_client.execute_mgmt(
        KUSTO_DATABASE,
        command
    )


def execute_query(query):

    return kusto_client.execute(
        KUSTO_DATABASE,
        query
    )


def get_scalar(query):

    result = execute_query(query)

    if not result.primary_results:
        raise RuntimeError(
            "Kusto query returned no result."
        )

    result_table = result.primary_results[0]

    if not result_table.rows:
        return 0

    return result_table.rows[0][0]


# ------------------------------------------------------------
# 5. EVENTHOUSE DESTINATION SCHEMA
# ------------------------------------------------------------

def get_kusto_schema(table_name):

    table_name = validate_identifier(table_name)

    result = execute_mgmt(
        f".show table {table_name} schema as json"
    )

    if not result.primary_results:
        raise RuntimeError(
            f"Schema unavailable for {table_name}"
        )

    result_table = result.primary_results[0]

    column_names = [
        column.column_name
        for column in result_table.columns
    ]

    if "Schema" not in column_names:
        raise RuntimeError(
            f"Schema JSON unavailable for {table_name}"
        )

    schema_json = result_table.rows[0][
        column_names.index("Schema")
    ]

    schema_data = (
        json.loads(schema_json)
        if isinstance(schema_json, str)
        else schema_json
    )

    columns = schema_data.get(
        "OrderedColumns",
        []
    )

    if not columns:
        raise RuntimeError(
            f"No columns found in {table_name}"
        )

    return columns


def verify_existing_destination(table_name):

    columns = get_kusto_schema(table_name)

    column_names = {
        column["Name"]
        for column in columns
    }

    if "event_id" not in column_names:
        raise RuntimeError(
            f"{table_name} does not contain event_id."
        )

    event_id_type = next(
        column["CslType"].lower()
        for column in columns
        if column["Name"] == "event_id"
    )

    if event_id_type != "string":
        raise RuntimeError(
            f"{table_name}.event_id must be string."
        )

    print(
        f"Verified destination: {table_name}, "
        f"{len(columns)} columns"
    )

    return columns


# ------------------------------------------------------------
# 6. PAYLOAD JSON PATH DISCOVERY
# ------------------------------------------------------------

def parse_dynamic_json(value):

    if value is None:
        return None

    if isinstance(value, (dict, list)):
        return value

    if isinstance(value, str):

        try:
            return json.loads(value)

        except Exception:
            return None

    return None


def discover_payload_paths(payload):

    discovered = {}
    collisions = {}

    def walk(value, path):

        if isinstance(value, dict):

            for key, child in value.items():

                key = str(key)

                current_path = path + [key]

                flattened_name = (
                    "payload_" +
                    "_".join(current_path)
                )

                if isinstance(child, dict):

                    walk(
                        child,
                        current_path
                    )

                else:

                    if flattened_name in discovered:

                        if discovered[flattened_name] != current_path:

                            collisions.setdefault(
                                flattened_name,
                                []
                            ).append(current_path)

                    else:

                        discovered[
                            flattened_name
                        ] = current_path

    walk(payload, [])

    if collisions:
        raise RuntimeError(
            "Ambiguous flattened payload names: "
            f"{collisions}"
        )

    return discovered


def get_payload_path_mapping(target):

    target_literal = escape_kusto_string(target)

    query = f"""

{STAGING_TABLE}

| where target_table == "{target_literal}"

| where isnotnull(payload)

| project payload

| take {PAYLOAD_SAMPLE_SIZE}

"""

    result = execute_query(query)

    if not result.primary_results:
        raise RuntimeError(
            f"Could not inspect staging payloads for {target}."
        )

    result_table = result.primary_results[0]

    column_names = [
        column.column_name
        for column in result_table.columns
    ]

    if "payload" not in column_names:
        raise RuntimeError(
            "Payload column missing from staging query."
        )

    payload_index = column_names.index("payload")

    path_mapping = {}

    for row in result_table.rows:

        payload = parse_dynamic_json(
            row[payload_index]
        )

        if not isinstance(payload, dict):
            continue

        discovered = discover_payload_paths(
            payload
        )

        for column_name, path in discovered.items():

            if column_name in path_mapping:

                if path_mapping[column_name] != path:
                    raise RuntimeError(
                        f"Ambiguous JSON path for "
                        f"{column_name} in {target}."
                    )

            else:

                path_mapping[column_name] = path

    if not path_mapping:
        raise RuntimeError(
            f"No payload properties discovered for {target}. "
            "The table has eligible events, but no usable "
            "payload properties were found."
        )

    print(
        f"Discovered {len(path_mapping)} payload paths "
        f"for {target}."
    )

    return path_mapping


# ------------------------------------------------------------
# 7. FLATTENING AND TYPE CONVERSION
# ------------------------------------------------------------

def build_payload_expression(path):

    expression = "payload"

    for part in path:

        escaped_part = (
            str(part)
            .replace("\\", "\\\\")
            .replace('"', '\\"')
        )

        expression += f'["{escaped_part}"]'

    return expression


def get_source_expression(
    column_name,
    column_type,
    staging_column_names,
    payload_path_mapping
):

    column_name = validate_identifier(
        column_name
    )

    column_type = str(
        column_type
    ).lower()

    if column_name == "payload":

        expression = "payload"

    elif column_name in payload_path_mapping:

        expression = build_payload_expression(
            payload_path_mapping[column_name]
        )

    elif column_name in staging_column_names:

        expression = column_name

    else:

        raise ValueError(
            f"Cannot resolve destination column "
            f"'{column_name}'. It is neither a staging "
            "column nor a discovered payload property."
        )

    type_mapping = {

        "string": f"tostring({expression})",

        "datetime": f"todatetime({expression})",

        "bool": f"tobool({expression})",

        "long": f"tolong({expression})",

        "int": f"toint({expression})",

        "real": f"toreal({expression})",

        "double": f"todouble({expression})",

        "decimal": f"todecimal({expression})",

        "dynamic": f"todynamic({expression})",

        "guid": f"toguid({expression})",

        "timespan": f"totimespan({expression})"

    }

    if column_type not in type_mapping:
        raise ValueError(
            f"Unsupported Kusto type '{column_type}' "
            f"for destination column '{column_name}'."
        )

    return type_mapping[column_type]


def build_projection(
    destination_columns,
    staging_column_names,
    payload_path_mapping
):

    projections = []

    for column in destination_columns:

        column_name = validate_identifier(
            column["Name"]
        )

        column_type = column["CslType"]

        expression = get_source_expression(
            column_name,
            column_type,
            staging_column_names,
            payload_path_mapping
        )

        projections.append(
            f"{column_name} = {expression}"
        )

    return ",\n    ".join(projections)


# ------------------------------------------------------------
# 8. VERIFY STAGING TABLE
# ------------------------------------------------------------

STAGING_TABLE = validate_identifier(
    STAGING_TABLE
)

staging_schema = get_kusto_schema(
    STAGING_TABLE
)

staging_column_names = {
    column["Name"]
    for column in staging_schema
}

required_staging_columns = {
    "event_id",
    "target_table",
    "event_time",
    "payload"
}

missing_columns = (
    required_staging_columns -
    staging_column_names
)

if missing_columns:
    raise RuntimeError(
        f"Staging table missing columns: "
        f"{sorted(missing_columns)}"
    )

print("Staging table verified.")

print(
    "Staging columns:",
    sorted(staging_column_names)
)


# ------------------------------------------------------------
# 9. READ ACTIVE DESTINATION TABLES FROM METADATA
# ------------------------------------------------------------

metadata_df = spark.table(
    METADATA_TABLE
)

required_metadata_columns = {
    "SourceSystemName",
    "TargetRawTableName",
    "IsActive"
}

missing_metadata = (
    required_metadata_columns -
    set(metadata_df.columns)
)

if missing_metadata:
    raise RuntimeError(
        f"Metadata missing columns: "
        f"{sorted(missing_metadata)}"
    )


active_tables_df = (

    metadata_df

    .filter(

        F.lower(
            F.trim(
                F.col("IsActive").cast("string")
            )
        ).isin(
            "true",
            "1",
            "y",
            "yes"
        )

    )

    .filter(

        F.trim(
            F.col("SourceSystemName")
        ) == SOURCE_SYSTEM_NAME

    )

    .select(

        F.trim(
            F.col("TargetRawTableName")
        ).alias("TargetRawTableName")

    )

    .filter(
        F.col("TargetRawTableName").isNotNull()
    )

    .filter(
        F.col("TargetRawTableName") != ""
    )

    .distinct()

    .orderBy("TargetRawTableName")

)


if MAX_TABLES_PER_RUN > 0:

    active_tables_df = active_tables_df.limit(
        MAX_TABLES_PER_RUN
    )


target_tables = [

    validate_identifier(
        row["TargetRawTableName"]
    )

    for row in active_tables_df.collect()

]


if not target_tables:
    raise RuntimeError(
        "No active destination tables found for "
        f"{SOURCE_SYSTEM_NAME}."
    )


print("")
print("Source system:", SOURCE_SYSTEM_NAME)
print("Active metadata destinations:", len(target_tables))
print("Tables:", target_tables)


# ------------------------------------------------------------
# 10. INITIALIZE ROUTING CHECKPOINT
# ------------------------------------------------------------

checkpoint_schema = StructType([

    StructField(
        "TargetTableName",
        StringType(),
        False
    ),

    StructField(
        "LastProcessedIngestionTime",
        TimestampType(),
        True
    ),

    StructField(
        "UpdatedAt",
        TimestampType(),
        True
    ),

    StructField(
        "Status",
        StringType(),
        True
    )

])


if not spark.catalog.tableExists(
    CHECKPOINT_TABLE
):

    spark.createDataFrame(
        [],
        checkpoint_schema
    ).write \
     .format("delta") \
     .mode("overwrite") \
     .saveAsTable(CHECKPOINT_TABLE)

    print(
        "Routing checkpoint initialized."
    )


checkpoint_df = spark.table(
    CHECKPOINT_TABLE
)


checkpoint_data = (

    checkpoint_df

    .filter(
        F.col("Status") == "Succeeded"
    )

    .groupBy("TargetTableName")

    .agg(

        F.max(
            "LastProcessedIngestionTime"
        ).alias("LastProcessedIngestionTime")

    )

    .collect()

)


checkpoint_rows = {

    row["TargetTableName"]:
    row["LastProcessedIngestionTime"]

    for row in checkpoint_data

}


# ------------------------------------------------------------
# 11. ROUTING HELPERS
# ------------------------------------------------------------

def build_time_filter(target, routing_cutoff):

    last_time = checkpoint_rows.get(target)

    cutoff_iso = routing_cutoff.strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    if last_time is not None:

        if last_time.tzinfo is None:

            last_time = last_time.replace(
                tzinfo=timezone.utc
            )

        start_time = (
            last_time -
            timedelta(
                minutes=WATERMARK_OVERLAP_MINUTES
            )
        )

        start_iso = start_time.strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

        time_filter = f"""
| where ingestion_time() >= datetime({start_iso})
| where ingestion_time() < datetime({cutoff_iso})
"""

        print(
            "Checkpoint overlap:",
            WATERMARK_OVERLAP_MINUTES,
            "minutes"
        )

    else:

        time_filter = f"""
| where ingestion_time() < datetime({cutoff_iso})
"""

        print(
            "Initial routing: reading available events."
        )

    return time_filter


def get_candidate_count(
    target,
    time_filter
):

    target_literal = escape_kusto_string(target)

    query = f"""

let CandidateEvents =

    {STAGING_TABLE}

    | where target_table == "{target_literal}"

    | where isnotempty(event_id)

    {time_filter}

    | summarize arg_max(ingestion_time(), *) by event_id;

CandidateEvents

| count

"""

    return int(
        get_scalar(query)
    )


# ------------------------------------------------------------
# 12. ROUTE ONLY TABLES WITH ELIGIBLE EVENTS
# ------------------------------------------------------------

routing_summary = []

destination_schemas = {}

verification_errors = {}


for target in target_tables:

    print("")
    print("=" * 65)
    print("Checking:", target)
    print("=" * 65)

    try:

        # ----------------------------------------------------
        # 12.1 CREATE CHECKPOINT WINDOW
        # ----------------------------------------------------

        routing_cutoff = datetime.now(
            timezone.utc
        )

        target_literal = escape_kusto_string(
            target
        )

        time_filter = build_time_filter(
            target,
            routing_cutoff
        )

        # ----------------------------------------------------
        # 12.2 CHECK STAGING AVAILABILITY FIRST
        # ----------------------------------------------------

        available_count = get_candidate_count(
            target,
            time_filter
        )

        print(
            "Eligible staging records:",
            available_count
        )

        # ----------------------------------------------------
        # 12.3 SKIP TABLES WITHOUT ELIGIBLE EVENTS
        # ----------------------------------------------------

        if available_count == 0:

            print(
                f"SKIPPED: No eligible staging events for {target}."
            )

            routing_summary.append(
                (target, "Skipped - No eligible events")
            )

            continue

        # ----------------------------------------------------
        # 12.4 VERIFY ONLY THE REQUIRED DESTINATION
        # ----------------------------------------------------

        destination_columns = (
            verify_existing_destination(target)
        )

        destination_schemas[target] = (
            destination_columns
        )

        # ----------------------------------------------------
        # 12.5 DISCOVER PAYLOAD PATHS FOR THIS TABLE
        # ----------------------------------------------------

        payload_path_mapping = (
            get_payload_path_mapping(target)
        )

        # ----------------------------------------------------
        # 12.6 BUILD DESTINATION PROJECTION
        # ----------------------------------------------------

        projection = build_projection(

            destination_columns,

            staging_column_names,

            payload_path_mapping

        )

        # ----------------------------------------------------
        # 12.7 COUNT EXPECTED NEW RECORDS
        # ----------------------------------------------------

        expected_query = f"""

let CandidateEvents =

    {STAGING_TABLE}

    | where target_table == "{target_literal}"

    | where isnotempty(event_id)

    {time_filter}

    | summarize arg_max(ingestion_time(), *) by event_id;

let ExistingEvents =

    {target}

    | where isnotempty(event_id)

    | distinct event_id;

CandidateEvents

| join kind=leftanti ExistingEvents on event_id

| summarize ExpectedNewRecords = count()

"""

        expected_count = int(
            get_scalar(expected_query)
        )

        print(
            "Expected new records:",
            expected_count
        )

        # ----------------------------------------------------
        # 12.8 APPEND ONLY WHEN NEW RECORDS EXIST
        # ----------------------------------------------------

        if expected_count > 0:

            append_command = f"""

.append {target} <|

let CandidateEvents =

    {STAGING_TABLE}

    | where target_table == "{target_literal}"

    | where isnotempty(event_id)

    {time_filter}

    | summarize arg_max(ingestion_time(), *) by event_id;

let ExistingEvents =

    {target}

    | where isnotempty(event_id)

    | distinct event_id;

CandidateEvents

| join kind=leftanti ExistingEvents on event_id

| project

    {projection}

"""

            execute_mgmt(
                append_command
            )

            print(
                "Append command completed."
            )

        else:

            print(
                "All eligible events already exist "
                "in the destination."
            )

        # ----------------------------------------------------
        # 12.9 VERIFY ROUTED EVENTS
        # ----------------------------------------------------

        verification_query = f"""

let CandidateEvents =

    {STAGING_TABLE}

    | where target_table == "{target_literal}"

    | where isnotempty(event_id)

    {time_filter}

    | summarize arg_max(ingestion_time(), *) by event_id;

let DestinationEvents =

    {target}

    | where isnotempty(event_id)

    | distinct event_id;

CandidateEvents

| join kind=leftanti DestinationEvents on event_id

| summarize MissingRecords = count()

"""

        missing_count = int(
            get_scalar(verification_query)
        )

        if missing_count > 0:

            raise RuntimeError(
                f"{missing_count} candidate records "
                f"are missing from {target} after append."
            )

        print(
            "Verification passed. Missing records:",
            missing_count
        )

        # ----------------------------------------------------
        # 12.10 UPDATE CHECKPOINT AFTER VERIFICATION
        # ----------------------------------------------------

        checkpoint_time = (
            routing_cutoff.replace(
                tzinfo=None
            )
        )

        updated_at = (
            datetime.now(timezone.utc)
            .replace(tzinfo=None)
        )

        checkpoint_record = spark.createDataFrame(

            [
                (
                    target,
                    checkpoint_time,
                    updated_at,
                    "Succeeded"
                )
            ],

            checkpoint_schema

        )

        checkpoint_record.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(CHECKPOINT_TABLE)

        checkpoint_rows[target] = checkpoint_time

        routing_summary.append(
            (target, "Succeeded")
        )

        print(
            f"Routing completed successfully: {target}"
        )

    except Exception as e:

        routing_summary.append(
            (target, "Failed")
        )

        print(
            f"ERROR routing {target}: {repr(e)}"
        )


# ------------------------------------------------------------
# 13. EXECUTION SUMMARY
# ------------------------------------------------------------

print("")
print("=" * 65)
print("EVENTHOUSE ROUTING SUMMARY")
print("=" * 65)


for table_name, status in routing_summary:

    print(
        f"{table_name}: {status}"
    )


success_count = sum(
    1
    for _, status in routing_summary
    if status == "Succeeded"
)

failure_count = sum(
    1
    for _, status in routing_summary
    if status == "Failed"
)

skipped_count = sum(
    1
    for _, status in routing_summary
    if status.startswith("Skipped")
)


print("-" * 65)

print(
    "Metadata destinations:",
    len(target_tables)
)

print(
    "Verified destinations:",
    len(destination_schemas)
)

print(
    "Successful:",
    success_count
)

print(
    "Skipped:",
    skipped_count
)

print(
    "Failed:",
    failure_count
)

print(
    "Deduplication key: event_id"
)

print(
    "Payload sample size per active table:",
    PAYLOAD_SAMPLE_SIZE
)

print(
    "Payload handling: recursive JSON path discovery"
)

print(
    "Destination creation: disabled"
)

print(
    "Checkpoint:",
    CHECKPOINT_TABLE
)

print("=" * 65)


if failure_count > 0:

    raise RuntimeError(
        f"Routing completed with {failure_count} "
        "failed destination(s). Review the errors."
    )


print(
    "Eventhouse routing completed successfully."
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
