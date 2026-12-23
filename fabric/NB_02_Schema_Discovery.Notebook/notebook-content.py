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
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB_02_Schema_Discovery
# Import this notebook into Fabric, attach the healthcare Lakehouse and Environment, then run cells in order.


# CELL ********************


# ============================================================
# NB_05_Eventhouse_SchemaDiscovery
# Metadata-driven recursive schema discovery and flattening
# Creates/Evolves Eventhouse tables and JSON mappings
# ============================================================

# 1. IMPORTS

import json
import re
import requests

from pathlib import Path
import pandas as pd

from pyspark.sql.types import (
    StringType, BooleanType,
    LongType, IntegerType, ShortType, ByteType,
    DoubleType, FloatType, DecimalType,
    TimestampType, DateType,
    StructType, ArrayType, MapType,
    BinaryType
)

from notebookutils import mssparkutils


# ============================================================
# 2. CONFIGURATION
# ============================================================

PROJECT = Path(
    "/lakehouse/default/Files/healthcare_fabric_streaming_poc"
)

CONFIG_FILE = (
    PROJECT / "config" /
    "Healthcare_Streaming_Metadata_Config.xlsx"
)

SHEET_NAME = "SourceConfig"

STREAMING_SOURCE_SYSTEMS = [
    "HealthcareLakehouseFiles"
]

KUSTO_CLUSTER = (
    "https://trd-j65apwax38kxmqg24z.z6.kusto.fabric.microsoft.com"
)

KUSTO_DATABASE = "EH_Healthcare_Events"

OUTPUT_FOLDER = PROJECT / "fabric"

OUTPUT_FILE = (
    OUTPUT_FOLDER /
    "discovered_eventhouse_schema.kql"
)

# ============================================================
# 3. READ EXCEL METADATA
# ============================================================

if not CONFIG_FILE.exists():
    raise FileNotFoundError(
        f"Metadata file not found: {CONFIG_FILE}"
    )

metadata_df = pd.read_excel(
    CONFIG_FILE,
    sheet_name=SHEET_NAME,
    engine="openpyxl"
)

metadata_df.columns = (
    metadata_df.columns.astype(str).str.strip()
)

required_columns = [
    "SourceSystemName",
    "TargetRawTableName",
    "IsActive"
]

missing_columns = [
    col for col in required_columns
    if col not in metadata_df.columns
]

if missing_columns:
    raise ValueError(
        f"Missing Excel columns: {missing_columns}"
    )


def is_active(value):

    if pd.isna(value):
        return False

    return str(value).strip().lower() in [
        "1", "true", "yes", "y", "active"
    ]


active_metadata = metadata_df[
    metadata_df["IsActive"].apply(is_active)
    &
    metadata_df["SourceSystemName"]
        .astype(str).str.strip()
        .isin(STREAMING_SOURCE_SYSTEMS)
].copy()

active_metadata["TargetRawTableName"] = (
    active_metadata["TargetRawTableName"]
    .astype(str).str.strip()
)

active_metadata = active_metadata[
    active_metadata["TargetRawTableName"].notna()
    &
    (active_metadata["TargetRawTableName"] != "")
    &
    (active_metadata["TargetRawTableName"].str.lower() != "nan")
]

table_names = (
    active_metadata["TargetRawTableName"]
    .drop_duplicates()
    .tolist()
)

if not table_names:
    raise ValueError(
        "No active streaming tables found in Excel metadata."
    )

print("Excel metadata loaded.")
print(f"Tables discovered: {len(table_names)}")


# ============================================================
# 4. VALIDATE IDENTIFIERS
# ============================================================

def validate_table_name(name):

    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        name
    ):
        raise ValueError(
            f"Invalid Eventhouse table name: {name}"
        )

    return name


table_names = [
    validate_table_name(name)
    for name in table_names
]


def sanitize_column_name(name):

    name = re.sub(
        r"[^A-Za-z0-9_]",
        "_",
        name
    )

    if not name:
        name = "column"

    if not re.match(r"[A-Za-z_]", name):
        name = "_" + name

    return name


# ============================================================
# 5. SPARK TO KUSTO DATA TYPE MAPPING
# ============================================================

def kusto_type(data_type):

    if isinstance(data_type, StringType):
        return "string"

    if isinstance(data_type, BooleanType):
        return "bool"

    if isinstance(
        data_type,
        (LongType, IntegerType, ShortType, ByteType)
    ):
        return "long"

    if isinstance(
        data_type,
        (DoubleType, FloatType)
    ):
        return "real"

    if isinstance(data_type, DecimalType):
        return "decimal"

    if isinstance(
        data_type,
        (TimestampType, DateType)
    ):
        return "datetime"

    if isinstance(
        data_type,
        (StructType, ArrayType, MapType)
    ):
        return "dynamic"

    if isinstance(data_type, BinaryType):
        return "string"

    return "string"


# ============================================================
# 6. RECURSIVE SCHEMA FLATTENING
# ============================================================

def json_path_segment(name):

    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        return "." + name

    return "['" + name.replace("'", "\\'") + "']"


def discover_flattened_columns(schema):

    discovered = []
    used_names = set()

    def walk(struct, parent_name="", parent_path="$"):

        for field in struct.fields:

            original_name = field.name

            if parent_name:
                flattened_name = (
                    parent_name + "_" + original_name
                )
            else:
                flattened_name = original_name

            flattened_name = sanitize_column_name(
                flattened_name
            )

            field_path = (
                parent_path +
                json_path_segment(original_name)
            )

            data_type = field.dataType

            # Recursively flatten nested structures.

            if isinstance(data_type, StructType):

                if data_type.fields:
                    walk(
                        data_type,
                        flattened_name,
                        field_path
                    )

                else:
                    add_column(
                        flattened_name,
                        "dynamic",
                        field_path
                    )

            # Arrays and maps remain dynamic.

            elif isinstance(
                data_type,
                (ArrayType, MapType)
            ):

                add_column(
                    flattened_name,
                    "dynamic",
                    field_path
                )

            else:

                add_column(
                    flattened_name,
                    kusto_type(data_type),
                    field_path
                )

    def add_column(name, data_type, path):

        if name in used_names:

            raise ValueError(
                f"Flattened column name collision: {name}. "
                "Review the source column names."
            )

        used_names.add(name)

        discovered.append({
            "column": name,
            "type": data_type,
            "path": path
        })

    walk(schema)

    return discovered


# ============================================================
# 7. DISCOVER ALL LAKEHOUSE TABLE SCHEMAS
# ============================================================

table_definitions = {}
mapping_definitions = {}

statements = []

for table_name in table_names:

    print(
        f"\nDiscovering complete schema: {table_name}"
    )

    if not spark.catalog.tableExists(table_name):

        raise ValueError(
            f"Lakehouse Delta table not found: {table_name}"
        )

    source_df = spark.table(table_name)

    if not source_df.schema.fields:

        raise ValueError(
            f"No columns found in {table_name}"
        )

    # Recursively flatten all nested StructType columns.

    flattened_columns = discover_flattened_columns(
        source_df.schema
    )

    if not flattened_columns:

        raise ValueError(
            f"No flattened columns discovered: {table_name}"
        )

    table_definitions[table_name] = (
        flattened_columns
    )

    # Generate Eventhouse column definitions.

    column_definitions = [
        f"{item['column']}:{item['type']}"
        for item in flattened_columns
    ]

    column_definition = ", ".join(
        column_definitions
    )

    create_statement = (
        f".create-merge table {table_name} "
        f"({column_definition})"
    )

    statements.append(create_statement)

    # Generate JSON ingestion mappings.
    # Mapping paths point to original nested JSON fields.

    mapping = [
        {
            "column": item["column"],
            "path": item["path"]
        }
        for item in flattened_columns
    ]

    mapping_json = json.dumps(
        mapping,
        separators=(",", ":")
    )

    mapping_definitions[table_name] = mapping_json

    escaped_mapping = mapping_json.replace(
        "'", "''"
    )

    mapping_statement = (
        f".create-or-alter table {table_name} "
        f"ingestion json mapping "
        f"'{table_name}Mapping' "
        f"'{escaped_mapping}'"
    )

    statements.append(mapping_statement)

    print(
        f"Original source columns: "
        f"{len(source_df.schema.fields)}"
    )

    print(
        f"Flattened columns: {len(flattened_columns)}"
    )

    for item in flattened_columns:

        print(
            f"  {item['column']} : {item['type']} "
            f"<- {item['path']}"
        )


# ============================================================
# 8. SAVE GENERATED KQL SCRIPT
# ============================================================

OUTPUT_FOLDER.mkdir(
    parents=True,
    exist_ok=True
)

OUTPUT_FILE.write_text(
    "\n\n".join(statements),
    encoding="utf-8"
)

print(
    f"\nGenerated KQL script: {OUTPUT_FILE}"
)


# ============================================================
# 9. GET FABRIC IDENTITY TOKEN
# ============================================================

try:

    access_token = mssparkutils.credentials.getToken(
        KUSTO_CLUSTER
    )

    if not access_token:

        raise RuntimeError(
            "No Eventhouse access token returned."
        )

    print(
        "Fabric identity token obtained successfully."
    )

except Exception as e:

    raise RuntimeError(
        f"Eventhouse authentication failed: {str(e)}"
    )


# ============================================================
# 10. EVENTHOUSE MANAGEMENT API
# ============================================================

management_url = (
    KUSTO_CLUSTER.rstrip("/") +
    "/v1/rest/mgmt"
)

headers = {
    "Authorization": f"Bearer {access_token}",
    "Content-Type": "application/json"
}


def execute_kusto(command):

    payload = {
        "db": KUSTO_DATABASE,
        "csl": command
    }

    response = requests.post(
        management_url,
        headers=headers,
        json=payload,
        timeout=120
    )

    if not response.ok:

        raise RuntimeError(
            f"Kusto command failed "
            f"({response.status_code}): "
            f"{response.text}"
        )

    return response


# ============================================================
# 11. CREATE / EVOLVE EVENTHOUSE TABLES AND MAPPINGS
# ============================================================

provisioned_tables = []
failed_tables = []

for table_name in table_names:

    try:

        print(
            f"\nProvisioning: {table_name}"
        )

        columns = table_definitions[table_name]

        column_definition = ", ".join(
            f"{item['column']}:{item['type']}"
            for item in columns
        )

        create_command = (
            f".create-merge table {table_name} "
            f"({column_definition})"
        )

        execute_kusto(create_command)

        print(
            f"SUCCESS: {table_name} schema created/merged."
        )

        mapping_json = mapping_definitions[table_name]

        escaped_mapping = mapping_json.replace(
            "'", "''"
        )

        mapping_command = (
            f".create-or-alter table {table_name} "
            f"ingestion json mapping "
            f"'{table_name}Mapping' "
            f"'{escaped_mapping}'"
        )

        execute_kusto(mapping_command)

        print(
            f"SUCCESS: {table_name}Mapping provisioned."
        )

        provisioned_tables.append(table_name)

    except Exception as e:

        print(
            f"FAILED: {table_name}: {str(e)}"
        )

        failed_tables.append({
            "table": table_name,
            "error": str(e)
        })


# ============================================================
# 12. FINAL SUMMARY
# ============================================================

print("\n======================================")
print("EVENTHOUSE FLATTENED SCHEMA DISCOVERY")
print("======================================")

print(f"Metadata file       : {CONFIG_FILE}")
print(f"Metadata sheet      : {SHEET_NAME}")
print(f"Source tables       : {len(table_names)}")
print(f"Provisioned tables  : {len(provisioned_tables)}")
print(f"Failed tables       : {len(failed_tables)}")

for table_name in provisioned_tables:

    print(
        f"SUCCESS: {table_name} "
        f"({len(table_definitions[table_name])} columns)"
    )

if failed_tables:

    for item in failed_tables:

        print(
            f"FAILED: {item['table']} - {item['error']}"
        )

    raise RuntimeError(
        "Eventhouse schema provisioning failed for "
        "one or more tables."
    )

print(
    "\nSUCCESS: Flattened Eventhouse schema discovery completed."
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
