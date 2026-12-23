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

# # NB_01_Pipeline1_Prepare
# Import this notebook into Fabric, attach the healthcare Lakehouse and Environment, then run cells in order.


# CELL ********************


import sys
import uuid
import importlib
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, LongType, BooleanType
)

# Parameters
DATE_FROM = "2019-01-01"
DATE_TO = "2020-12-31"
SELECTION_PERCENTAGE = 30.0
SELECTION_MODE = "Percentage"
SOURCE_SYSTEM_NAME = "HealthcareLakehouseFiles"
SELECTED_TABLES = "All"
RANDOM_SEED = 42

PROJECT = Path("/lakehouse/default/Files/healthcare_fabric_streaming_poc")
WORKBOOK_PATH = PROJECT / "config/Healthcare_Streaming_Metadata_Config.xlsx"
STAGING_DIR = PROJECT / "output/prepared"
INPUT_DIR = "/lakehouse/default/Files"

PIPELINE_NAME = "Pipeline1_Prepare"
NOTEBOOK_NAME = "NB_01_Pipeline1_Prepare"

# Import existing preparation logic
if str(PROJECT) not in sys.path:
    sys.path.insert(0, str(PROJECT))

from scripts import pipeline1_prepare
importlib.reload(pipeline1_prepare)


# Log schemas
def schema(fields):
    types = {
        "str": StringType(),
        "float": DoubleType(),
        "int": LongType(),
        "bool": BooleanType()
    }
    return StructType([
        StructField(name, types[kind], True)
        for name, kind in fields
    ])


pipeline_fields = [
    ("pipeline_run_id", "str"),
    ("pipeline_name", "str"),
    ("start_time", "str"),
    ("end_time", "str"),
    ("status", "str"),
    ("error_message", "str"),
    ("source_system_name", "str")
]

table_fields = [
    ("pipeline_run_id", "str"),
    ("source_system_name", "str"),
    ("table_name", "str"),
    ("event_type", "str"),
    ("date_from", "str"),
    ("date_to", "str"),
    ("selection_mode", "str"),
    ("selection_percentage", "float"),
    ("available_records", "int"),
    ("date_filtered_records", "int"),
    ("selected_records", "int"),
    ("generated", "bool"),
    ("status", "str")
]

notebook_fields = [
    ("notebook_run_id", "str"),
    ("pipeline_run_id", "str"),
    ("pipeline_name", "str"),
    ("notebook_name", "str"),
    ("start_time", "str"),
    ("end_time", "str"),
    ("status", "str"),
    ("error_message", "str"),
    ("source_system_name", "str")
]


def write_log(table, fields, rows):
    if rows:
        spark.createDataFrame(rows, schema(fields)) \
            .write.format("delta").mode("append").saveAsTable(table)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


notebook_run_id = str(uuid.uuid4())
start_time = utc_now()
pipeline_run_id = None
status = "Failed"
error_message = None
execution_error = None
log_errors = []

try:
    if not WORKBOOK_PATH.exists():
        raise FileNotFoundError(f"Workbook not found: {WORKBOOK_PATH}")

    manifest = pipeline1_prepare.prepare(
        workbook_path=str(WORKBOOK_PATH),
        source_system_name=SOURCE_SYSTEM_NAME,
        selected_tables=SELECTED_TABLES,
        selection_mode=SELECTION_MODE,
        percentage=SELECTION_PERCENTAGE,
        date_from=DATE_FROM,
        date_to=DATE_TO,
        random_seed=RANDOM_SEED,
        input_dir=INPUT_DIR,
        output_dir=str(STAGING_DIR)
    )

    pipeline_run_id = manifest["pipeline_run_id"]

    for info in manifest["tables"]:
        table_name = info["table_name"]
        output_file = str(info["output_file"])

        # Convert absolute Lakehouse path to Spark-relative path
        prefix = "/lakehouse/default/"
        spark_path = (
            output_file[len(prefix):]
            if output_file.startswith(prefix)
            else output_file
        )

        # Read JSONL and overwrite target Delta table
        (
            spark.read.json(spark_path)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table_name)
        )

        # Log each table immediately after successful load
        table_log = [(
            pipeline_run_id,
            SOURCE_SYSTEM_NAME,
            table_name,
            info["event_type"],
            info["date_from"],
            info["date_to"],
            info["selection_mode"],
            float(info["selection_percentage"]),
            int(info["available_records"]),
            int(info["date_filtered_records"]),
            int(info["selected_records"]),
            bool(info["generated"]),
            info["status"]
        )]

        write_log("TableExecutionLog", table_fields, table_log)

        print(f"Loaded: {table_name}")

    status = "Success"

except Exception as exc:
    execution_error = exc
    error_message = str(exc)
    print(f"Preparation failed: {error_message}")

finally:
    end_time = utc_now()

    logs = [
        (
            "PipelineExecutionLog",
            pipeline_fields,
            [(
                pipeline_run_id,
                PIPELINE_NAME,
                start_time,
                end_time,
                status,
                error_message,
                SOURCE_SYSTEM_NAME
            )]
        ),
        (
            "NotebookExecutionLog",
            notebook_fields,
            [(
                notebook_run_id,
                pipeline_run_id,
                PIPELINE_NAME,
                NOTEBOOK_NAME,
                start_time,
                end_time,
                status,
                error_message,
                SOURCE_SYSTEM_NAME
            )]
        )
    ]

    for table, fields, rows in logs:
        try:
            write_log(table, fields, rows)
        except Exception as exc:
            log_errors.append(f"{table}: {exc}")


if execution_error:
    raise execution_error

if log_errors:
    raise RuntimeError(
        "Execution logging failed: " + "; ".join(log_errors)
    )

print(f"Completed: {NOTEBOOK_NAME}")
print(f"Pipeline Run ID: {pipeline_run_id}")
print(f"Notebook Run ID: {notebook_run_id}")
print(f"Status: {status}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

tables = [
    "PatientAdmission",
    "PatientDischarge",
    "VitalSigns",
    "LabResults",
    "MedicationEvents",
    "ProcedureEvents",
    "PatientTransfer",
    "NurseCall"
]

for table_name in tables:
    if spark.catalog.tableExists(table_name):
        count = spark.table(table_name).count()
        print(f"{table_name}: {count} records")
    else:
        print(f"{table_name}: TABLE NOT FOUND")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
