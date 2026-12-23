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

# CELL ********************


# ============================================================
# NB_00_Load_Metadata
# Load two metadata sheets into Lakehouse Delta tables
# ============================================================

from pathlib import Path
import pandas as pd

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    BooleanType
)

# 1. Configuration

WORKBOOK_PATH = (
    "/lakehouse/default/Files/"
    "healthcare_fabric_streaming_poc/config/"
    "Healthcare_Streaming_Metadata_Config.xlsx"
)

SHEET_TABLE_MAPPING = {
    "SourceSystemConfig": "Meta_SourceSystemConfig",
    "SourceConfig": "Meta_SourceConfig"
}

# 2. Validate workbook

if not Path(WORKBOOK_PATH).exists():
    raise FileNotFoundError(
        f"Metadata workbook not found: {WORKBOOK_PATH}"
    )

xls = pd.ExcelFile(WORKBOOK_PATH)

missing_sheets = set(SHEET_TABLE_MAPPING) - set(xls.sheet_names)

if missing_sheets:
    raise ValueError(f"Missing Excel sheets: {sorted(missing_sheets)}")

# 3. Load metadata sheets

for sheet_name, target_table in SHEET_TABLE_MAPPING.items():

    pdf = pd.read_excel(
        WORKBOOK_PATH,
        sheet_name=sheet_name,
        dtype=object
    )

    pdf.columns = [str(c).strip() for c in pdf.columns]
    pdf = pdf.dropna(how="all")

    # Normalize IsActive
    if "IsActive" in pdf.columns:

        active_mapping = {
            "1": True, "true": True, "yes": True, "y": True,
            "0": False, "false": False, "no": False, "n": False
        }

        pdf["IsActive"] = pdf["IsActive"].apply(
            lambda x: None if pd.isna(x)
            else active_mapping.get(str(x).strip().lower())
        )

    # Explicit schema prevents mixed-type inference errors
    schema = StructType([
        StructField(
            column,
            BooleanType() if column == "IsActive" else StringType(),
            True
        )
        for column in pdf.columns
    ])

    records = []

    for row in pdf.to_dict(orient="records"):

        values = []

        for column in pdf.columns:

            value = row[column]

            if pd.isna(value):
                value = None
            elif column != "IsActive":
                value = str(value).strip()

            values.append(value)

        records.append(tuple(values))

    sdf = spark.createDataFrame(records, schema)

    # Overwrite metadata table with latest Excel contents
    (
        sdf.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"{target_table}: {sdf.count()} rows loaded")

# 4. Validate SourceConfig columns

src = spark.table("Meta_SourceConfig")

required_columns = {
    "SourceSystemName",
    "TargetRawTableName",
    "IsActive"
}

missing_columns = required_columns - set(src.columns)

if missing_columns:
    raise ValueError(
        f"Meta_SourceConfig missing columns: {sorted(missing_columns)}"
    )

print("Metadata loading completed successfully.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
