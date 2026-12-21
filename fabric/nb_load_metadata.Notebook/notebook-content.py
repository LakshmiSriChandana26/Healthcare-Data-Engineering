# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "5e04eb1f-c47f-4f4d-8f15-c0b968990d0d",
# META       "default_lakehouse_name": "LH_Healthcare_Batch",
# META       "default_lakehouse_workspace_id": "b1cfddcf-c5c9-4b5a-a13d-9407b3fc8cf7",
# META       "known_lakehouses": [
# META         {
# META           "id": "5e04eb1f-c47f-4f4d-8f15-c0b968990d0d"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "15b2a6c8-1bb4-bd06-4261-ff5dc4d35915",
# META       "known_warehouses": [
# META         {
# META           "id": "15b2a6c8-1bb4-bd06-4261-ff5dc4d35915",
# META           "type": "Datawarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# ============================================================
# CELL 1: INITIALIZE NOTEBOOK
# Purpose: Import libraries and define metadata file location
# ============================================================

import os
import pandas as pd
import com.microsoft.spark.fabric
from com.microsoft.spark.fabric.Constants import Constants
from datetime import datetime, timezone

EXCEL_PATH = "/lakehouse/default/Files/Config/Fabric_Metadata_Config.xlsx"

print("Notebook initialization completed.")
print("Excel path:", EXCEL_PATH)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

# ============================================================
# CELL 2: PIPELINE PARAMETER
# Purpose: Identify which metadata worksheet to synchronize
# ============================================================

p_ConfigSheetName = "1"

print("Selected metadata worksheet:", p_ConfigSheetName)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# CELL 3: READ METADATA WORKBOOK
# Purpose: Load all three metadata worksheets
# ============================================================

if not os.path.exists(EXCEL_PATH):
    raise FileNotFoundError(f"File not found: {EXCEL_PATH}")

excel_file = pd.ExcelFile(EXCEL_PATH)

required_sheets = [
    "SourceSystemConfig",
    "SourceConfig",
    "EDWConfig"
]

missing_sheets = [
    sheet for sheet in required_sheets
    if sheet not in excel_file.sheet_names
]

if missing_sheets:
    raise ValueError(f"Missing Excel worksheets: {missing_sheets}")

df_source_system = pd.read_excel(
    excel_file, sheet_name="SourceSystemConfig"
)

df_source_config = pd.read_excel(
    excel_file, sheet_name="SourceConfig"
)
print("SourceConfig Excel columns:")
print(df_source_config.columns.tolist())

df_edw_config = pd.read_excel(
    excel_file, sheet_name="EDWConfig"
)

print("Metadata workbook loaded successfully.")
print("Source systems:", len(df_source_system))
print("Source configurations:", len(df_source_config))
print("EDW configurations:", len(df_edw_config))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# CELL 4: SELECT METADATA WORKSHEETS
# Purpose: Determine which worksheets need synchronization
# ============================================================

selected_sheet = str(p_ConfigSheetName).strip()

valid_sheets = [
    "1",
    "SourceSystemConfig",
    "SourceConfig",
    "EDWConfig"
]

if selected_sheet not in valid_sheets:
    raise ValueError(
        f"Invalid worksheet selection: {selected_sheet}"
    )

process_all = selected_sheet == "1"

process_source_system = (
    process_all or selected_sheet == "SourceSystemConfig"
)

process_source_config = (
    process_all or selected_sheet == "SourceConfig"
)

process_edw_config = (
    process_all or selected_sheet == "EDWConfig"
)

print("Selected:", selected_sheet)
print("SourceSystemConfig:", process_source_system)
print("SourceConfig:", process_source_config)
print("EDWConfig:", process_edw_config)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# CELL 5: PREPARE AND VALIDATE METADATA
# Purpose: Clean and validate selected Excel worksheets
# ============================================================

def prepare_metadata(df, required_columns, text_columns, sheet_name):

    df = df.copy()

    # Check required Excel columns exist
    missing_columns = [
        column for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{sheet_name} missing columns: {missing_columns}"
        )

    # Replace Excel empty cells with None
    df = df.astype(object).where(pd.notna(df), None)

    # Remove unwanted spaces
    for column in text_columns:
        if column in df.columns:
            df[column] = df[column].apply(
                lambda value:
                    value.strip() if isinstance(value, str) else value
            )

            df[column] = df[column].replace("", None)

    # Validate mandatory values
    for column in required_columns:
        if df[column].isna().any():
            raise ValueError(
                f"{sheet_name}: Missing values found in {column}"
            )

    return df


# ------------------------------------------------------------
# SOURCE SYSTEM CONFIGURATION
# ------------------------------------------------------------

if process_source_system:

    df_source_system_load = prepare_metadata(
        df_source_system,
        required_columns=[
            "SourceSystemName",
            "SourceType"
        ],
        text_columns=[
            "SourceSystemName",
            "SourceType",
            "ConnectionName"
        ],
        sheet_name="SourceSystemConfig"
    )

    if df_source_system_load["SourceSystemName"].duplicated().any():
        raise ValueError("Duplicate SourceSystemName values found.")

    print("SourceSystemConfig validation successful.")

else:
    df_source_system_load = pd.DataFrame()


# ------------------------------------------------------------
# SOURCE CONFIGURATION
# ------------------------------------------------------------

if process_source_config:

    df_source_config_load = prepare_metadata(
        df_source_config,
        required_columns=[
            "SourceSystemName",
            "SourceObjectName",
            "LoadType",
            "TargetLakehouse",
            "TargetRawTableName",
            "BatchGroup",
            "IsActive"
        ],
        text_columns=[
            "SourceSystemName",
            "SourceSchemaOrFolder",
            "SourceObjectName",
            "FileSheetOrDelimiter",
            "LoadType",
            "WatermarkColumn",
            "WatermarkType",
            "InitialWatermarkValue",
            "TargetLakehouse",
            "TargetRawFolder",
            "TargetRawTableName",
            "BatchGroup",
            "PrimaryKeyColumn"
        ],
        sheet_name="SourceConfig"
    )

    duplicate_check = df_source_config_load.duplicated(
        subset=[
            "SourceSystemName",
            "SourceSchemaOrFolder",
            "SourceObjectName"
        ]
    )

    if duplicate_check.any():
        raise ValueError("Duplicate SourceConfig records found.")

    print("SourceConfig validation successful.")


    # Validate that every source system exists in the selected
    # SourceSystemConfig worksheet or already exists in Warehouse.
    if not process_source_system:

        existing_system_names = None

        # This validation is performed by the Warehouse SQL
        # synchronization through the SourceSystemId lookup.
        print(
            "SourceSystemConfig synchronization not selected; "
            "existing source systems will be used."
        )

    else:

        available_systems = set(
            df_source_system_load["SourceSystemName"].dropna()
        )

        missing_systems = (
            set(df_source_config_load["SourceSystemName"].dropna())
            - available_systems
        )   

        if missing_systems:
            raise ValueError(
                f"SourceConfig references unknown source systems: "
                f"{missing_systems}"
            )

else:
    df_source_config_load = pd.DataFrame()


# ------------------------------------------------------------
# EDW CONFIGURATION
# ------------------------------------------------------------

if process_edw_config:

    df_edw_config_load = prepare_metadata(
        df_edw_config,
        required_columns=[
            "EntityType",
            "ExecutionOrder",
            "SourceLakehouse",
            "TargetWarehouse",
            "TargetSchema",
            "TargetEDWTableName",
            "BatchGroup",
            "IsActive"
        ],
        text_columns=[
            "EntityType",
            "SourceLakehouse",
            "TargetWarehouse",
            "TargetSchema",
            "TargetEDWTableName",
            "BatchGroup"
        ],
        sheet_name="EDWConfig"
    )

    duplicate_check = df_edw_config_load.duplicated(
        subset=[
            "TargetWarehouse",
            "TargetSchema",
            "TargetEDWTableName"
        ]
    )

    if duplicate_check.any():
        raise ValueError("Duplicate EDWConfig records found.")

    print("EDWConfig validation successful.")

else:
    df_edw_config_load = pd.DataFrame() 


print("\nMetadata preparation and validation completed.")

print("Source systems:", len(df_source_system_load))
print("Source configurations:", len(df_source_config_load))
print("EDW configurations:", len(df_edw_config_load))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# CELL 6: LOAD METADATA INTO WAREHOUSE STAGING TABLES
# Purpose: Load validated metadata into staging tables
# ============================================================

from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, BooleanType
)

WAREHOUSE_NAME = "WH_Healthcare_Analytics"


# Convert empty values to None
def clean_value(value):

    if value is None or pd.isna(value):
        return None

    if isinstance(value, str):
        value = value.strip()
        return value if value else None

    return value


# Convert Excel values to Boolean
def to_boolean(value):

    if value is None:
        return None

    if isinstance(value, bool):
        return value

    if str(value).strip().lower() in ["true", "1", "yes"]:
        return True

    if str(value).strip().lower() in ["false", "0", "no"]:
        return False

    raise ValueError(f"Invalid IsActive value: {value}")


# Load a Pandas DataFrame into a Warehouse staging table
def load_staging_table(
    pandas_df,
    columns,
    schema,
    table_name,
    boolean_columns=None,
    integer_columns=None
):

    boolean_columns = boolean_columns or []
    integer_columns = integer_columns or []

    rows = []

    for _, record in pandas_df[columns].iterrows():

        row = []

        for column in columns:

            value = clean_value(record[column])

            if column in boolean_columns:
                value = to_boolean(value)

            elif column in integer_columns:
                value = int(value) if value is not None else None

            row.append(value)

        rows.append(tuple(row))

    spark_df = spark.createDataFrame(rows, schema=schema)

    (
       spark_df.write.mode("overwrite").option(
        "overwriteSchema", "true"
        ).synapsesql(
        f"{WAREHOUSE_NAME}.ctl.{table_name}"
    )
    )

    print(
        f"{table_name}: {spark_df.count()} records loaded successfully."
    )


# ------------------------------------------------------------
# SOURCE SYSTEM CONFIGURATION
# ------------------------------------------------------------

if process_source_system:

    columns = [
        "SourceSystemName",
        "SourceType",
        "ConnectionName"
    ]

    schema = StructType([
        StructField("SourceSystemName", StringType(), True),
        StructField("SourceType", StringType(), True),
        StructField("ConnectionName", StringType(), True)
    ])

    load_staging_table(
        df_source_system_load,
        columns,
        schema,
        "Stg_SourceSystemConfig"
    )


# ------------------------------------------------------------
# SOURCE CONFIGURATION
# ------------------------------------------------------------

if process_source_config:

    columns = [
        "SourceSystemName",
        "SourceSchemaOrFolder",
        "SourceObjectName",
        "FileSheetOrDelimiter",
        "LoadType",
        "WatermarkColumn",
        "WatermarkType",
        "InitialWatermarkValue",
        "TargetLakehouse",
        "TargetRawFolder",
        "TargetRawTableName",
        "BatchGroup",
        "IsActive",
        "PrimaryKeyColumn"
    ]

    schema = StructType([
        StructField("SourceSystemName", StringType(), True),
        StructField("SourceSchemaOrFolder", StringType(), True),
        StructField("SourceObjectName", StringType(), True),
        StructField("FileSheetOrDelimiter", StringType(), True),
        StructField("LoadType", StringType(), True),
        StructField("WatermarkColumn", StringType(), True),
        StructField("WatermarkType", StringType(), True),
        StructField("InitialWatermarkValue", StringType(), True),
        StructField("TargetLakehouse", StringType(), True),
        StructField("TargetRawFolder", StringType(), True),
        StructField("TargetRawTableName", StringType(), True),
        StructField("BatchGroup", StringType(), True),
        StructField("IsActive", BooleanType(), True),
        StructField("PrimaryKeyColumn", StringType(), True)
    ])

    load_staging_table(
        df_source_config_load,
        columns,
        schema,
        "Stg_SourceConfig",
        boolean_columns=["IsActive"]
    )


# ------------------------------------------------------------
# EDW CONFIGURATION
# ------------------------------------------------------------

if process_edw_config:

    columns = [
        "EntityType",
        "ExecutionOrder",
        "SourceLakehouse",
        "TargetWarehouse",
        "TargetSchema",
        "TargetEDWTableName",
        "BatchGroup",
        "IsActive"
    ]

    schema = StructType([
        StructField("EntityType", StringType(), True),
        StructField("ExecutionOrder", IntegerType(), True),
        StructField("SourceLakehouse", StringType(), True),
        StructField("TargetWarehouse", StringType(), True),
        StructField("TargetSchema", StringType(), True),
        StructField("TargetEDWTableName", StringType(), True),
        StructField("BatchGroup", StringType(), True),
        StructField("IsActive", BooleanType(), True)
    ])

    load_staging_table(
        df_edw_config_load,
        columns,
        schema,
        "Stg_EDWConfig",
        boolean_columns=["IsActive"],
        integer_columns=["ExecutionOrder"]
    )


print("Metadata staging load completed successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============================================================
# CELL 7: RETURN METADATA SELECTION
# Purpose: Pass selected worksheet to the pipeline
# ============================================================

notebookutils.notebook.exit(selected_sheet)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
