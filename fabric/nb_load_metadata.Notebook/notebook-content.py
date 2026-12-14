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
# CELL 1: IMPORT LIBRARIES AND INITIALIZE CONFIGURATION
# Purpose:
#   Import the required libraries and define the source paths
#   and target Warehouse details.
# ============================================================
import com.microsoft.spark.fabric
import os
import pandas as pd
from datetime import datetime, timezone

# Warehouse configuration
WAREHOUSE_NAME = "WH_HEALTHCARE_ANALYSIS"

# Lakehouse Excel configuration
EXCEL_PATH = "/lakehouse/default/Files/Config/Fabric_Metadata_Config.xlsx"

# Metadata tables
SOURCE_SYSTEM_TABLE = "ctl.SourceSystemConfig"
SOURCE_CONFIG_TABLE = "ctl.SourceConfig"
EDW_CONFIG_TABLE = "ctl.EDWConfig"

print("Notebook initialization completed.")
print("Warehouse:", WAREHOUSE_NAME)
print("Excel path:", EXCEL_PATH)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

# ------------------------------------------------------------
# CELL 2: PIPELINE PARAMETERS
# Purpose: Receive the selected metadata worksheet from pipeline
# ------------------------------------------------------------

p_ConfigSheetName = "1"

print("Selected metadata worksheet:", p_ConfigSheetName)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ============================================================
# SET METADATA FILE PATH
# ============================================================

EXCEL_PATH = "/lakehouse/default/Files/Config/Fabric_Metadata_Config.xlsx"

if not os.path.exists(EXCEL_PATH):
    raise FileNotFoundError(f"File not found: {EXCEL_PATH}")

print("Metadata workbook found successfully.")
print("File size:", round(os.path.getsize(EXCEL_PATH) / 1024, 2), "KB")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ============================================================
# READ ALL METADATA WORKSHEETS
# ============================================================

import pandas as pd

excel_file = pd.ExcelFile(EXCEL_PATH)

metadata = {}

for sheet_name in excel_file.sheet_names:

    metadata[sheet_name] = pd.read_excel(
        excel_file,
        sheet_name=sheet_name
    )

    print(f"{sheet_name}: {len(metadata[sheet_name])} records")

# Assign DataFrames for subsequent processing
df_source_system = metadata["SourceSystemConfig"]
df_source_config = metadata["SourceConfig"]
df_edw_config = metadata["EDWConfig"]

print("\nAll metadata worksheets loaded successfully.")
# ------------------------------------------------------------
# VERIFY EXCEL WORKSHEET DATA
# Purpose: Check whether the updated EDWConfig data is loaded
# ------------------------------------------------------------

print("SourceSystemConfig shape:", df_source_system.shape)
print("SourceConfig shape:", df_source_config.shape)
print("EDWConfig shape:", df_edw_config.shape)

print("\nEDWConfig columns:")
print(df_edw_config.columns.tolist())

print("\nEDWConfig data:")
display(df_edw_config)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ------------------------------------------------------------
# CELL: SELECT METADATA WORKSHEETS
# Purpose: Determine which metadata worksheets to synchronize
# ------------------------------------------------------------

# Clean the pipeline parameter
selected_sheet = str(p_ConfigSheetName).strip()

# Validate the parameter
valid_sheets = [
    "1",
    "SourceSystemConfig",
    "SourceConfig",
    "EDWConfig"
]

if selected_sheet not in valid_sheets:
    raise ValueError(
        f"Invalid metadata worksheet: {selected_sheet}. "
        f"Allowed values: {valid_sheets}"
    )

# Determine which worksheets should be processed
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

print("Selected metadata option:", selected_sheet)
print("Process SourceSystemConfig:", process_source_system)
print("Process SourceConfig:", process_source_config)
print("Process EDWConfig:", process_edw_config)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ------------------------------------------------------------
# CELL 6: READ EXISTING SOURCESYSTEMCONFIG FROM WAREHOUSE
# Purpose: Read existing source system records when required
# ------------------------------------------------------------

df_existing_systems = pd.DataFrame()

if process_source_system or process_source_config:

    df_existing_systems = spark.read.synapsesql(
        "WH_Healthcare_Analytics.ctl.SourceSystemConfig"
    )

    print("Warehouse connection successful.")
    print("Existing records:", df_existing_systems.count())

    display(df_existing_systems)

else:
    print("SourceSystemConfig Warehouse read skipped.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ------------------------------------------------------------
# CELL 7: READ EXISTING SOURCECONFIG AND COMPARE COLUMNS
# Purpose: Read and compare metadata structures when selected
# ------------------------------------------------------------

df_existing_source_config = pd.DataFrame()

# Read SourceConfig from Warehouse only when required
if process_source_config:

    df_existing_source_config = spark.read.synapsesql(
        "WH_Healthcare_Analytics.ctl.SourceConfig"
    )

    print("SourceConfig Warehouse records:", df_existing_source_config.count())

# Compare SourceSystemConfig columns
if process_source_system:

    print("\nSourceSystemConfig - Warehouse:")
    print(df_existing_systems.columns)

    print("SourceSystemConfig - Excel:")
    print(df_source_system.columns.tolist())

# Compare SourceConfig columns
if process_source_config:

    print("\nSourceConfig - Warehouse:")
    print(df_existing_source_config.columns)

    print("SourceConfig - Excel:")
    print(df_source_config.columns.tolist())

# Display EDWConfig Excel columns when selected
if process_edw_config:

    print("\nEDWConfig - Excel:")
    print(df_edw_config.columns.tolist())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ------------------------------------------------------------
# PREPARE AND VALIDATE SOURCESYSTEMCONFIG
# Purpose: Process this worksheet only when selected
# ------------------------------------------------------------

if process_source_system:

    df_source_system_load = df_source_system[
        ["SourceSystemName", "SourceType", "ConnectionName"]
    ].copy()

    # Remove unwanted spaces and normalize values
    for column in df_source_system_load.columns:
        df_source_system_load[column] = (
            df_source_system_load[column]
            .astype("string")
            .str.strip()
        )

    df_source_system_load = df_source_system_load.replace(
        {"": None, "nan": None}
    )

    # Validate mandatory columns
    required_columns = ["SourceSystemName", "SourceType"]

    for column in required_columns:
        if df_source_system_load[column].isna().any():
            raise ValueError(f"Missing values found in {column}")

    # Validate duplicate source system names
    if df_source_system_load["SourceSystemName"].duplicated().any():
        raise ValueError("Duplicate SourceSystemName values found in Excel.")

    print("SourceSystemConfig validation successful.")
    display(df_source_system_load)

else:
    df_source_system_load = pd.DataFrame()

    print("SourceSystemConfig skipped.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ------------------------------------------------------------
# PREPARE AND VALIDATE SOURCECONFIG
# Purpose: Process this worksheet only when selected
# ------------------------------------------------------------

if process_source_config:

    # Copy the SourceConfig worksheet
    df_source_config_load = df_source_config.copy()

    # Replace empty values with None
    df_source_config_load = df_source_config_load.astype(object).where(
        pd.notna(df_source_config_load), None
    )

    # Remove unwanted spaces from text columns
    text_columns = [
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
        "BatchGroup"
    ]

    for column in text_columns:
        df_source_config_load[column] = (
            df_source_config_load[column]
            .apply(lambda x: x.strip() if isinstance(x, str) else x)
        )

    # Validate mandatory columns
    required_columns = [
        "SourceSystemName",
        "SourceObjectName",
        "LoadType",
        "TargetLakehouse",
        "TargetRawTableName",
        "BatchGroup",
        "IsActive"
    ]

    for column in required_columns:
        if df_source_config_load[column].isna().any():
            raise ValueError(f"Missing values found in {column}")

    # Validate duplicate source configuration records
    duplicate_check = df_source_config_load.duplicated(
        subset=[
            "SourceSystemName",
            "SourceSchemaOrFolder",
            "SourceObjectName"
        ]
    )

    if duplicate_check.any():
        raise ValueError("Duplicate source configuration records found.")

    print("SourceConfig validation successful.")
    print("Total source objects:", len(df_source_config_load))
    display(df_source_config_load)

else:

    df_source_config_load = pd.DataFrame()
    print("SourceConfig skipped.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PREPARE AND VALIDATE EDWCONFIG
# Purpose: Validate EDW metadata before Warehouse synchronization
# ------------------------------------------------------------

if process_edw_config:

    df_edw_config_load = df_edw_config.copy()

    df_edw_config_load = df_edw_config_load.astype(object).where(
        pd.notna(df_edw_config_load), None
    )

    text_columns = [
        "EntityType", "SourceLakehouse", "TargetWarehouse",
        "TargetSchema", "TargetEDWTableName", "BatchGroup"
    ]

    for column in text_columns:
        df_edw_config_load[column] = (
            df_edw_config_load[column]
            .apply(lambda x: x.strip() if isinstance(x, str) else x)
        )

    required_columns = [
        "EntityType", "ExecutionOrder", "SourceLakehouse",
        "TargetWarehouse", "TargetSchema",
        "TargetEDWTableName", "BatchGroup", "IsActive"
    ]

    for column in required_columns:
        if df_edw_config_load[column].isna().any():
            raise ValueError(f"Missing values found in {column}")

    duplicate_check = df_edw_config_load.duplicated(
        subset=["TargetWarehouse", "TargetSchema", "TargetEDWTableName"]
    )

    if duplicate_check.any():
        raise ValueError("Duplicate EDW configuration records found.")

    print("EDWConfig validation successful.")
    print("Total EDW configurations:", len(df_edw_config_load))

    display(df_edw_config_load)

else:
    df_edw_config_load = pd.DataFrame()
    print("EDWConfig skipped.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ------------------------------------------------------------
# RETRIEVE SOURCE SYSTEM IDS
# Purpose: Retrieve existing SourceSystemId values for SourceConfig mapping
# ------------------------------------------------------------

if process_source_config:

    display(
        df_existing_systems.select(
            "SourceSystemId",
            "SourceSystemName",
            "SourceType"
        )
    )

else:
    print("SourceSystemId retrieval skipped because SourceConfig is not selected.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ------------------------------------------------------------
# PREPARE AND VALIDATE EDWCONFIG
# Purpose: Process EDW table configuration only when selected
# ------------------------------------------------------------

if process_edw_config:

    # Copy the EDWConfig worksheet
    df_edw_config_load = df_edw_config.copy()

    # Replace empty values with None
    df_edw_config_load = df_edw_config_load.astype(object).where(
        pd.notna(df_edw_config_load), None
    )

    # Remove unwanted spaces from text columns
    text_columns = [
        "EntityType",
        "SourceLakehouse",
        "TargetWarehouse",
        "TargetSchema",
        "TargetEDWTableName",
        "BatchGroup"
    ]

    for column in text_columns:
        df_edw_config_load[column] = (
            df_edw_config_load[column]
            .apply(lambda x: x.strip() if isinstance(x, str) else x)
        )

    # Validate mandatory columns
    required_columns = [
        "EntityType",
        "ExecutionOrder",
        "SourceLakehouse",
        "TargetWarehouse",
        "TargetSchema",
        "TargetEDWTableName",
        "BatchGroup",
        "IsActive"
    ]

    for column in required_columns:
        if df_edw_config_load[column].isna().any():
            raise ValueError(f"Missing values found in {column}")

    # Validate duplicate EDW table configurations
    duplicate_check = df_edw_config_load.duplicated(
        subset=[
            "TargetWarehouse",
            "TargetSchema",
            "TargetEDWTableName"
        ]
    )

    if duplicate_check.any():
        raise ValueError("Duplicate EDW configuration records found.")

    print("EDWConfig validation successful.")
    print("Total EDW configurations:", len(df_edw_config_load))
    display(df_edw_config_load)

else:

    df_edw_config_load = pd.DataFrame()
    print("EDWConfig skipped.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ------------------------------------------------------------
# GENERATE WAREHOUSE METADATA SYNCHRONIZATION SQL
# Purpose:
# Generate SQL dynamically from selected Excel metadata
# worksheets and return it to the Fabric pipeline Script activity.
# ------------------------------------------------------------

# Convert Python values into SQL-compatible values
def sql_value(value):

    if value is None or pd.isna(value):
        return "NULL"

    if hasattr(value, "item"):
        value = value.item()

    if isinstance(value, bool):
        return "1" if value else "0"

    if isinstance(value, (int, float)):
        return str(value)

    return "'" + str(value).replace("'", "''") + "'"


sql_statements = []


# ------------------------------------------------------------
# 1. SYNCHRONIZE SOURCESYSTEMCONFIG
# ------------------------------------------------------------

if process_source_system:

    for _, row in df_source_system_load.iterrows():

        name = sql_value(row["SourceSystemName"])
        source_type = sql_value(row["SourceType"])
        connection = sql_value(row["ConnectionName"])

        sql_statements.append(f"""
IF EXISTS (
    SELECT 1
    FROM ctl.SourceSystemConfig
    WHERE SourceSystemName = {name}
)
BEGIN
    UPDATE ctl.SourceSystemConfig
    SET SourceType = {source_type},
        ConnectionName = {connection},
        UpdatedAt = SYSUTCDATETIME()
    WHERE SourceSystemName = {name};
END
ELSE
BEGIN
    INSERT INTO ctl.SourceSystemConfig
    (
        SourceSystemName,
        SourceType,
        ConnectionName,
        CreatedAt,
        UpdatedAt
    )
    VALUES
    (
        {name},
        {source_type},
        {connection},
        SYSUTCDATETIME(),
        SYSUTCDATETIME()
    );
END;
""")


# ------------------------------------------------------------
# 2. SYNCHRONIZE SOURCECONFIG
# ------------------------------------------------------------

if process_source_config:

    for _, row in df_source_config_load.iterrows():

        source_name = sql_value(row["SourceSystemName"])
        schema_folder = sql_value(row["SourceSchemaOrFolder"])
        object_name = sql_value(row["SourceObjectName"])

        source_id = f"""
        (
            SELECT SourceSystemId
            FROM ctl.SourceSystemConfig
            WHERE SourceSystemName = {source_name}
        )
        """

        match_condition = f"""
            SourceSystemId = {source_id}
            AND (
                SourceSchemaOrFolder = {schema_folder}
                OR (
                    SourceSchemaOrFolder IS NULL
                    AND {schema_folder} IS NULL
                )
            )
            AND SourceObjectName = {object_name}
        """

        sql_statements.append(f"""
IF EXISTS (
    SELECT 1
    FROM ctl.SourceConfig
    WHERE {match_condition}
)
BEGIN
    UPDATE ctl.SourceConfig
    SET FileSheetOrDelimiter = {sql_value(row["FileSheetOrDelimiter"])},
        LoadType = {sql_value(row["LoadType"])},
        WatermarkColumn = {sql_value(row["WatermarkColumn"])},
        WatermarkType = {sql_value(row["WatermarkType"])},
        TargetLakehouse = {sql_value(row["TargetLakehouse"])},
        TargetRawFolder = {sql_value(row["TargetRawFolder"])},
        TargetRawTableName = {sql_value(row["TargetRawTableName"])},
        BatchGroup = {sql_value(row["BatchGroup"])},
        IsActive = {sql_value(row["IsActive"])},
        UpdatedAt = SYSUTCDATETIME()
    WHERE {match_condition};
END
ELSE
BEGIN
    INSERT INTO ctl.SourceConfig
    (
        SourceSystemId,
        SourceSchemaOrFolder,
        SourceObjectName,
        FileSheetOrDelimiter,
        LoadType,
        WatermarkColumn,
        WatermarkType,
        LastWatermarkValue,
        TargetLakehouse,
        TargetRawFolder,
        TargetRawTableName,
        BatchGroup,
        IsActive,
        CreatedAt,
        UpdatedAt
    )
    VALUES
    (
        {source_id},
        {schema_folder},
        {object_name},
        {sql_value(row["FileSheetOrDelimiter"])},
        {sql_value(row["LoadType"])},
        {sql_value(row["WatermarkColumn"])},
        {sql_value(row["WatermarkType"])},
        {sql_value(row["InitialWatermarkValue"])},
        {sql_value(row["TargetLakehouse"])},
        {sql_value(row["TargetRawFolder"])},
        {sql_value(row["TargetRawTableName"])},
        {sql_value(row["BatchGroup"])},
        {sql_value(row["IsActive"])},
        SYSUTCDATETIME(),
        SYSUTCDATETIME()
    );
END;
""")


# ------------------------------------------------------------
# 3. SYNCHRONIZE EDWCONFIG
# ------------------------------------------------------------

if process_edw_config:

    for _, row in df_edw_config_load.iterrows():

        entity_type = sql_value(row["EntityType"])
        execution_order = sql_value(row["ExecutionOrder"])
        source_lakehouse = sql_value(row["SourceLakehouse"])
        target_warehouse = sql_value(row["TargetWarehouse"])
        target_schema = sql_value(row["TargetSchema"])
        target_table = sql_value(row["TargetEDWTableName"])
        batch_group = sql_value(row["BatchGroup"])
        is_active = sql_value(row["IsActive"])

        match_condition = f"""
            TargetWarehouse = {target_warehouse}
            AND TargetSchema = {target_schema}
            AND TargetEDWTableName = {target_table}
        """

        sql_statements.append(f"""
IF EXISTS (
    SELECT 1
    FROM ctl.EDWConfig
    WHERE {match_condition}
)
BEGIN
    UPDATE ctl.EDWConfig
    SET EntityType = {entity_type},
        ExecutionOrder = {execution_order},
        SourceLakehouse = {source_lakehouse},
        BatchGroup = {batch_group},
        IsActive = {is_active},
        UpdatedAt = SYSUTCDATETIME()
    WHERE {match_condition};
END
ELSE
BEGIN
    INSERT INTO ctl.EDWConfig
    (
        EntityType,
        ExecutionOrder,
        SourceLakehouse,
        TargetWarehouse,
        TargetSchema,
        TargetEDWTableName,
        BatchGroup,
        IsActive,
        CreatedAt,
        UpdatedAt
    )
    VALUES
    (
        {entity_type},
        {execution_order},
        {source_lakehouse},
        {target_warehouse},
        {target_schema},
        {target_table},
        {batch_group},
        {is_active},
        SYSUTCDATETIME(),
        SYSUTCDATETIME()
    );
END;
""")


# ------------------------------------------------------------
# 4. COMBINE GENERATED SQL
# ------------------------------------------------------------

sql_script = "\n".join(sql_statements)

print("SQL script generated successfully.")
print("Source systems:", len(df_source_system_load))
print("Source configurations:", len(df_source_config_load))
print("EDW configurations:", len(df_edw_config_load))
print("SQL statements generated:", len(sql_statements))
print("SQL script length:", len(sql_script))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
#  RETURN SQL SCRIPT TO PIPELINE
# ------------------------------------------------------------

notebookutils.notebook.exit(sql_script)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
