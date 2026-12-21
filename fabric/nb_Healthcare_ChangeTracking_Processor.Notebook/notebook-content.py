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

# PARAMETERS CELL ********************

# ------------------------------------------------------------
# CELL 1: CHANGE TRACKING PROCESSOR PARAMETERS
# Purpose: Receive table and tracking details from the pipeline
# ------------------------------------------------------------

SourceConfigId = None
SourceSchema = None
SourceTable = None
TargetSchema = None
TargetTable = None
PrimaryKeyColumn = None
LastChangeTrackingVersion = None
CurrentChangeTrackingVersion = None
PipelineRunId = None
InitializeBaseline = False

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CELL 2: IMPORT REQUIRED LIBRARIES
# Purpose: Load Spark and Delta Lake processing libraries
# ------------------------------------------------------------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CELL 3: DEFINE CHANGE TRACKING STAGING CONFIGURATION
# Purpose: Identify the temporary table containing CT changes
# ------------------------------------------------------------

STAGING_SCHEMA = "ct_staging"

STAGING_TABLE_PREFIX = "CT_Changes_"

print("Change Tracking staging configuration initialized.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CELL 4: VALIDATE CHANGE TRACKING PARAMETERS
# Purpose: Validate pipeline inputs and prepare table identifiers
# ------------------------------------------------------------

required_parameters = {
    "SourceConfigId": SourceConfigId,
    "SourceSchema": SourceSchema,
    "SourceTable": SourceTable,
    "TargetSchema": TargetSchema,
    "TargetTable": TargetTable,
    "PrimaryKeyColumn": PrimaryKeyColumn,
    "LastChangeTrackingVersion": LastChangeTrackingVersion,
    "CurrentChangeTrackingVersion": CurrentChangeTrackingVersion
}

missing_parameters = [
    name
    for name, value in required_parameters.items()
    if value is None or str(value).strip() == ""
]

if missing_parameters:
    raise ValueError(
        f"Missing required pipeline parameters: {missing_parameters}"
    )

# Prepare primary key columns (supports composite keys)
PRIMARY_KEY_COLUMNS = [
    column.strip()
    for column in PrimaryKeyColumn.split(",")
    if column.strip()
]

if not PRIMARY_KEY_COLUMNS:
    raise ValueError("At least one primary key column is required.")

# Convert Change Tracking versions
LAST_CT_VERSION = int(LastChangeTrackingVersion)
CURRENT_CT_VERSION = int(CurrentChangeTrackingVersion)

if CURRENT_CT_VERSION < LAST_CT_VERSION:
    raise ValueError("Current Change Tracking version cannot be lower than the last processed version.")

# Identify staging table
STAGING_TABLE = f"{STAGING_SCHEMA}.{STAGING_TABLE_PREFIX}{TargetTable}"

print("Change Tracking parameters validated.")
print(f"Source: {SourceSchema}.{SourceTable}")
print(f"Target: {TargetSchema}.{TargetTable}")
print(f"Primary keys: {PRIMARY_KEY_COLUMNS}")
print(f"Previous version: {LAST_CT_VERSION}")
print(f"Current version: {CURRENT_CT_VERSION}")
print(f"Staging table: {STAGING_TABLE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ------------------------------------------------------------
# CELL 5: LOAD CHANGE TRACKING DATA FROM PARQUET
# Purpose: Read the current table's Change Tracking file
# ------------------------------------------------------------

# Define the dynamic staging folder
parquet_folder = (
    f"file:/lakehouse/default/Files/ct_staging/{SourceTable}"
)

# Checks the expected filename for this pipeline run
expected_file = (
    f"CT_Changes_{SourceTable}_{PipelineRunId}.parquet"
)

# Locate the Parquet file created by the Copy activity
parquet_files = [
    file.path
    for file in notebookutils.fs.ls(parquet_folder)
    if file.name == expected_file
]

if not parquet_files:
    raise FileNotFoundError(
        f"Expected Parquet file not found: "
        f"{parquet_folder}/{expected_file}"
    )

# Read the current pipeline run's Parquet file
parquet_path = parquet_files[0]

df_changes = spark.read.parquet(parquet_path)

# Restore primary key values for deleted records
for key in PRIMARY_KEY_COLUMNS:
    ct_key = f"CT_PK_{key}"

    if ct_key not in df_changes.columns:
        raise ValueError(f"Missing Change Tracking key: {ct_key}")

    df_changes = df_changes.withColumn(
        key,
        F.coalesce(F.col(key), F.col(ct_key))
    ).drop(ct_key)

print(f"Parquet source: {parquet_path}")
print(f"Change records retrieved: {df_changes.count()}")

# Write changes to the Delta staging table
staging_table_path = (
    f"{STAGING_SCHEMA}.{STAGING_TABLE_PREFIX}{TargetTable}"
)

df_changes.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(staging_table_path)

print(f"Staging table updated: {staging_table_path}")

display(df_changes.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CELL 6: VALIDATE CHANGE TRACKING STAGING COLUMNS
# Purpose: Verify change operation, version and primary key columns
# ------------------------------------------------------------

required_ct_columns = [
    "SYS_CHANGE_VERSION",
    "SYS_CHANGE_OPERATION"
] + PRIMARY_KEY_COLUMNS

missing_columns = [
    column
    for column in required_ct_columns
    if column not in df_changes.columns
]

if missing_columns:
    raise ValueError(
        f"Missing required Change Tracking columns: {missing_columns}"
    )

print("Change Tracking staging columns validated.")
print(f"Available columns: {df_changes.columns}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CELL 7: VALIDATE CHANGE TRACKING VERSION RANGE
# Purpose: Ensure staged changes belong to the requested version window
# ------------------------------------------------------------

out_of_range_changes = df_changes.filter(
    (F.col("SYS_CHANGE_VERSION") <= LAST_CT_VERSION) |
    (F.col("SYS_CHANGE_VERSION") > CURRENT_CT_VERSION)
)

if out_of_range_changes.limit(1).count() > 0:
    raise ValueError(
        "Staging data contains changes outside the requested version range."
    )

print("Change Tracking version range validated.")
print(f"Processed version range: {LAST_CT_VERSION} to {CURRENT_CT_VERSION}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CELL 8: IDENTIFY CHANGE OPERATIONS
# Purpose: Separate inserted, updated and deleted records
# ------------------------------------------------------------

df_inserts = df_changes.filter(
    F.col("SYS_CHANGE_OPERATION") == "I"
)

df_updates = df_changes.filter(
    F.col("SYS_CHANGE_OPERATION") == "U"
)

df_deletes = df_changes.filter(
    F.col("SYS_CHANGE_OPERATION") == "D"
)

df_invalid = df_changes.filter(
    ~F.col("SYS_CHANGE_OPERATION").isin("I", "U", "D")
)

if df_invalid.limit(1).count() > 0:
    raise ValueError("Unexpected Change Tracking operation found.")

insert_count = df_inserts.count()
update_count = df_updates.count()
delete_count = df_deletes.count()

print("Change operations identified successfully.")
print(f"Inserted records: {insert_count}")
print(f"Updated records: {update_count}")
print(f"Deleted records: {delete_count}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# ------------------------------------------------------------
# CELL 9: APPLY INSERTS AND UPDATES
# Purpose: Insert new records and update existing Lakehouse records
# ------------------------------------------------------------

# Get the existing target table columns
target_table_name = f"{TargetSchema}.{TargetTable}"

if not spark.catalog.tableExists(target_table_name):
    raise ValueError(
        f"Target Lakehouse table does not exist: {target_table_name}"
    )

target_columns = spark.read.table(target_table_name).columns

# Initialize Delta target
delta_target = DeltaTable.forName(
    spark,
    target_table_name
)

# Identify business columns available in the target
business_columns = [
    column
    for column in df_changes.columns
    if column not in [
        "SYS_CHANGE_VERSION",
        "SYS_CHANGE_OPERATION"
    ]
    and column in target_columns
]

# Prepare insert and update records
df_upserts = df_changes.filter(
    F.col("SYS_CHANGE_OPERATION").isin("I", "U")
).select(*business_columns)

# Build merge condition using primary keys
merge_condition = " AND ".join(
    [
        f"target.`{column}` = source.`{column}`"
        for column in PRIMARY_KEY_COLUMNS
    ]
)

# Prepare update and insert mappings
update_mapping = {
    column: f"source.`{column}`"
    for column in business_columns
    if column not in PRIMARY_KEY_COLUMNS
}

insert_mapping = {
    column: f"source.`{column}`"
    for column in business_columns
}

# Apply insert and update operations
merge_builder = (
    delta_target.alias("target")
    .merge(df_upserts.alias("source"), merge_condition)
)

if update_mapping:
    merge_builder = merge_builder.whenMatchedUpdate(
        set=update_mapping
    )

merge_builder.whenNotMatchedInsert(
    values=insert_mapping
).execute()

print("Insert and update operations applied successfully.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CELL 10: APPLY DELETE OPERATIONS
# Purpose: Delete records removed from the SQL Server source
# ------------------------------------------------------------

if delete_count > 0:

    # Select only primary key columns from deleted records
    df_delete_keys = df_deletes.select(*PRIMARY_KEY_COLUMNS).dropDuplicates()

    # Build primary key matching condition
    delete_condition = " AND ".join(
        [
            f"target.`{column}` = source.`{column}`"
            for column in PRIMARY_KEY_COLUMNS
        ]
    )

    # Delete matching records from the Lakehouse
    (
        delta_target.alias("target")
        .merge(
            df_delete_keys.alias("source"),
            delete_condition
        )
        .whenMatchedDelete()
        .execute()
    )

    print(f"Deleted records applied: {delete_count}")

else:
    print("No deleted records found.")

print("Lakehouse deletion processing completed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CELL 11: VALIDATE TARGET LAKEHOUSE TABLE
# Purpose: Verify target table and column compatibility
# ------------------------------------------------------------

target_table_name = f"{TargetSchema}.{TargetTable}"

if not spark.catalog.tableExists(target_table_name):
    raise ValueError(
        f"Target Lakehouse table does not exist: {target_table_name}"
    )

df_target_schema = spark.read.table(target_table_name)

target_columns = df_target_schema.columns

source_business_columns = [
    column
    for column in df_changes.columns
    if column not in [
        "SYS_CHANGE_VERSION",
        "SYS_CHANGE_OPERATION"
    ]
]

missing_target_columns = [
    column
    for column in source_business_columns
    if column not in target_columns
]

if missing_target_columns:
    raise ValueError(
        f"Target table is missing columns: {missing_target_columns}"
    )

print(f"Target table validated: {target_table_name}")
print("Target and staging business columns are compatible.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
