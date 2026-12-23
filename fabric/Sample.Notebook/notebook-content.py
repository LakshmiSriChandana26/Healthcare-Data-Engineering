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

for table_name in [
    "StreamingCheckpoint",
    "StreamingExecutionLog",
    "Meta_SourceConfig"
]:
    print(f"\n========== {table_name} ==========")

    if spark.catalog.tableExists(table_name):
        spark.table(table_name).printSchema()
    else:
        print("Table does not exist")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F
TABLE_NAME = "PatientAdmission"
SOURCE_SYSTEM_NAME = "HealthcareLakehouseFiles"

display(
    spark.table("Meta_SourceConfig")
    .filter(
        (F.col("SourceSystemName") == SOURCE_SYSTEM_NAME) &
        (F.col("TargetRawTableName") == TABLE_NAME) &
        (F.col("IsActive") == True)
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print("Table exists:", spark.catalog.tableExists("PatientAdmission"))

if spark.catalog.tableExists("PatientAdmission"):
    df = spark.table("PatientAdmission")
    print("Total records:", df.count())
    df.show(5, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
