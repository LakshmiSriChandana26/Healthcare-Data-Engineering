# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

# ------------------------------------------------------------
# STEP 1: INSPECT SOURCE PATIENT TABLE
# Purpose: Read source data and inspect column names and types
# ------------------------------------------------------------

SOURCE_TABLE = "synthea.Patients"

df_patients = spark.read.table(SOURCE_TABLE)

print("Source table:", SOURCE_TABLE)
print("Total columns:", len(df_patients.columns))

df_patients.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
