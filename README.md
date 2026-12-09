# Healthcare-Data-Engineering
Healthcare Data Engineering using Microsoft Fabric

# Healthcare Fabric POC

## Project Overview
A Microsoft Fabric-based Healthcare Data Engineering solution using Lambda Architecture.

## Data Sources
1. SQL Server - HealthcareDB
2. SharePoint / OneDrive - CSV files
3. Streaming source - Future implementation

## Architecture
Lambda Architecture:
- Batch Processing (Cold Path)
- Stream Processing (Hot Path)

## ETL Framework
- Metadata-driven ingestion
- Full and incremental loading
- Pipeline and table-level audit logging
- Centralized execution control tables
- Failed record handling
- Error logging and recovery
- Idempotent reruns
- Reusable ETL notebooks

## Technology
- Microsoft Fabric
- Fabric Data Factory
- Lakehouse
- PySpark
- SQL
- GitHub

Healthcare-Fabric-POC/
│
├── README.md
│
├── docs/
│   ├── Architecture/
│   ├── Source_Analysis/
│   ├── Data_Model/
│   └── ETL_Design/
│
├── database/
│   ├── Control_Tables/
│   ├── Audit_Tables/
│   └── SQL_Scripts/
│
├── notebooks/
│   ├── Common/
│   ├── Batch_Ingestion/
│   ├── Transformation/
│   └── Validation/
│
├── pipelines/
│
├── configuration/
│   ├── Source_Config/
│   ├── Table_Config/
│   └── Environment_Config/
│
├── test/
│   ├── Data_Quality/
│   └── ETL_Testing/
│
└── .gitignore
