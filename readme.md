End-to-End Data Engineering Pipeline
----------------------------------------------------
AWS S3 → Apache Spark → Snowflake → dbt → Airflow

Architecture Diagram:
----------------------------------------------------
CSV Files
     │
     ▼
AWS S3
     │
     ▼
Apache Spark
(Cleansing & Validation)
     │
     ▼
Snowflake
(RAW → STAGING → MART)
     │
     ▼
dbt
(Transformations + Tests)
     │
     ▼
Airflow
(Orchestration)

Tech Stack:
----------------------------------------------------
Snowflake
Apache Spark
Python
SQL
dbt
Apache Airflow
AWS S3
Git

Features:
----------------------------------------------------
✔ Incremental Loading
✔ Data Validation
✔ Logging
✔ Error Handling
✔ Config Driven Pipeline
✔ Modular Code
✔ Scalable ETL Design
✔ dbt Tests
✔ Git Version Control

Folder Structure:
----------------------------------------------------
config/
spark_jobs/
dbt/
requirements.txt
README.md

Future Enhancements:
----------------------------------------------------
Airflow DAG
Snowflake Tasks
Monitoring
Unit Testing
Docker
CI/CD
