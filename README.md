# Crime Data ETL & Analysis – São Paulo, Brazil

## Project Overview

This project processes and analyzes **10 years of crime data** from the largest city in South America, São Paulo, Brazil. The dataset was collected via Brazil’s Freedom of Information law and includes all crime occurrences handled by the PM (Polícia Militar).

The goal of this project is to:

- Transform and clean the raw crime data using **PySpark**.
- Store the processed data efficiently in **DuckDB** for analytics.
- Enable visualization and potential predictive analysis on crime trends.

## Dataset

### Context

Brazil has a strong Freedom of Information law, allowing citizens to request public data. Despite legal access, bureaucracy often makes it hard to retrieve. This dataset represents a **massive information request** made to the São Paulo government, covering the last 10 years of crime records.

### Content

- Structured data about all crime occurrences acted upon by the PM.
- Inconsistent completeness due to delayed reporting in some areas.
- Excludes historical details of each crime report for privacy reasons.

### Inspiration

- Visualize how crime has evolved over time and across different areas of São Paulo.
- Predict high-risk times and locations to help police deployment and planning.

### Acknowledgements

Thanks to the **SSP (Secretaria de Segurança Pública)** for providing the dataset promptly.

## Architecture Diagram

```mermaid
    graph TB
    %% Data Sources
    CSV[CSV Dataset] --> Extract
    JSON[JSON Dataset] --> Extract
    Parquet[Parquet Dataset] --> Extract
    
    %% ETL Process
    Extract --> Transform[Transform with PySpark]
    Transform --> Load[Load to DuckDB]
    
    %% Orchestration & Scheduling
    Load --> Orchestrator[Prefect Orchestrator and<br/>Scheduled Execution]
    
    %% Data Modeling
    Orchestrator --> dbt[dbt Models<br/>Transform in DuckDB]
    
    %% Final Output
    dbt --> Dashboard[BI Dashboard]
    
    %% Dark Theme with better contrast
    style CSV fill:#1e293b,stroke:#334155,color:#f8fafc
    style JSON fill:#1e293b,stroke:#334155,color:#f8fafc
    style Parquet fill:#1e293b,stroke:#334155,color:#f8fafc
    style Transform fill:#0f172a,stroke:#1e293b,color:#f8fafc
    style Load fill:#0f172a,stroke:#1e293b,color:#f8fafc
    style Orchestrator fill:#3730a3,stroke:#4f46e5,color:#f8fafc
    style dbt fill:#1e293b,stroke:#334155,color:#f8fafc
    style Dashboard fill:#1e293b,stroke:#334155,color:#f8fafc
    
    %% Dark background for entire graph
    linkStyle default stroke:#64748b
```

## Installation & Running the Pipeline

### 1. Clone the Repository

```bash
git clone https://github.com/sami855-ux/pyspark-ETL.git
cd pyspark-ETL
```

### 2. Create a Python Environment

```bash
python -m venv venv
source venv/bin/activate  # Linux/macOS
venv\Scripts\activate     # Windows

```
### 3. Install Dependencies
   
```bash
pip install -r requirements.txt
```
Requirements include:
- pyspark
- duckdb
- perfect

### 4. Run ETL
```bash
python orechestration.py
```

This script will:
- Read the raw dataset (CSV, json and Parquet).
- Transform and clean the data using PySpark.
- Load it into a DuckDB database for analytics
- Give a proccesed parquet file


### 5. Query Data in DuckDB

```bash
import duckdb
con = duckdb.connect("duckdb/analytics.duckdb")
results = con.execute("SELECT crime_type, COUNT(*) FROM incidents GROUP BY crime_type").fetchall()
print(results)
```

## 👥 Team Members & Contributions

| ID         | Name                  | Role / Contribution                                             |
|------------|-----------------------|-----------------------------------------------------------------|
| dbu1402284 | Samuel Tale           | PySpark ETL scripts, data cleaning, and transformation          |
| dbu1401117 | Daniel Kumilachewu    | DuckDB integration, table creation, and loading functions       |
| dbu1402286 | Samuel Esubalew       | Data analysis, visualizations, and exploratory insights         |
| dbu1401987 | Biniyam Nibret        | Documentation, pipeline orchestration, and project management   |


## Orchestration & Scheduled Execution

The project includes a lightweight orchestration layer that coordinates the end-to-end ETL pipeline and supports scheduled execution through deployment configurations. This ensures the pipeline runs automatically at defined intervals with consistent and repeatable results.

Orchestration & Deployment Structure
```graphql
etl-spark/
├── orchestrator.py          # Main ETL orchestration file
├── deployments/             # Scheduling & execution configurations
│   ├── schedule.sh          # Shell script for scheduled execution
│   └── run_pipeline.sh      # Pipeline runner script
├── spark/
│   ├── extract.py           # Data extraction logic
│   ├── transform.py         # Data transformation logic
│   └── load.py 
```
### Orchestrator Overview

The orchestrator.py file acts as the central controller of the ETL pipeline. It sequentially executes Spark-based extraction, transformation, and loading tasks while managing execution flow and logging.

Key responsibilities:
- Initiates data extraction from the data/ directory
- Executes PySpark transformations
- Loads processed data into DuckDB (dev.duckdb)
- Controls task execution order (Extract → Transform → Load)
- Produces logs for monitoring and debugging
