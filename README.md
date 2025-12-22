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
    A[CSV Files] --> E[Extract]
    B[Parquet Files] --> E
    C[JSON/API Data] --> E
    D[Database Sources] --> E
    E --> F[📦 Orchestration]
    F --> G[⚡ PySpark Processing]
    G --> H[Data Cleaning]
    H --> I[Aggregation]
    I --> J[Feature Engineering]
    J --> K[Quality Validation]
    K --> L[🦆 DuckDB Storage]
    L --> M[📈 BI Dashboard]
    M --> N[Tableau]
    M --> O[Looker]
    M --> P[Power BI]
    
    style A fill:#e1f5fe
    style B fill:#e1f5fe
    style C fill:#e1f5fe
    style D fill:#e1f5fe
    style F fill:#f3e5f5
    style G fill:#e8f5e8
    style L fill:#fff3e0
```

## Installation & Running the Pipeline

### 1. Clone the Repository

```bash
git clone https://github.com/yourusername/crime-data-etl.git
cd crime-data-etl
```

### 2. Create a Python Environment

```bash
python -m venv venv
source venv/bin/activate  # Linux/macOS
venv\Scripts\activate     # Windows

```
