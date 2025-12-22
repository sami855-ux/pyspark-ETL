from prefect import flow, task, get_run_logger
from spark.extract import SparkDataExtractor
from spark.transform import DataFrameTransformer
from spark.load import load_to_duckdb
import os

# Tasks
@task
def extract_task():
    logger = get_run_logger()
    logger.info("Starting data extraction")

    extractor = SparkDataExtractor()

    logger.info("Extracting CSV data")
    df_csv = extractor.extract_csv("./data/raw/2009_BO.csv")

    logger.info("Extracting Parquet data")
    df_parquet = extractor.extract_parquet("./data/raw/2007_BO.parquet")
    
    logger.info("Extracting JSON data")
    df_json = extractor.extract_json("./data/raw/2008_BO.json")

    logger.info("Data extraction completed successfully")
    return df_csv, df_parquet, df_json


@task
def transform_task(dfs):
    logger = get_run_logger()
    logger.info("Starting data transformation")

    # 1️⃣ Combine DataFrames safely
    combined_df = dfs[0]
    for df in dfs[1:]:
        combined_df = combined_df.unionByName(df, allowMissingColumns=True)
    logger.info("DataFrames combined")

    # 2️⃣ Apply transformations using DataFrameTransformer
    transformer = DataFrameTransformer(combined_df)

    df_transformed = (
        transformer
        # Fill nulls for non-critical columns if desired
        .fill_nulls({
            "FLAG_STATUS13": "UNKNOWN",
            "SEXO_PESSOA": "N/A",
            "COR": "N/A",
            "DESCR_PROFISSAO": "N/A"
        })
        .get()
    )

    logger.info(f"Data transformation completed successfully. Row count: {df_transformed.count()}")

    return df_transformed

@task
def load_task(df, max_rows=10000):
    logger = get_run_logger()
    logger.info("Starting load to DuckDB")

    # Limit the DataFrame first
    df_limited = df.limit(max_rows)
    
    # 1️⃣ Load into DuckDB
    load_to_duckdb(df_limited)
    logger.info("Data successfully loaded into DuckDB")

    # 2️⃣ Get row count (of the limited DataFrame)
    row_count = df_limited.count()
    logger.info(f"Number of rows loaded: {row_count}")

    # 4️⃣ Write to CSV
    output_csv_path = "./data/processed/incidents.csv"
    os.makedirs(os.path.dirname(output_csv_path), exist_ok=True)
    df_limited.toPandas().to_csv(output_csv_path, index=False)
    logger.info(f"Data written to CSV at {output_csv_path}")

    return row_count

# Flow
@flow(name="BigData_ETL_Pipeline")
def etl_pipeline():
    logger = get_run_logger()
    logger.info("ETL pipeline started")

    # Extract
    dfs = extract_task()

    # Transform
    df_transformed = transform_task(dfs)

    # Load
    load_task(df_transformed)

    logger.info("ETL pipeline completed successfully")


if __name__ == "__main__":
    etl_pipeline()
