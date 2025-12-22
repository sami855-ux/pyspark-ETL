from prefect import flow, task, get_run_logger
from spark.extract import SparkDataExtractor
from spark.transform import DataFrameTransformer
from spark.load import load_to_duckdb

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

    # 1. Combine DataFrames safely
    combined_df = dfs[0]
    for df in dfs[1:]:
        # unionByName with allowMissingColumns handles different schemas
        combined_df = combined_df.unionByName(df, allowMissingColumns=True)

    logger.info("DataFrames combined")

    # 2. Apply transformations using your transformer
    transformer = DataFrameTransformer(combined_df)
    df_transformed = transformer.fill_nulls({}).get()

    logger.info("Data transformation completed successfully")
    return df_transformed


@task
def load_task(df):
    logger = get_run_logger()
    logger.info("Starting load to DuckDB")

    # Load into DuckDB
    load_to_duckdb(df)
    logger.info("Data successfully loaded into DuckDB")

    # Write to Parquet
    output_parquet_path = "./data/processed/incidents.parquet"

    # Ensure the folder exists
    import os
    os.makedirs(os.path.dirname(output_parquet_path), exist_ok=True)

    # Convert Spark DF to Pandas for writing
    pdf = df.toPandas()

    # Save Parquet
    pdf.to_parquet(output_parquet_path, index=False)
    logger.info(f"Data written to Parquet at {output_parquet_path}")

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
