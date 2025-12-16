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
    df_csv = extractor.extract_csv("./data/raw/data_1.csv")

    logger.info("Extracting Parquet data")
    df_parquet = extractor.extract_parquet("./data/raw/data2.parquet")

    logger.info("Data extraction completed successfully")
    return df_csv, df_parquet


@task
def transform_task(dfs):
    logger = get_run_logger()
    logger.info("Starting data transformation")

    # 1. Combine DataFrames
    combined_df = dfs[0]
    for df in dfs[1:]:
        combined_df = combined_df.unionByName(df, allowMissingColumns=True)

    logger.info("DataFrames combined")

    # 2. Apply transformations
    transformer = DataFrameTransformer(combined_df)
    df_transformed = (
        transformer
        .fill_nulls({})
        .get()
    )

    logger.info("Data transformation completed successfully")
    return df_transformed


@task
def load_task(df):
    logger = get_run_logger()
    logger.info("Starting load to DuckDB")

    load_to_duckdb(df)

    logger.info("Data successfully loaded into DuckDB")


# Flow
@flow(name="BigData_ETL_Pipeline")
def etl_pipeline():
    logger = get_run_logger()
    logger.info("ETL pipeline started")

    dfs = extract_task()
    df_transformed = transform_task(dfs)
    load_task(df_transformed)  # enable when ready

    logger.info("ETL pipeline completed successfully")


if __name__ == "__main__":
    etl_pipeline()
