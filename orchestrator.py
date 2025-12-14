from prefect import flow, task
from spark.extract import SparkDataExtractor
from spark.transform import DataFrameTransformer
from spark.load import load_to_duckdb

# -------------------------------
# Tasks
# -------------------------------
@task
def extract_task():
    extractor = SparkDataExtractor()

    df_csv = extractor.extract_csv("./data/raw/data_1.csv")
    df_parquet = extractor.extract_parquet("./data/raw/data2.parquet")

    return df_csv, df_parquet


@task
def transform_task(dfs):
    """
    Use DataFrameTransformer class properly
    """
    # 1. Combine DataFrames (simple + generic)
    combined_df = dfs[0]
    for df in dfs[1:]:
        combined_df = combined_df.unionByName(df, allowMissingColumns=True)

    # 2. Apply transformations using your class
    transformer = DataFrameTransformer(combined_df)
    df_transformed = (
        transformer
        # keep it generic (example only)
        .fill_nulls({})
        .get()
    )

    return df_transformed


@task
def load_task(df):
    load_to_duckdb(df)


# -------------------------------
# Flow
# -------------------------------
@flow(name="BigData_ETL_Pipeline")
def etl_pipeline():
    dfs = extract_task()
    df_transformed = transform_task(dfs)
    # load_task(df_transformed)  # enable when ready


if __name__ == "__main__":
    etl_pipeline()
