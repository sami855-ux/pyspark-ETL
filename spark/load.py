# DuckDB is an in-process analytical database
import duckdb

# Spark DataFrame type hint for better readability and tooling support
from pyspark.sql import DataFrame


def load_to_duckdb(
    df: DataFrame,
    db_path="./duckdb/analytics.duckdb",
    table_name="incidents",
    max_rows=10000
):
    # -----------------------------------
    # Limit the number of rows in Spark DF
    # -----------------------------------
    # This prevents loading very large datasets into memory
    df_limited = df.limit(max_rows)

    # -----------------------------------
    # Convert Spark DataFrame to Pandas
    # -----------------------------------
    # DuckDB integrates natively with Pandas DataFrames
    pdf = df_limited.toPandas()

    # -----------------------------------
    # Connect to DuckDB database
    # -----------------------------------
    # If the database file does not exist, DuckDB creates it
    con = duckdb.connect(database=db_path)

    # -----------------------------------
    # Create target table if it doesn't exist
    # -----------------------------------
    # The WHERE FALSE ensures:
    # - Table schema is created
    # - No data is inserted at this step
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS {table_name} AS
        SELECT * FROM pdf WHERE FALSE
    """)

    # -----------------------------------
    # Register Pandas DataFrame in DuckDB
    # -----------------------------------
    # This makes the Pandas DF accessible in SQL as a temporary table
    con.register("tmp_pdf", pdf)

    # -----------------------------------
    # Insert data into DuckDB table
    # -----------------------------------
    # Data is inserted safely using DuckDB's Pandas binding
    con.execute(f"""
        INSERT INTO {table_name}
        SELECT * FROM tmp_pdf
    """)

    # -----------------------------------
    # Close the database connection
    # -----------------------------------
    con.close()
