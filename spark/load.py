import duckdb
from pyspark.sql import DataFrame

def load_to_duckdb(df: DataFrame, db_path="./duckdb/analytics.duckdb", table_name="incidents", max_rows=10000):
    # Limit rows in Spark DF
    df_limited = df.limit(max_rows)

    # Convert to pandas
    pdf = df_limited.toPandas()

    # Connect to DuckDB
    con = duckdb.connect(database=db_path)

    # Create table if it doesn't exist with inferred schema
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS {table_name} AS SELECT * FROM pdf WHERE FALSE
    """)

    # Use DuckDB's Pandas binding to insert safely
    con.register("tmp_pdf", pdf)  # Register Pandas DF as a DuckDB temporary table
    con.execute(f"INSERT INTO {table_name} SELECT * FROM tmp_pdf")

    con.close()
