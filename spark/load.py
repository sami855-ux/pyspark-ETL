import duckdb
from pyspark.sql import DataFrame

def load_to_duckdb(df: DataFrame, db_path="./duckdb/analytics.duckdb", table_name="transactions"):
    # Convert Spark DataFrame to Pandas (DuckDB reads pandas efficiently)
    pdf = df.toPandas()
    
    con = duckdb.connect(database=db_path)
    con.execute(f"CREATE TABLE IF NOT EXISTS {table_name} AS SELECT * FROM pdf")
    con.close()
