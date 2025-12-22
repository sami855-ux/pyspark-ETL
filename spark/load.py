import duckdb
from pyspark.sql import DataFrame

def load_to_duckdb(df: DataFrame, db_path="./duckdb/analytics.duckdb", table_name="incidents"):
    pdf = df.toPandas()
    con = duckdb.connect(database=db_path)
    
    # Check if table exists and append or create
    con.execute(f"""
        CREATE TABLE IF NOT EXISTS {table_name} AS SELECT * FROM pdf WHERE FALSE;
    """)  # Creates empty table with the same schema
    
    con.execute(f"INSERT INTO {table_name} SELECT * FROM pdf")
    con.close()
