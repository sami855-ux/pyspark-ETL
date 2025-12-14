import duckdb
from typing import Any, List, Tuple, Optional

class DuckDBManager:
    """
    A simple manager class for DuckDB operations.
    """

    def __init__(self, db_path: str = "./duckdb/analytics.duckdb"):
        self.db_path = db_path
        self.con = None

    def connect(self):
        """Create a connection to DuckDB."""
        if self.con is None:
            self.con = duckdb.connect(database=self.db_path)
        return self.con

    def close(self):
        """Close the DuckDB connection."""
        if self.con is not None:
            self.con.close()
            self.con = None

    def init_transactions_table(self):
        """Create the transactions table if it does not exist."""
        con = self.connect()
        con.execute("""
            CREATE TABLE IF NOT EXISTS transactions (
                id INTEGER,
                transaction_amount DOUBLE,
                date TIMESTAMP,
                user_id INTEGER
            )
        """)

    def insert_transaction(self, transaction: Tuple[int, float, str, int]):
        """
        Insert a single transaction into the transactions table.

        Args:
            transaction: Tuple in the format (id, transaction_amount, date, user_id)
        """
        con = self.connect()
        con.execute(
            "INSERT INTO transactions VALUES (?, ?, ?, ?)", transaction
        )

    def insert_transactions(self, transactions: List[Tuple[int, float, str, int]]):
        """
        Insert multiple transactions at once.

        Args:
            transactions: List of tuples
        """
        con = self.connect()
        con.executemany(
            "INSERT INTO transactions VALUES (?, ?, ?, ?)", transactions
        )

    def query_transactions(self, sql: str) -> list:
        """
        Run a query on the transactions table.

        Args:
            sql: SQL query string

        Returns:
            List of tuples with the query result
        """
        con = self.connect()
        result = con.execute(sql).fetchall()
        return result

    def delete_transactions(self, condition: str):
        """
        Delete transactions matching a condition.

        Args:
            condition: SQL condition (e.g., "transaction_amount < 0")
        """
        con = self.connect()
        con.execute(f"DELETE FROM transactions WHERE {condition}")
