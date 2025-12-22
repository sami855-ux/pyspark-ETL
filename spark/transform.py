from pyspark.sql import DataFrame
from pyspark.sql.functions import col, when, expr
from typing import List, Dict, Union

class DataFrameTransformer:
    """
    A class for applying common transformations to a PySpark DataFrame.
    """

    def __init__(self, df: DataFrame):
        self.df = df

    # -----------------------
    # Row and Column Operations
    # -----------------------
    def filter_rows(self, condition: Union[str, 'Column']) -> 'DataFrameTransformer':
        self.df = self.df.filter(condition)
        return self

    def select_columns(self, columns: List[str]) -> 'DataFrameTransformer':
        self.df = self.df.select(*columns)
        return self

    def rename_columns(self, rename_map: Dict[str, str]) -> 'DataFrameTransformer':
        for old, new in rename_map.items():
            self.df = self.df.withColumnRenamed(old, new)
        return self

    def fill_nulls(self, fill_map: Dict[str, any]) -> 'DataFrameTransformer':
        self.df = self.df.fillna(fill_map)
        return self

    def add_column(self, column_name: str, value: Union['Column', str, int, float]) -> 'DataFrameTransformer':
        self.df = self.df.withColumn(column_name, value)
        return self

    def add_conditional_column(self, column_name: str, condition: 'Column', true_value: any, false_value: any) -> 'DataFrameTransformer':
        self.df = self.df.withColumn(column_name, when(condition, true_value).otherwise(false_value))
        return self

    # -----------------------
    # Sorting and Aggregation
    # -----------------------
    def sort_dataframe(self, columns: List[str], ascending: bool = True) -> 'DataFrameTransformer':
        self.df = self.df.orderBy([col(c).asc() if ascending else col(c).desc() for c in columns])
        return self

    def aggregate_data(self, group_by_cols: List[str], agg_map: Dict[str, str]) -> 'DataFrameTransformer':
        from pyspark.sql import functions as F
        agg_exprs = []
        for col_name, func in agg_map.items():
            func_lower = func.lower()
            if func_lower == "sum":
                agg_exprs.append(F.sum(col_name).alias(f"{col_name}_sum"))
            elif func_lower == "count":
                agg_exprs.append(F.count(col_name).alias(f"{col_name}_count"))
            elif func_lower == "avg":
                agg_exprs.append(F.avg(col_name).alias(f"{col_name}_avg"))
            elif func_lower == "max":
                agg_exprs.append(F.max(col_name).alias(f"{col_name}_max"))
            elif func_lower == "min":
                agg_exprs.append(F.min(col_name).alias(f"{col_name}_min"))
        self.df = self.df.groupBy(*group_by_cols).agg(*agg_exprs)
        return self

    # -----------------------
    # Expression-Based Column
    # -----------------------
    def add_expr_column(self, column_name: str, expression: str) -> 'DataFrameTransformer':
        self.df = self.df.withColumn(column_name, expr(expression))
        return self

    # -----------------------
    # Row Cleaning / Dropping
    # -----------------------
    def drop_null_rows(self, columns: List[str], how: str = "any") -> 'DataFrameTransformer':
        """
        Drop rows with nulls in specified columns.
        `how` can be 'any' (default) or 'all'.
        """
        self.df = self.df.dropna(subset=columns, how=how)
        return self

    def drop_all_null_rows(self) -> 'DataFrameTransformer':
        """Drop rows where all columns are null."""
        self.df = self.df.dropna(how="all")
        return self

    def drop_duplicates(self, columns: List[str] = None) -> 'DataFrameTransformer':
        """
        Drop duplicate rows.
        If columns are provided, duplicates are checked based on those columns.
        """
        if columns:
            self.df = self.df.dropDuplicates(columns)
        else:
            self.df = self.df.dropDuplicates()
        return self

    def drop_invalid_numeric(self, column: str, min_value: float = None, max_value: float = None) -> 'DataFrameTransformer':
        """
        Drop rows where numeric values are outside valid ranges.
        """
        condition = None
        if min_value is not None:
            condition = col(column) >= min_value
        if max_value is not None:
            condition = (condition & (col(column) <= max_value)) if condition is not None else col(column) <= max_value
        if condition is not None:
            self.df = self.df.filter(condition)
        return self

    def drop_invalid_values(self, column: str, valid_values: List[any]) -> 'DataFrameTransformer':
        """Keep only rows where column values are in valid_values."""
        self.df = self.df.filter(col(column).isin(valid_values))
        return self

    # -----------------------
    # Get the final DataFrame
    # -----------------------
    def get(self) -> DataFrame:
        return self.df
