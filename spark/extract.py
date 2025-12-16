import logging
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

class SparkDataExtractor:
    """
    A class for managing SparkSession and extracting data from CSV, JSON, and Parquet files.
    """

    def __init__(self, app_name: str = "AdvancedETL"):
        self.app_name = app_name
        self.spark = None

    def create_spark_session(self) -> SparkSession:
        """Create and return a SparkSession."""
        if self.spark is None:
            logger.info(f"Initializing SparkSession with app name '{self.app_name}'")
            self.spark = SparkSession.builder.appName(self.app_name).getOrCreate()
            logger.info("SparkSession created successfully")
        return self.spark

    def extract_csv(self, path: str, header: bool = True, infer_schema: bool = True) -> DataFrame:
        """Extract data from a CSV file into a Spark DataFrame."""
        self._check_file_exists(path)
        spark = self.create_spark_session()
        logger.info(f"Reading CSV file from {path}")
        df = spark.read.option("header", header).option("inferSchema", infer_schema).csv(path)

        # Filter out corrupt records
        if "_corrupt_record" in df.columns:
            df = df.filter(df["_corrupt_record"].isNull())

        logger.info(f"CSV data extracted successfully with {df.count()} records")
        return df

   

    def extract_json(self, path: str) -> DataFrame:
        self._check_file_exists(path)
        spark = self.create_spark_session()
        logger.info(f"Reading JSON file from {path}")

        # Read JSON with multiline
        df = spark.read.option("multiLine", True).json(path)

        # Explode the items array
        df = df.select(F.explode("items").alias("item"))

        # Flatten nested fields
        df_flat = df.select(
            F.col("item.id").alias("id"),
            F.col("item.kind").alias("kind"),
            F.col("item.etag").alias("etag"),
            F.col("item.snippet.channelId").alias("channelId"),
            F.col("item.snippet.title").alias("title"),
            F.col("item.snippet.assignable").alias("assignable")
        )

        logger.info(f"JSON data extracted successfully with {df_flat.count()} records")
        return df_flat


    def extract_parquet(self, path: str) -> DataFrame:
        """Extract data from a Parquet file into a Spark DataFrame."""
        self._check_file_exists(path)
        spark = self.create_spark_session()
        logger.info(f"Reading Parquet file from {path}")
        df = spark.read.parquet(path)
        logger.info(f"Parquet data extracted successfully with {df.count()} records")
        return df

    def _check_file_exists(self, path: str):
        """Internal method to check if a file exists."""
        if not Path(path).exists():
            logger.error(f"File not found at path: {path}")
            raise FileNotFoundError(f"File not found at path: {path}")
