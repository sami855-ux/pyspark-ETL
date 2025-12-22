import logging
from pathlib import Path
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

# Logging Configuration
# Sets up logging to show INFO-level messages with timestamps
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


class SparkDataExtractor:
    """
    SparkDataExtractor
    ------------------
    This class is responsible for:
    - Creating and managing a SparkSession
    - Extracting data from CSV, JSON, and Parquet files
    - Performing basic validation such as file existence checks
    """

    def __init__(self, app_name: str = "AdvancedETL"):
        """
        Constructor to initialize the application name
        and SparkSession reference.
        """
        self.app_name = app_name
        self.spark = None  # SparkSession will be created lazily

    def create_spark_session(self) -> SparkSession:
        """
        Creates and returns a SparkSession.
        If a session already exists, it reuses it.
        """
        if self.spark is None:
            logger.info(f"Initializing SparkSession with app name '{self.app_name}'")

            # Configure SparkSession with Parquet datetime compatibility settings
            self.spark = (
                SparkSession.builder
                .config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
                .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
                .appName(self.app_name)
                .getOrCreate()
            )

            logger.info("SparkSession created successfully")

        return self.spark

    def extract_csv(
        self,
        path: str,
        header: bool = True,
        infer_schema: bool = True
    ) -> DataFrame:
        """
        Reads a CSV file into a Spark DataFrame.

        Parameters:
        - path: file path to the CSV file
        - header: whether the CSV has a header row
        - infer_schema: whether Spark should infer column data types
        """

        # Ensure file exists before reading
        self._check_file_exists(path)

        spark = self.create_spark_session()
        logger.info(f"Reading CSV file from {path}")

        # Read CSV file
        df = (
            spark.read
            .option("header", header)
            .option("inferSchema", infer_schema)
            .csv(path)
        )

        # Remove corrupt records if Spark detects any
        if "_corrupt_record" in df.columns:
            df = df.filter(df["_corrupt_record"].isNull())

        logger.info(f"CSV data extracted successfully with {df.count()} records")
        return df

    def extract_json(self, path: str) -> DataFrame:
        """
        Reads a JSON file into a Spark DataFrame.
        """

        # Ensure file exists before reading
        self._check_file_exists(path)

        spark = self.create_spark_session()
        logger.info(f"Reading JSON file from {path}")

        # Read JSON file
        df = spark.read.json(path)

        logger.info(f"JSON data extracted successfully with {df.count()} records")
        return df

    def extract_parquet(self, path: str) -> DataFrame:
        """
        Reads a Parquet file into a Spark DataFrame.
        """

        # Ensure file exists before reading
        self._check_file_exists(path)

        spark = self.create_spark_session()
        logger.info(f"Reading Parquet file from {path}")

        # Read Parquet file
        df = spark.read.parquet(path)

        logger.info(f"Parquet data extracted successfully with {df.count()} records")
        return df

    def _check_file_exists(self, path: str):
        """
        Internal helper method to verify file existence.
        Raises an exception if the file does not exist.
        """

        if not Path(path).exists():
            logger.error(f"File not found at path: {path}")
            raise FileNotFoundError(f"File not found at path: {path}")
