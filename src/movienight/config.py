import os
from pathlib import Path

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27018")
DB_NAME = os.getenv("MONGO_DB", "movienight")
DATA_DIR = Path(os.getenv("DATA_DIR", "data/ml-32m"))

# Spark
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "4g")
SPARK_MONGO_URI = os.getenv("SPARK_MONGO_URI", MONGO_URI)
MONGO_SPARK_PACKAGE = os.getenv(
    "MONGO_SPARK_PACKAGE", "org.mongodb.spark:mongo-spark-connector_2.13:11.1.0"
)
MIN_RATINGS_TOPN = int(os.getenv("MIN_RATINGS_TOPN", "500"))
