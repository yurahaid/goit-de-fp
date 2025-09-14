from pyspark.sql import SparkSession


def init_spark(app_name: str) -> SparkSession:
    return SparkSession.builder \
        .master("local[*]") \
        .config("spark.sql.shuffle.partitions", "2") \
        .appName(app_name) \
        .getOrCreate()