import os
import re

from pyspark.sql import DataFrame
from pyspark.sql.connect.session import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

from spark import init_spark


def clean_text(text):
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))


def read_bronze_table(spark: SparkSession, table_name: str) -> DataFrame:
    return spark.read.format("parquet").load(f"bronze/{table_name}")


def process_and_save_to_silver(spark: SparkSession, table_name: str):
    df = read_bronze_table(spark, table_name)
    clean_text_udf = udf(clean_text, StringType())

    text_columns = [field.name for field in df.schema.fields
                    if field.dataType.simpleString() == "string"]

    for col_name in text_columns:
        df = df.withColumn(col_name, clean_text_udf(df[col_name]))

    df = df.dropDuplicates()

    output_path = f"silver/{table_name}"
    df.write.mode("overwrite").format("parquet").save(output_path)
    df.show()


if __name__ == "__main__":
    bronze_dir = "bronze"
    spark = init_spark("FinalProjectBronzeToSilver")
    tables = [d for d in os.listdir(bronze_dir)
              if os.path.isdir(os.path.join(bronze_dir, d)) and not d.startswith('.')]

    for table in tables:
        process_and_save_to_silver(spark, table)

    spark.stop()


