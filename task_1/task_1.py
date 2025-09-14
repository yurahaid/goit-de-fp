import os

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import from_json, col, regexp_replace, avg, current_timestamp
from pyspark.sql.types import StringType, IntegerType, StructType, StructField

from config import get_mysql_config, get_kafka_config
from setup_topics import create_topic, topic_athlete_results, topic_athlete_enriched_agg

def write_to_kafka(src_df: DataFrame, topic: str):
    src_df.selectExpr("to_json(struct(*)) AS value") \
        .write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_config.bootstrap_servers[0]) \
        .option("kafka.security.protocol", kafka_config.security_protocol) \
        .option("kafka.sasl.mechanism", kafka_config.sasl_mechanism) \
        .option("kafka.sasl.jaas.config", kafka_config.spark_config) \
        .option("topic", topic) \
        .save()


def read_from_kafka(spark_session: SparkSession, topic: str) -> DataFrame:
    return spark_session \
        .readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", kafka_config.bootstrap_servers[0]) \
        .option("kafka.security.protocol", kafka_config.security_protocol) \
        .option("kafka.sasl.mechanism", kafka_config.sasl_mechanism) \
        .option("kafka.sasl.jaas.config", kafka_config.spark_config) \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .option("maxOffsetsPerTrigger", "10000") \
        .load()

def create_table_with_spark(spark_session: SparkSession):
    from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, IntegerType

    schema = StructType([
        StructField("sport", StringType(), False),
        StructField("medal", StringType(), False),
        StructField("sex", StringType(), False),
        StructField("country_noc", StringType(), False),
        StructField("avg_height", DoubleType(), True),
        StructField("avg_weight", DoubleType(), True),
        StructField("calculation_timestamp", TimestampType(), True)
    ])

    empty_df = spark_session.createDataFrame([], schema)

    empty_df.write \
        .format("jdbc") \
        .option("url", mysql_config.url) \
        .option("dbtable", "athlete_enriched_agg_yurii_haid") \
        .option("user", mysql_config.user) \
        .option("password", mysql_config.password) \
        .option("driver", "com.mysql.cj.jdbc.Driver") \
        .option("createTableOptions",
                "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4") \
        .mode("overwrite") \
        .save()

    print("Table created via Spark")

def read_bio(spark_session: SparkSession) -> DataFrame:
    return spark_session.read.format('jdbc').options(
        url=mysql_config.url,
        driver='com.mysql.cj.jdbc.Driver',
        dbtable="athlete_bio",
        user=mysql_config.user,
        password=mysql_config.password) \
        .load()


def filter_empty_values(df: DataFrame) -> DataFrame:
    df = df.withColumn("height", regexp_replace("height", ",", "."))
    df = df.withColumn("weight", regexp_replace("weight", ",", "."))

    return df.filter(
        (col("height").isNotNull() & (col("height") != "") & col("height").cast("double").isNotNull()) &
        (col("weight").isNotNull() & (col("weight") != "") & col("weight").cast("double").isNotNull())
    )


# Етап 3.1 Читаємо дані з mysql таблиці athlete_event_results
def read_athlete_results_from_mysql(spark_session: SparkSession) -> DataFrame:
    return spark_session.read.format('jdbc').options(
        url=mysql_config.url,
        driver='com.mysql.cj.jdbc.Driver',
        dbtable="athlete_event_results",
        user=mysql_config.user,
        password=mysql_config.password) \
        .load()


# Етап 3.2 записуємо athlete_event_results в kafka топік
def write_athlete_results_to_kafka(spark_session: SparkSession):
    create_topic(topic_athlete_results)
    athlete_results_mysql_df = read_athlete_results_from_mysql(spark_session)
    write_to_kafka(athlete_results_mysql_df, topic_athlete_results)


# Етап 3.3 читаємо athlete_event_results з kafka
def read_athlete_results_from_kafka(spark_session: SparkSession) -> DataFrame:
    kafka_df = read_from_kafka(spark_session, topic_athlete_results)

    # Define schema for incoming JSON data
    json_schema = StructType([
        StructField("result_id", IntegerType(), False),
        StructField("athlete_id", IntegerType(), False),
        StructField("event", StringType(), False),
        StructField("edition", StringType(), False),
        StructField("edition_id", IntegerType(), False),
        StructField("country_noc", StringType(), False),
        StructField("sport", StringType(), False),
        StructField("athlete", StringType(), False),
        StructField("pos", StringType(), False),
        StructField("medal", StringType(), True),
        StructField("isTeamSport", StringType(), False),
    ])

    return kafka_df.selectExpr("CAST(value AS STRING) AS value_deserialized") \
        .withColumn("value_json", from_json(col("value_deserialized"), json_schema)) \
        .select("value_json.*") \
        .drop("value_json", "value_deserialized")

def join_athlete_bio_and_results(result_kafka_df: DataFrame, bio_df: DataFrame) -> DataFrame:
    df = result_kafka_df.join(bio_df, bio_df.athlete_id == result_kafka_df.athlete_id, "inner")

    return df.drop(bio_df.country_noc)

def aggregate_stats(df: DataFrame):
    return  df.groupBy(
        "sport", "medal", "sex", "country_noc"
    ).agg(
        avg(col("height").cast("double")).alias("avg_height"),
        avg(col("weight").cast("double")).alias("avg_weight"),
        current_timestamp().alias("calculation_timestamp")
    )

def foreach_batch_function(batch_df, batch_id):
    write_to_kafka(batch_df, topic_athlete_enriched_agg)

    batch_df.write \
        .format("jdbc") \
        .options(
        url=mysql_config.url,
        driver='com.mysql.cj.jdbc.Driver',
        dbtable="athlete_enriched_agg_yurii_haid",
        user=mysql_config.user,
        password=mysql_config.password) \
        .mode("append") \
        .save()


if __name__ == "__main__":
    mysql_config = get_mysql_config()
    kafka_config = get_kafka_config()

    os.environ[
        'PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-streaming-kafka-0-10_2.13:4.0.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 pyspark-shell'

    spark = SparkSession.builder \
        .config("spark.jars", "resources/mysql-connector-j-8.0.32.jar") \
        .appName("FinalProjectPart1") \
        .getOrCreate()

    # Етап 1. Зчитати дані фізичних показників атлетів за допомогою Spark з MySQL таблиці olympic_dataset.athlete_bio (база даних і Credentials до неї вам будуть надані).
    bio_df = read_bio(spark)
    # 2. Відфільтрувати дані, де показники зросту та ваги є порожніми або не є числами. Можна це зробити на будь-якому етапі вашої програми.
    bio_df = filter_empty_values(bio_df)

    bio_df.cache()

    # Етап 3. Зчитати дані з mysql таблиці athlete_event_results і записати в кафка топік athlete_event_results. Зчитати дані з результатами змагань з Kafka-топіку athlete_event_results. Дані з json-формату необхідно перевести в dataframe-формат, де кожне поле json є окремою колонкою.
    write_athlete_results_to_kafka(spark)
    result_kafka_df = read_athlete_results_from_kafka(spark)

    # Eтап 4. Об’єднати дані з результатами змагань з Kafka-топіку з біологічними даними з MySQL таблиці за допомогою ключа athlete_id.
    event_stream_enriched = join_athlete_bio_and_results(result_kafka_df, bio_df)

    # Етап 5. Знайти середній зріст і вагу атлетів індивідуально для кожного виду спорту, типу медалі або її відсутності, статі, країни (country_noc). Додайте також timestamp, коли розрахунки були зроблені.
    aggregated_df = aggregate_stats(event_stream_enriched)


    # Етап 6. Зробіть стрим даних (за допомогою функції forEachBatch)
    # а) вихідний кафка-топік,
    # b) базу даних.
    create_topic(topic_athlete_enriched_agg)
    create_table_with_spark(spark)

    aggregated_df \
        .writeStream \
        .foreachBatch(foreach_batch_function) \
        .outputMode("update") \
        .start() \
        .awaitTermination()

    spark.stop()
