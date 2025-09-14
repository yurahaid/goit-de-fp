from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, current_timestamp, col, regexp_replace
from pyspark.sql.types import DoubleType
from spark import init_spark


def aggregate_stats(spark: SparkSession):
    # зчитуємо дві таблиці: silver/athlete_bio та silver/athlete_event_results,
    df_athlete_bio = spark.read.format("parquet").load("silver/athlete_bio")
    df_athlete_event_results = spark.read.format("parquet").load("silver/athlete_event_results")

    df_athlete_bio = df_athlete_bio.withColumn(
        "weight",
        regexp_replace(col("weight"), ",", ".")
    ).withColumn(
        "height",
        regexp_replace(col("height"), ",", ".")
    )

    df_athlete_bio = df_athlete_bio.filter(
        col("weight").isNotNull() & col("height").isNotNull()
    )

    df_athlete_bio = df_athlete_bio.withColumn(
        "weight",
        regexp_replace(col("weight"), ",", ".").cast(DoubleType())
    ).withColumn(
        "height",
        regexp_replace(col("height"), ",", ".").cast(DoubleType())
    )


    # Робимо join за колонкою athlete_id
    df_joined = df_athlete_bio.alias("bio").join(df_athlete_event_results.alias("results"), "athlete_id", "inner")
    df_joined = df_joined.filter(col("weight").isNotNull() & col("height").isNotNull())

    # для кожної комбінації цих 4 стовпчиків — sport, medal, sex, country_noc — знаходжу середні значення weight і height
    df_aggregated = df_joined.groupBy("sport", "medal", "sex", col("bio.country_noc").alias("country_noc")) \
        .agg(
        avg("weight").alias("avg_weight"),
        avg("height").alias("avg_height")
    )

    # Додаю колонку timestamp з часовою міткою виконання програми
    df_final = df_aggregated.withColumn("timestamp", current_timestamp())

    # Записую дані в gold/avg_stats
    output_path = "gold/avg_stats"
    df_final.write.mode("overwrite").format("parquet").save(output_path)

    df_final.show(truncate=False)

if __name__ == "__main__":
    spark = init_spark("FinalProjectSilverToGold")
    aggregate_stats(spark)
    spark.stop()