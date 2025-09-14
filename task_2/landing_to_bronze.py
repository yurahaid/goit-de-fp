import requests
from pyspark.sql import SparkSession

from spark import init_spark

data_sources = ("athlete_bio", "athlete_event_results")


def download_data(local_file_path):
    url = "https://ftp.goit.study/neoversity/"
    downloading_url = url + local_file_path + ".csv"
    print(f"Downloading from {downloading_url}")
    response = requests.get(downloading_url)

    # Check if the request was successful (status code 200)
    if response.status_code == 200:
        # Open the local file in write-binary mode and write the content of the response to it
        output = f"{local_file_path}.csv"
        with open(output, 'wb') as file:
            file.write(response.content)
        print(f"File downloaded successfully and saved as {output}")
    else:
        exit(f"Failed to download the file. Status code: {response.status_code}")


def download_data_from_sources(sources: tuple):
    for data_source in sources:
        download_data(data_source)


def convert_to_parquet(spark_session: SparkSession, sources: tuple):
    for data_source in data_sources:
        df = spark.read \
            .option("header", "true") \
            .option("inferSchema", "true") \
            .csv(f"{data_source}.csv")

        df.write.mode("overwrite").parquet(f"bronze/{data_source}")
        df.show()


if __name__ == "__main__":
    spark = init_spark("FinalProjectLandingToBronze")
    download_data_from_sources(data_sources)
    convert_to_parquet(spark, data_sources)
    spark.stop()
