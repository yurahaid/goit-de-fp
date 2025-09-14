from dataclasses import dataclass
import os

from dotenv import load_dotenv


@dataclass
class MySQLConfig:
    url: str
    user: str
    password: str

@dataclass
class KafkaConfig:
    bootstrap_servers: list
    username: str 
    password: str
    security_protocol: str
    sasl_mechanism: str
    spark_config: str

def get_mysql_config() -> MySQLConfig:
    load_dotenv()
    return MySQLConfig(
        url=os.getenv("JDBC_URL"),
        user=os.getenv("JDBC_USER"),
        password=os.getenv("JDBC_PASSWORD"),
    )

def get_kafka_config() -> KafkaConfig:
    load_dotenv()
    return KafkaConfig(
        bootstrap_servers=os.getenv("KAFKA_BROKERS").split(","),
        username=os.getenv("KAFKA_SASL_USERNAME"),
        password=os.getenv("KAFKA_SASL_PASSWORD"),
        security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL"),
        sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM"),
        spark_config=os.getenv("KAFKA_SPARK_CONFIG")
    )