from kafka.admin import NewTopic

from kafka import KafkaAdminClient
from kafka.errors import TopicAlreadyExistsError

from config import get_kafka_config


def new_admin_client() -> KafkaAdminClient:
    kafka_config = get_kafka_config()
    return KafkaAdminClient(
        bootstrap_servers=kafka_config.bootstrap_servers,
        security_protocol=kafka_config.security_protocol,
        sasl_mechanism=kafka_config.sasl_mechanism,
        sasl_plain_username=kafka_config.username,
        sasl_plain_password=kafka_config.password
    )


my_name = "yurii_haid"
topic_athlete_results = f'{my_name}_athlete_event_results'
topic_athlete_enriched_agg = f'{my_name}_athlete_enriched_agg'
num_partitions = 2
replication_factor = 1


def create_topic(topic_name: str):
    admin_client = new_admin_client()
    try:
        admin_client.create_topics(
            new_topics=[
                NewTopic(
                    name=topic_name,
                    num_partitions=num_partitions,
                    replication_factor=replication_factor)
            ], validate_only=False
        )
    except TopicAlreadyExistsError:
        pass
    finally:
        admin_client.close()
