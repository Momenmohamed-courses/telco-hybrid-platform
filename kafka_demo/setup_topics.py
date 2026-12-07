"""Create the Kafka topic for live activity events. Safe to run again."""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from app.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC

PARTITIONS = 3


def create_topic() -> None:
    """Create the topic."""
    admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    try:
        topic = NewTopic(name=KAFKA_TOPIC, num_partitions=PARTITIONS, replication_factor=1)
        admin.create_topics([topic])
        print(f"created topic {KAFKA_TOPIC}")
    except TopicAlreadyExistsError:
        print(f"topic {KAFKA_TOPIC} already exists")
    finally:
        admin.close()


if __name__ == "__main__":
    create_topic()
