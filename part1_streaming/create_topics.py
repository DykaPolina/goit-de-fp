"""Створення вхідного топіку з результатами змагань і вихідного топіку з агрегатами."""
import time

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from configs import EVENTS_TOPIC, OUTPUT_TOPIC, kafka_config

admin_client = KafkaAdminClient(**kafka_config)

for name in (EVENTS_TOPIC, OUTPUT_TOPIC):
    try:
        admin_client.create_topics(
            new_topics=[NewTopic(name=name, num_partitions=2, replication_factor=1)],
            validate_only=False,
        )
        print(f"Topic '{name}' created successfully.")
    except TopicAlreadyExistsError:
        print(f"Topic '{name}' already exists.")

time.sleep(1)  # даємо брокеру оновити метадані
print("\nMy topics:")
[print(topic) for topic in sorted(admin_client.list_topics()) if topic in (EVENTS_TOPIC, OUTPUT_TOPIC)]

admin_client.close()
