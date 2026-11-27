"""Читає вихідний Kafka-топік з агрегатами й виводить повідомлення на екран (для скриншоту).

Друкує перші N повідомлень, а потім підсумок по всьому топіку і кілька повідомлень
для груп без медалі (medal = null), щоб було видно, що «відсутність медалі» теж окрема група.
"""
import json
import sys

from kafka import KafkaConsumer

from configs import OUTPUT_TOPIC, kafka_config

limit = int(sys.argv[1]) if len(sys.argv) > 1 else 20
NO_MEDAL_EXAMPLES = 5

consumer = KafkaConsumer(
    OUTPUT_TOPIC,
    **kafka_config,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    consumer_timeout_ms=10_000,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
)

print(f"Reading '{OUTPUT_TOPIC}' (first {limit} messages):\n")
total = no_medal = 0
examples = []
for msg in consumer:
    total += 1
    if total <= limit:
        print(f"[p{msg.partition} offset {msg.offset}] {msg.value}")
    if msg.value.get("medal") is None:
        no_medal += 1
        if len(examples) < NO_MEDAL_EXAMPLES:
            examples.append(msg)
consumer.close()

print(f"\nTotal messages: {total}, groups without a medal (medal = null): {no_medal}")
print(f"Examples without a medal:")
for msg in examples:
    print(f"[p{msg.partition} offset {msg.offset}] key={msg.key} {msg.value}")
