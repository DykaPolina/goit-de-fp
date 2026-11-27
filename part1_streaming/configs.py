"""Спільні налаштування Частини 1: MySQL, Kafka, Spark.

MySQL і Kafka — локальні контейнери з docker-compose.yml.
Облікові дані беруться зі змінних оточення (файл ../.env, див. ../.env.example):
    MYSQL_HOST, MYSQL_PORT, MYSQL_DB, MYSQL_USER, MYSQL_PASSWORD
    KAFKA_BOOTSTRAP_SERVERS (за замовчуванням localhost:9092)
"""
import os

# ---------- MySQL ----------
MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = os.getenv("MYSQL_PORT", "3307")
MYSQL_DB = os.getenv("MYSQL_DB", "olympic_dataset")

jdbc_url = f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DB}"
jdbc_options = {
    "url": jdbc_url,
    "driver": "com.mysql.cj.jdbc.Driver",
    "user": os.getenv("MYSQL_USER", ""),
    "password": os.getenv("MYSQL_PASSWORD", ""),
}

BIO_TABLE = "athlete_bio"
EVENTS_TABLE = "athlete_event_results"
OUTPUT_TABLE = "athlete_enriched_avg"  # таблиця-результат етапу 6.b у olympic_dataset

# ---------- Kafka ----------
# Локальний брокер без автентифікації. Він лише мій, тому топіки названо як в умові, без префікса.
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
kafka_config = {"bootstrap_servers": BOOTSTRAP_SERVERS.split(",")}   # для kafka-python
spark_kafka_options = {"kafka.bootstrap.servers": BOOTSTRAP_SERVERS}  # для Spark Kafka source / sink

EVENTS_TOPIC = "athlete_event_results"
OUTPUT_TOPIC = "athlete_enriched_avg"

# ---------- Spark ----------
# Kafka-конектор і JDBC-драйвер MySQL (mysql-connector-j-8.0.32) Spark завантажує з Maven Central.
SPARK_PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1",
    "com.mysql:mysql-connector-j:8.0.32",
])


def get_spark(app_name):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
