# Airflow 2.5.0 + Java + PySpark + Spark provider, щоб SparkSubmitOperator міг запускати jobs локально.
# Debian bullseye (база образу 2.5.0) вже не підтримується і apt-пакети недоступні,
# тому Java 17 копіюємо з офіційного образу Eclipse Temurin.
FROM eclipse-temurin:17-jre AS jre

FROM apache/airflow:2.5.0-python3.10
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

RUN pip install --no-cache-dir \
    "apache-airflow==2.5.0" \
    "apache-airflow-providers-apache-spark==4.1.5" \
    "pyspark==3.5.3"
