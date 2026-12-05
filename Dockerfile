# Stage 1: an official Java image. We only borrow its Java folder.
FROM eclipse-temurin:21-jre AS java

# Stage 2: our Airflow image
FROM apache/airflow:3.4.0-python3.12

# Spark runs on Java. Copy Java (with its built-in certificate list) from stage 1.
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Add the one package our tasks need
RUN pip install --no-cache-dir pyspark==4.3.0 scikit-learn==1.9.1

# dbt in its own virtualenv, so its packages can't clash with Airflow's
RUN python -m venv /opt/airflow/dbt-venv \
    && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-postgres==1.11.0