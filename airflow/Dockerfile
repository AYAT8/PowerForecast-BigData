# E4 - Airflow + Spark (client spark-submit) avec le même Spark, le même Java et les mêmes JAR que le cluster

# Mêmes instructions que spark/Dockerfile : l'étape est reprise du cache si l'image Spark est déjà construite
FROM apache/spark:3.5.3-java17-python3 AS spark
USER root
COPY spark/download_jars.sh /tmp/download_jars.sh
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && bash /tmp/download_jars.sh /opt/spark/jars \
    && pip3 install --no-cache-dir numpy

# Python 3.10, comme les workers Spark ; numpy est déjà présent dans cette image
FROM apache/airflow:2.9.3-python3.10
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH="/opt/spark/bin:${PATH}" \
    PYTHONPATH="/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip"
