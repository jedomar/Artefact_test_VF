FROM apache/airflow:2.9.3-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s /usr/lib/jvm/java-17-openjdk-* /usr/lib/jvm/java
ENV JAVA_HOME=/usr/lib/jvm/java

USER airflow
RUN pip install --no-cache-dir pyspark==3.5.1
