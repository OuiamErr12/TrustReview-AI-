# Airflow 2.10.5 + Java 17 + client Spark 3.5.3 avec les mêmes JAR et bibliothèques que l'image Spark.
# Python 3.10, comme l'image Spark : PySpark exige la même version de Python côté driver et côté exécuteurs.
# Contexte de construction : ./docker
FROM apache/airflow:2.10.5-python3.10

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && ln -sfn "/usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture)" /usr/lib/jvm/java-17-openjdk
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk

USER airflow
COPY common/requirements-spark.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir \
      "apache-airflow==2.10.5" \
      "apache-airflow-providers-apache-spark==5.3.4" \
      "pyspark==3.5.3" \
      -r /tmp/requirements-spark.txt \
 && pip install --no-cache-dir --no-deps delta-spark==3.2.1

# Le client Spark est celui du paquet pyspark : on y ajoute les JAR et la configuration communs.
ENV SPARK_HOME=/home/airflow/.local/lib/python3.10/site-packages/pyspark
COPY --chown=airflow:root common/install-spark-jars.sh /tmp/install-spark-jars.sh
COPY --chown=airflow:root common/spark-defaults.conf /tmp/spark-defaults.conf
RUN bash /tmp/install-spark-jars.sh "$SPARK_HOME/jars" \
 && mkdir -p "$SPARK_HOME/conf" && cp /tmp/spark-defaults.conf "$SPARK_HOME/conf/" \
 && test -x "$SPARK_HOME/bin/spark-submit"
