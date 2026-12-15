# Image Spark unique : master, worker, streaming et Thrift Server.
# Spark 3.5.3 + Delta Lake 3.2.1 + connecteur Kafka + pilote PostgreSQL + Great Expectations 1.x + MLflow 2.x.
# Contexte de construction : ./docker
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl python3-pip \
 && rm -rf /var/lib/apt/lists/*

COPY common/install-spark-jars.sh /tmp/install-spark-jars.sh
RUN bash /tmp/install-spark-jars.sh /opt/spark/jars && rm /tmp/install-spark-jars.sh

COPY common/requirements-spark.txt /tmp/requirements-spark.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements-spark.txt \
 && pip3 install --no-cache-dir --no-deps delta-spark==3.2.1 \
 && pip3 install --no-cache-dir "importlib_metadata>=1.0.0" \
 && rm /tmp/requirements-spark.txt

COPY common/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# Un seul identifiant (50000, groupe 0) pour Spark, Airflow, le Metastore et MLflow :
# ils écrivent tous dans le même volume /lakehouse sans conflit de droits.
RUN useradd -u 50000 -g 0 -m -d /home/trust -s /bin/bash trust \
 && mkdir -p /lakehouse /mlflow /opt/trustreview /opt/spark/work \
 && chown -R 50000:0 /lakehouse /mlflow /opt/trustreview /opt/spark/work

ENV SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH \
    PYSPARK_PYTHON=python3 \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/trustreview \
    SPARK_NO_DAEMONIZE=true

USER 50000
WORKDIR /opt/trustreview
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["bash"]
