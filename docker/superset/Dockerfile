# Superset 4.1 + PyHive pour interroger le Spark Thrift Server (hive://spark-thrift:10000/gold).
FROM apache/superset:4.1.2

USER root
RUN pip install --no-cache-dir "pyhive[hive_pure_sasl]>=0.7,<0.8" "psycopg2-binary>=2.9,<3"
COPY superset/superset_config.py /app/pythonpath/superset_config.py
COPY --chmod=755 superset/start.sh /app/start.sh
USER superset

CMD ["/app/start.sh"]
