# Hive Metastore 3.1.3 autonome, avec le pilote JDBC PostgreSQL.
FROM apache/hive:3.1.3

USER root
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/hive/lib/postgresql-42.7.4.jar
COPY --chmod=755 hive/metastore-entrypoint.sh /usr/local/bin/metastore-entrypoint.sh
COPY hive/hive-site.xml /opt/hive/conf/hive-site.xml

# Même identifiant que Spark (50000) pour créer les dossiers des bases dans /lakehouse.
RUN useradd -u 50000 -g 0 -m -d /home/trust trust \
 && mkdir -p /lakehouse && chown 50000:0 /lakehouse

USER 50000
ENTRYPOINT ["/usr/local/bin/metastore-entrypoint.sh"]
