# TrustReview AI - commandes courantes. Fonctionne depuis Git Bash ou PowerShell (GNU make).
# Les recettes n'utilisent que des commandes docker, pour rester portables entre Windows, Linux et macOS.

# Empêche Git Bash de transformer les chemins Linux (/opt/...) en chemins Windows.
export MSYS_NO_PATHCONV=1

COMPOSE       = docker compose
ALL_PROFILES  = --profile core --profile bi --profile orchestration --profile monitoring --profile tools
SPARK_SUBMIT  = spark-submit --conf spark.cores.max=1

.PHONY: help build up-core up-all down demo-reset seed load-full silver gx gold train score shop-init topics connect catalog generate erase test smoke e2e ps stats roles metadata superset-init check-roles

help:
	@echo "make up-core     demarre le coeur (PostgreSQL, Kafka, Debezium, Metastore, Spark, MLflow)"
	@echo "make up-all      coeur + bi + orchestration + monitoring (attention : ~12 Go estimes)"
	@echo "make down        arrete tous les services (les volumes sont conserves)"
	@echo "make demo-reset  vide Kafka, le Lakehouse, les checkpoints et le Metastore"
	@echo "make seed        charge l'echantillon de donnees (phase 2)"
	@echo "make test        tests unitaires + test de fumee Delta / Metastore"
	@echo "make e2e         scenario de bout en bout (phase 11)"
	@echo "make ps | stats  etat et memoire des conteneurs"

build:
	$(COMPOSE) $(ALL_PROFILES) build

up-core:
	$(COMPOSE) --profile core up -d --build --wait

up-all:
	$(COMPOSE) --profile core --profile bi --profile orchestration --profile monitoring up -d --build --wait

down:
	$(COMPOSE) $(ALL_PROFILES) down

# Supprime les donnees de demonstration : journaux Kafka, tables Delta, checkpoints, catalogue.
# PostgreSQL (shop, MLflow, Airflow, Superset) est conserve.
demo-reset:
	$(COMPOSE) $(ALL_PROFILES) down
	docker volume rm -f trustreview_kafka_data trustreview_lakehouse
	$(COMPOSE) --profile core up -d --wait postgres
	$(COMPOSE) exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 -c "DROP DATABASE IF EXISTS metastore WITH (FORCE)" -c "CREATE DATABASE metastore OWNER hive" -c "REVOKE CONNECT ON DATABASE metastore FROM PUBLIC"
	$(COMPOSE) exec -T postgres psql -U postgres -d metastore -v ON_ERROR_STOP=1 -c "ALTER SCHEMA public OWNER TO hive"
	@echo "Reinitialisation terminee. Relancer : make up-core"

# Charge l'echantillon versionne data/sample en Bronze (rejouable : les fichiers deja charges sont ignores).
# BRONZE_DB=<base> pour un essai dans une base de test (ex. make seed BRONZE_DB=bronze_seedtest).
BRONZE_DB ?= bronze
seed:
	$(COMPOSE) exec -T spark-master spark-submit /opt/trustreview/jobs/bronze_files.py --root /data/sample --database $(BRONZE_DB)

# Charge les donnees completes de data/landing (apres scripts/download_data.sh).
load-full:
	$(COMPOSE) exec -T spark-master spark-submit /opt/trustreview/jobs/bronze_files.py --root /data/landing

# Couche batch : Bronze -> Silver (MERGE), controles Great Expectations, Gold, ML.
silver:
	$(COMPOSE) exec -T spark-master spark-submit /opt/trustreview/jobs/silver_batch.py

gx:
	$(COMPOSE) exec -T spark-master spark-submit /opt/trustreview/jobs/gx_validate.py

gold:
	$(COMPOSE) exec -T spark-master spark-submit /opt/trustreview/jobs/gold_build.py

train:
	$(COMPOSE) exec -T spark-master spark-submit --driver-memory 2g /opt/trustreview/ml/train.py

score:
	$(COMPOSE) exec -T spark-master spark-submit /opt/trustreview/jobs/batch_score.py

# Schema de la base shop, publication logique et droits (rejouable), puis connecteur Debezium.
shop-init:
	$(COMPOSE) exec -T postgres psql -v ON_ERROR_STOP=1 -U shop_app -d shop -f /dev/stdin < sql/ddl/20_shop.sql
	$(MAKE) topics
	$(MAKE) connect

# Topics CDC crees a l'avance (le streaming s'arrete si un topic abonne n'existe pas) : 3 partitions pour reviews, retention 7 j.
KAFKA_TOPICS = $(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092
topics:
	$(KAFKA_TOPICS) --create --if-not-exists --topic shop.public.reviews --partitions 3 --replication-factor 1 --config retention.ms=604800000
	$(KAFKA_TOPICS) --create --if-not-exists --topic shop.public.products --partitions 1 --replication-factor 1 --config retention.ms=604800000
	$(KAFKA_TOPICS) --create --if-not-exists --topic shop.public.moderation_decisions --partitions 1 --replication-factor 1 --config retention.ms=604800000

connect:
	curl -s -X PUT -H "Content-Type: application/json" --data @connect/debezium-shop.json http://localhost:8083/connectors/debezium-shop/config
	@echo ""
	curl -s http://localhost:8083/connectors/debezium-shop/status

# Catalogue produits depuis les metadonnees Amazon, puis flux d'avis (20 avis/s pendant 120 s).
catalog:
	$(COMPOSE) --profile core --profile tools run --rm generator --mode catalog

generate:
	$(COMPOSE) --profile core --profile tools run --rm generator --mode replay --rate 20 --duration 120 --cg-ratio 0.1

# Droit à l'effacement (RGPD) : make erase USER=<user_id brut> ou make erase SHOP_USER=<user_ref>.
# USER doit venir de la ligne de commande (sinon ce serait le nom de session du shell). L'identifiant n'est pas
# affiché (@). spark-streaming est arrêté pendant l'opération (VACUUM RETAIN 0 HOURS), puis relancé.
ERASE_ARG = $(if $(SHOP_USER),--shop-user "$(SHOP_USER)",$(if $(filter command line,$(origin USER)),--user "$(USER)",))
erase:
	@test -n '$(ERASE_ARG)' || (echo "Usage : make erase USER=<user_id brut> ou make erase SHOP_USER=<user_ref>" && exit 1)
	$(COMPOSE) stop spark-streaming
	@$(COMPOSE) exec -T spark-master spark-submit /opt/trustreview/jobs/erase_user.py $(ERASE_ARG); status=$$?; \
	  $(COMPOSE) start spark-streaming; exit $$status

test:
	$(COMPOSE) exec -T spark-master python3 -m pytest -q -p no:cacheprovider /opt/tests/unit
	$(MAKE) smoke

# Ecrit une table Delta via le Metastore depuis spark-master, puis la relit depuis spark-worker.
smoke:
	$(COMPOSE) exec -T spark-master $(SPARK_SUBMIT) /opt/tests/smoke/smoke_delta_hms.py write
	$(COMPOSE) exec -T spark-worker $(SPARK_SUBMIT) /opt/tests/smoke/smoke_delta_hms.py read

roles:
	bash scripts/apply_roles.sh

metadata:
	$(COMPOSE) exec -T spark-master python3 /opt/governance/catalog.py

superset-init:
	python3 scripts/bootstrap_superset.py

check-roles:
	$(COMPOSE) exec -T spark-master python3 /opt/tests/checks/roles_check.py

e2e:
	@echo "make e2e : disponible en phase 11 (scenario de bout en bout)." && exit 1

ps:
	$(COMPOSE) $(ALL_PROFILES) ps

stats:
	docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.CPUPerc}}"
