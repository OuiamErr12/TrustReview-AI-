# TrustReview AI

Plateforme Big Data locale de détection d'avis clients suspects. Architecture Lambda, Delta Lake en médaillon (Bronze, Silver, Gold), Spark MLlib, en batch et en temps réel (PostgreSQL → Debezium → Kafka → Spark Structured Streaming). Les avis signalés sont transmis à des modérateurs humains : **une prédiction n'est jamais une preuve de fraude**.

- Cahier des charges : [docs/cahier_des_charges.md](docs/cahier_des_charges.md)
- Résultats ML : [docs/resultats_ml.md](docs/resultats_ml.md)

## Architecture

```
            COUCHE BATCH (make / Airflow)                         COUCHE VITESSE (spark-streaming, permanent)
 data/landing, data/sample                               PostgreSQL shop (avis, produits, décisions)
   JSONL Amazon, CSV Fake Reviews                              │ Debezium (CDC, publication logique)
        │ bronze_files.py                                      ▼
        ▼                                                Kafka : shop.public.reviews | products | moderation_decisions
 ┌───────────── BRONZE (Delta, ajout seul, _raw d'origine) ─────────────┐   (rétention 7 jours)
 │ bronze.amazon_reviews_raw, amazon_meta_raw, fake_reviews_raw          │◄──── stream_reviews.py : 3 requêtes Kafka → Bronze
 │ bronze.cdc_reviews, cdc_products, cdc_moderation                      │
 └──────────────────────────────────┬────────────────────────────────────┘
        silver_batch.py (MERGE)     │      3 requêtes aval (foreachBatch, mêmes fonctions src/common)
 ┌───────────── SILVER (pseudonymisé HMAC-SHA256, contrôlé par Great Expectations) ─────────────┐
 │ silver.reviews, products, labelled_reviews, moderation_decisions ; silver.quarantine (rejets)  │
 └──────────────────────────────────┬────────────────────────────────────────────────────────────┘
        gold_build.py, batch_score.py │      scoring en flux par le même modèle champion
 ┌───────────── GOLD (étoile + features + prédictions + agrégats) ─────────────┐
 │ fact_review, dim_date/product/category/rating/status, features_reviews,      │──► Spark Thrift ──► Superset
 │ review_predictions, agg_daily_category, agg_monthly, agg_product_risk, cube  │
 └──────────────────────────────────────────────────────────────────────────────┘
 MLflow (expériences, Model Registry trustreview-classifier@champion) ; Hive Metastore (catalogue des tables) ;
 PostgreSQL ops (fichiers chargés, filigranes, demandes d'effacement) ; Prometheus/Grafana (supervision).
```

Réconciliation Lambda : le streaming et le batch écrivent dans les mêmes tables par `MERGE` sur `review_id` (pas de doublon). Les agrégats et le cube ne sont recalculés que par le batch.

## Prérequis

- **Docker Desktop** avec Compose v2 et **12 Go de RAM** pour WSL2 : `%USERPROFILE%\.wslconfig` → `[wsl2]` puis `memory=12GB`, ensuite `wsl --shutdown` et redémarrage de Docker Desktop.
- **Fichier d'échange Windows** (Paramètres système avancés → Performances → Mémoire virtuelle) : taille fixe, **16 Go minimum / 24 Go maximum** sur ce poste (RAM 15,8 Go). Avec 12 Go, la VM WSL a planté deux fois au démarrage d'un job Spark (limite de mémoire promise atteinte) ; en gestion automatique, `pagefile.sys` a grossi jusqu'à 26,7 Go et rempli le disque.
- **Disque** : avec les données complètes (environ 1 million d'avis), le disque virtuel de Docker (`docker_data.vhdx`) a atteint 41,8 Go sur ce poste, dont environ 30 Go d'images. Il ne rétrécit pas tout seul (`docker builder prune` libère de l'espace **dans** le disque virtuel, pas sur C:). Garder au moins quelques Go libres sur C: pendant les jobs Spark. L'empreinte avec le seul échantillon n'a pas été mesurée.
- Fermer les logiciels gourmands en mémoire pendant les jobs Spark (sur ce poste : Oracle 19 et la distribution Ubuntu WSL).
- **GNU make** (`winget install ezwinports.make`, puis redémarrer VS Code ou le terminal). Les commandes fonctionnent depuis Git Bash ou PowerShell.
- Ports libres sur 127.0.0.1. Trois ports se règlent dans `.env` en cas de conflit :

| Variable de `.env` | Par défaut | Sur ce poste | Service |
| --- | --- | --- | --- |
| `PG_HOST_PORT` | 5432 | 5433 | PostgreSQL |
| `GRAFANA_HOST_PORT` | 3000 | 3001 | Grafana |
| `THRIFT_HOST_PORT` | 10000 | 10001 | Spark Thrift Server |

Autres ports : 9092, 8083, 9083, 7077, 8080, 8081, 4040, 5000 (profil core), puis 4041, 8088, 8082, 9090, 9308, 9115.

## Démarrage rapide (échantillon `data/sample`)

```bash
cp .env.example .env      # première fois : remplacer chaque "change-me" par un secret (dont PSEUDONYMISATION_HMAC_KEY)
make up-core              # construit les images et attend que les 8 services soient sains
make test                 # tests unitaires + test de fumée Delta / Hive Metastore
make shop-init            # base shop, topics Kafka, connecteur Debezium
make catalog              # catalogue produits de la boutique
make seed                 # échantillon versionné -> Bronze (BRONZE_DB=<base> pour un essai)
make silver && make gx    # Bronze -> Silver, contrôles Great Expectations
make gold                 # étoile, features, règles, agrégats, cube
make train && make score  # 3 modèles MLlib, champion dans MLflow, scoring batch
make generate             # flux d'avis rejoués : PostgreSQL -> Kafka -> Bronze -> Silver -> Gold
```

Données complètes : `scripts/download_data.sh` (ou `.ps1`) puis `make load-full` à la place de `make seed`.

Cet enchaînement a été exécuté étape par étape sur les données complètes. `make e2e` a aussi validé le trajet d'un nouvel avis CDC jusqu'à Gold sur un Lakehouse déjà initialisé. Cela ne valide pas encore l'installation complète ni l'exécution de tous les jobs sur une machine vierge.

Autres commandes : `make ps` (état), `make stats` (mémoire), `make down` (arrêt, données conservées), `make demo-reset` (vide Kafka, le Lakehouse et le catalogue), `make erase USER=<user_id>` (droit à l'effacement).

| Profil | Services | Commande |
| --- | --- | --- |
| core | postgres, kafka, kafka-connect, hive-metastore, spark-master, spark-worker, spark-streaming, mlflow | `make up-core` |
| bi | spark-thrift, superset | `docker compose --profile core --profile bi up -d` |
| orchestration | airflow | `docker compose --profile core --profile orchestration up -d` |
| monitoring | prometheus, kafka-exporter, blackbox-exporter, grafana | `docker compose --profile core --profile monitoring up -d` |
| tools | generator (à la demande) | `docker compose --profile core --profile tools run --rm generator` |

Pendant l'entraînement (`make train`), arrêter `spark-streaming` et les profils `bi` et `monitoring`.

## Interfaces

| Service | URL | Identifiants |
| --- | --- | --- |
| Spark Master | http://localhost:8080 | — |
| Spark Streaming (UI du job) | http://localhost:4040 | — |
| MLflow | http://localhost:5000 (ou `MLFLOW_HOST_PORT`) | — |
| Kafka Connect (API) | http://localhost:8083 | — |
| Airflow | http://localhost:8082 | `AIRFLOW_ADMIN_*` dans `.env` |
| Superset | http://localhost:8088 | `SUPERSET_ADMIN_*` dans `.env` |
| Grafana | http://localhost:3001 (ou `GRAFANA_HOST_PORT`) | `GRAFANA_ADMIN_*` dans `.env` |
| PostgreSQL | `localhost:5433` (ou `PG_HOST_PORT`) | `postgres` / `POSTGRES_PASSWORD` dans `.env` |
| Spark Thrift (JDBC) | `localhost:10001` (ou `THRIFT_HOST_PORT`) | — |

## Avancement

État au 2026-12-20, d'après le dépôt et les services en cours.

| Phase | Contenu | État |
| --- | --- | --- |
| 1 | Squelette, Docker Compose (16 services, 5 profils), images, test de fumée | Validée |
| 2 | Données (Amazon Reviews 2023 échantillonné, Fake Reviews Dataset) et Bronze | Validée |
| 3 | Flux CDC PostgreSQL → Debezium → Kafka → Bronze, générateur | Validée |
| 4 | Silver (MERGE, quarantaine, pseudonymisation) et Great Expectations | Validée |
| 5 | Gold : étoile, features, règles comportementales, cube Spark SQL | Validée |
| 6 | MLlib (3 modèles), MLflow Model Registry, scoring batch et streaming | Validée |
| 7 | RGPD : droit à l'effacement (`make erase`), liste de blocage | Validée |
| 8 | DAG Airflow (`trustreview_pipeline`, `trustreview_erasure`) | Validée |
| 9 | Grafana, listener de métriques et alertes | Validée |
| 10 | Superset (8 graphiques), rôles PostgreSQL et catalogue Hive | Validée |
| 11 | Test de bout en bout (`make e2e`) | Validée |
| 12 | Résultats ML, rapport, présentation, démonstration, fiches | Validée |

Limites encore ouvertes :
- Phase 8 : `trustreview_pipeline` a enchaîné Bronze → Silver → GX → Gold → score → Gold (`airflow dags test` et exécution planifiée, état success). `trustreview_erasure` s'importe. Pendant le batch, `spark-streaming` et `spark-thrift` doivent être arrêtés, sinon le worker n'a plus assez de ressources. Le DAG watchdog du § 7.1 n'est pas dans le dépôt.
- Phase 9 : le dashboard et 9 panneaux sont provisionnés. Les métriques `reviews` s'arrêtent au 2026-12-20 00:21 UTC : Last 1 hour est vide, Last 24 hours contient encore des points. Deux alertes sont en place.
- Phase 10 : dashboard Superset publié avec 8 graphiques ; rôles `debezium`, `moderator` et `grafana_ro` présents. `make metadata` régénère le catalogue ; `governance/catalogue.md` n'est pas versionné.
- Phase 11 : `make e2e` a validé un nouvel avis CDC jusqu'à Gold sur un Lakehouse déjà initialisé. L'installation complète sur une machine vierge n'est pas validée.
- Phase 12 : `docs/resultats_ml.md`, rapport de 16 pages, présentation de 15 diapositives, vidéo de démo et fiches sont dans le dépôt. Les fiches ne sont pas signées.

Chiffres clés : environ 940 000 avis en Silver et Gold ; champion v1 (régression logistique) F1 0,9233 sur le jeu de test ; Bronze visible 5,5 à 9,9 s après l'insertion dans PostgreSQL. Détail ML dans [docs/resultats_ml.md](docs/resultats_ml.md).

## Répartition du travail

| Membre | Périmètre |
| --- | --- |
| **Membre 1 – Ouiam** | Infrastructure Docker, ingestion et CDC, Bronze/Silver/Gold, Great Expectations, streaming, cube, ML et MLflow, droit à l'effacement |
| **Membre 2 – Wiam** | Superset, Grafana (et listener de métriques), DAG Airflow, rôles et accès, catalogue, test de bout en bout, `docs/resultats_ml.md` |

## Démonstration (1 min)

1. Superset : nombre d'avis et part d'avis au style suspect.
2. Insertion d'un avis, suivi jusqu'à Gold.
3. Grafana : débit et latence, plage Last 24 hours.
4. Conclusion : un score ouvre un examen humain.

## Arborescence

`src/common` (fonctions partagées batch et streaming), `src/jobs` (jobs Spark), `src/ml` (entraînement, évaluation, scoring), `sql/ddl` et `sql/cube` (DDL et requêtes analytiques), `quality/gx` (Great Expectations), `generator/` (simulateur de boutique), `connect/` (connecteur Debezium), `docker/` (Dockerfiles), `tests/unit`, `tests/smoke`, `tests/checks` (contrôles de cohérence), `dags/`, `superset/`, `monitoring/`, `governance/` (à compléter). Voir le § 11.5 du cahier des charges.

## Licences des données

Amazon Reviews 2023 (McAuley Lab, UCSD) et Fake Reviews Dataset (OSF) sont diffusés à des fins de recherche (§ 2 du cahier des charges). Ils ne sont pas recopiés dans le dépôt : seuls le script de téléchargement et l'échantillon `data/sample` sont versionnés.
