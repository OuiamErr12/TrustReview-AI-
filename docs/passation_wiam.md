# Passation – suite du projet TrustReview AI

Document de reprise pour la partie orchestration, visualisation et gouvernance. État au 2026-12-14. Les chiffres cités sont détaillés, avec leur commande, dans [mesures.md](mesures.md) ; le déroulé des phases est dans [avancement.md](avancement.md).

## 1. Ce qui est fait (phases 1 à 7)

| Bloc | Ce qui tourne | Points d'entrée |
| --- | --- | --- |
| Infrastructure | 16 services Docker Compose en 5 profils ; profil core vérifié (8 services sains) | `docker-compose.yml`, `Makefile`, `docker/` |
| Ingestion fichiers | Amazon Reviews 2023 échantillonné (≈ 1 million d'avis) et Fake Reviews Dataset → Bronze, registre `ops.ingested_files` | `make seed`, `make load-full`, `src/jobs/bronze_files.py` |
| CDC | PostgreSQL `shop` → Debezium → Kafka (3 topics, rétention 7 jours) → Bronze, idempotent | `make shop-init`, `make generate`, `src/jobs/stream_reviews.py` |
| Silver | MERGE incrémental, quarantaine avec motif, pseudonymisation HMAC-SHA256 | `make silver`, `src/common/reviews.py`, `src/common/pii.py` |
| Qualité | Great Expectations (suites critiques bloquantes + avertissements), Data Docs HTML | `make gx`, `quality/gx/` |
| Gold | Étoile (`fact_review` + 5 dimensions), features, règles R1–R3, agrégats, cube, 7 requêtes analytiques | `make gold`, `src/jobs/gold_build.py`, `sql/cube/` |
| ML | 3 familles MLlib, MLflow, Model Registry `trustreview-classifier` (alias `champion` = v1), scoring batch et streaming | `make train`, `make score`, `src/ml/` |
| Streaming | 6 requêtes (3 Kafka → Bronze, 3 aval → Silver → scoring → Gold), métriques par micro-lot dans `ops.stream_metrics` et `ops.stream_heartbeat` | conteneur `spark-streaming` |
| RGPD | Droit à l'effacement de bout en bout et liste de blocage `ops.erased_users` | `make erase`, `src/jobs/erase_user.py` |
| Contrôles | Tests unitaires, test de fumée, contrôles de cohérence Gold, preuve d'effacement | `make test`, `tests/checks/` |

## 2. Ce qui reste à faire

| Tâche | Ce qui existe déjà | Ce qui manque | Référence du cahier |
| --- | --- | --- | --- |
| **Superset** | Services `spark-thrift` et `superset` (profil bi), image avec PyHive ; dossier `superset/` vide | Connexion `hive://spark-thrift:10000/gold`, 8 graphiques, filtres, mention « signalé par le modèle, non confirmé », export dans `superset/` | § 8.1 |
| **Grafana** | Services Prometheus, kafka-exporter, blackbox-exporter, Grafana (profil monitoring) ; `monitoring/prometheus.yml`, `monitoring/blackbox.yml` ; tables `ops.stream_metrics` et `ops.stream_heartbeat` alimentées | Source PostgreSQL `ops`, 8 panneaux, 4 alertes, export JSON dans `monitoring/`. Colonnes encore vides dans `ops.stream_metrics` : `input_rows_per_second`, `processed_rows_per_second`, `max_offsets_behind_latest` (il faut un `StreamingQueryListener`, § 8.2) | § 8.2 |
| **DAG Airflow** | Service `airflow` (profil orchestration), image avec client Spark ; dossier `dags/` vide ; toutes les étapes existent comme cibles `make` / scripts `spark-submit` | `trustreview_batch` (§ 7.2), `trustreview_stream_watchdog` (sur `ops.stream_heartbeat`), éventuellement `trustreview_erasure` et `trustreview_retention` (§ 9.5) | § 7 |
| **Rôles et accès** | Rôles PostgreSQL `debezium` et `moderator` créés en phase 1 | Rôles Superset, RBAC Airflow, rôles Grafana, vérification que Thrift n'expose que `gold` | § 9.3 |
| **Catalogue** | Tables dans le Hive Metastore avec `COMMENT` ; dossiers `governance/` et `contracts/` vides | `TBLPROPERTIES` (couche, propriétaire, PII, rétention), `docs/data_dictionary.md` généré, contrats de schéma | § 9.1 |
| **Test de bout en bout** | Cible `make e2e` (provisoire : affiche un message) ; contrôles réutilisables dans `tests/checks/` | Scénario complet sur l'échantillon, sur une machine vierge en suivant le README | § 14.2, § 14.4 |
| **`docs/resultats_ml.md`** | Résultats réels dans MLflow et dans `mesures.md` (section phase 6) | Rédaction : comparaison des 3 modèles, choix du champion, limites | § 5, § 13.2 |

Les tâches Airflow peuvent appeler les cibles existantes : `bronze_files.py`, `silver_batch.py`, `gx_validate.py`, `gold_build.py`, `train.py`, `batch_score.py`, `erase_user.py` (toutes sous `/opt/trustreview/` dans les conteneurs Spark). Code de retour non nul = échec (`gx_validate.py` échoue si une attente critique échoue).

## 3. Démarrer sur un PC vierge

```bash
# 0. Réglages Windows (une fois) : .wslconfig memory=12GB ; fichier d'échange fixe 16-24 Go ; GNU make ; redémarrage
git clone <dépôt> && cd trustreview-ai
cp .env.example .env            # remplacer chaque "change-me" (mots de passe, PSEUDONYMISATION_HMAC_KEY)
make up-core                    # 8 services sains
make test                       # tests unitaires + fumée
make shop-init                  # schéma shop, topics, connecteur Debezium
curl -s http://localhost:8083/connectors/debezium-shop/status   # connecteur et tâche RUNNING
make catalog && make seed       # catalogue boutique + échantillon -> Bronze
make silver && make gx && make gold
docker compose stop spark-streaming && make train && make score && docker compose start spark-streaming
make gold                       # agrégats et cube avec les prédictions du champion
make generate                   # flux d'avis en direct
docker compose --profile core --profile bi up -d          # Superset
docker compose --profile core --profile monitoring up -d  # Grafana
docker compose --profile core --profile orchestration up -d  # Airflow
```

Ces commandes ont été exécutées une par une pendant les phases 1 à 7 (sur les données complètes), mais pas encore d'un bloc sur une machine vierge : c'est précisément le test de bout en bout.

## 4. Pièges connus

- **Git Bash et les chemins** : `docker compose exec ... /opt/...` est transformé en chemin Windows. Le `Makefile` exporte `MSYS_NO_PATHCONV=1` ; dans un terminal, faire `export MSYS_NO_PATHCONV=1`.
- **Mémoire Windows** : la VM WSL plante (tous les conteneurs sortent avec le code 255) quand la limite de mémoire promise de Windows est atteinte. Fichier d'échange fixe 16–24 Go, Oracle et Ubuntu WSL fermés. Pas plus de 3 cœurs Spark par job.
- **Disque** : `docker_data.vhdx` ne rétrécit jamais seul. Surveiller l'espace libre sur C: pendant les gros jobs (un `MERGE` complet de Silver a fait grossir le disque virtuel de 1,2 Go). `VACUUM` libère de la place dans le volume, pas sur C:.
- **OutOfMemoryError Spark** : augmenter le nombre de partitions avant d'augmenter la mémoire (correctif de `gold_build.py` : 48 partitions de shuffle, `repartition(48)`).
- **Entraînement** : arrêter `spark-streaming` et les profils `bi` et `monitoring` pendant `make train` (≈ 35 min de calcul). Empêcher la mise en veille du PC.
- **Modèle MLflow** : il est téléchargé dans le volume partagé `/lakehouse/_mlflow_tmp/registry/v<N>`. Un `/tmp` local au driver est invisible des exécuteurs.
- **Agrégats et cube** : recalculés par le batch seulement (`make gold`, ou `rebuild_aggregates` dans `erase_user.py`). Entre deux passages, le total du cube est en retard sur le fait du nombre d'avis arrivés par le flux.
- **Suppressions et streaming** : les requêtes aval lisent Bronze avec `skipChangeCommits` ; sans cette option, un `DELETE` dans Bronze (effacement, rétention) arrête le streaming (`DELTA_SOURCE_TABLE_IGNORE_CHANGES`).
- **Historique Delta et données personnelles** : le prédicat d'un `DELETE` est écrit en clair dans `_delta_log` et dans `DESCRIBE HISTORY`, et `VACUUM` ne l'efface pas. Ne jamais mettre un identifiant brut dans une condition de `DELETE`/`UPDATE` : sélectionner les lignes par un filtre DataFrame, puis supprimer par `MERGE` sur une clé (`erase_user.delete_raw_rows`). Même règle pour un futur DAG de rétention.
- **`VACUUM RETAIN 0 HOURS`** : seulement avec `spark-streaming` arrêté (sinon il peut supprimer les fichiers d'une écriture en cours). `make erase` arrête et relance le streaming.
- **Après chaque effacement** : lancer aussi `docker compose exec -T spark-master python3 /opt/trustreview/jobs/purge_erased_files.py` (retire l'utilisateur des fichiers sources et met à jour le registre), et le prévoir dans le DAG `trustreview_erasure`. Contrôle global par pseudonyme : `spark-submit /opt/tests/checks/erased_scan.py`.
- **Tester `make seed`** sans doubler Bronze : `make seed BRONZE_DB=bronze_seedtest`.
- **`make erase USER=...`** : `USER` doit être passé sur la ligne de commande (sinon `make` prendrait le nom de session du shell) ; l'identifiant n'est jamais affiché.
- **Ports de l'hôte** décalés sur ce poste : PostgreSQL 5433, Grafana 3001, Thrift 10001.
- **Debezium** : la table `reviews` est en `REPLICA IDENTITY DEFAULT` ; un événement de suppression ne contient que l'`id`.

## 5. Limites à connaître

- Volume échantillonné (≈ 1 avis sur 50) : les seuils p99 des règles R1/R2 valent 1, et R2 domine les règles.
- Le modèle est entraîné sur des avis générés par ordinateur contre des avis originaux ; appliqué aux avis Amazon sans étiquette, il signale un **style suspect**, pas une fraude prouvée.
- Catalogue boutique limité à Pet_Supplies.
- Airflow 2.10.x est hors support.
- Effacement : les fichiers sources sont purgés et Kafka aussi, par `kafka-delete-records.sh` après contrôle `tests/checks/kafka_bronze_coverage.py` (le rejeu Kafka des partitions purgées est perdu ; les octets restent dans le segment actif jusqu'à sa bascule). Le heartbeat Debezium (`heartbeat.interval.ms`) ne fait pas avancer le slot sans changement capté : le slot retient encore un peu de WAL et une ligne morte de `pg_statistic` (contrôle physique : `tests/checks/erased_bytes_scan.py`) ; voir la phase 7 dans [avancement.md](avancement.md).
