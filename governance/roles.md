# Matrice des rôles et des accès

Mise en œuvre locale du § 9.3. Les mots de passe vivent dans `.env` (exclu de Git).

## Matrice rôle × ressource × droit

| Rôle | Ressource | Droit | Compte / mécanisme |
| --- | --- | --- | --- |
| Super-utilisateur PostgreSQL | Toutes les bases | Administration | `postgres` |
| Application boutique | `shop` | Lecture / écriture | `shop_app` |
| CDC Debezium | `shop.products`, `shop.reviews`, `shop.moderation_decisions` | `SELECT` + `REPLICATION` | `debezium` |
| Modérateur | `shop.moderation_queue` | `SELECT` | `moderator` |
| Modérateur | `shop.moderation_decisions` | `INSERT` | `moderator` |
| Grafana (supervision) | Base `ops` (`stream_metrics`, `stream_heartbeat`, `batch_runs`, …) | `SELECT` uniquement | `grafana_ro` |
| Grafana | Bases `shop`, `airflow`, `mlflow`, `superset`, `metastore` | Aucun `CONNECT` | `grafana_ro` |
| Superset (métadonnées) | Base `superset` | Propriétaire | `superset` |
| Superset (données métier) | Spark Thrift, base `gold` | Lecture des tables Gold | Connexion `hive://spark-thrift:10000/gold` |
| Analyste Superset | Dashboard TrustReview | Lecture, pas d'édition | Rôle Superset `Analyste` (copie de Gamma sans droits d'écriture) |
| Administrateur Superset | Superset | Édition | `SUPERSET_ADMIN_USER` |
| Airflow | DAGs, logs | Admin | `AIRFLOW_ADMIN_USER` |
| Jobs Spark | Bronze, Silver, Gold, MLflow | Lecture / écriture | Compte technique des conteneurs Spark (`50000`) |
| Ingénieur données | Bronze (contient `user_id` en clair) | Accès réservé aux jobs Spark | Pas de dataset Superset sur Bronze ni Silver |

## Pourquoi Thrift n'expose que Gold côté métier

Le Lakehouse local n'a pas de contrôle d'accès fin par table. La restriction demandée (« le compte Superset ne peut pas lire Bronze ni Silver ») est obtenue ainsi :

1. Superset n'a **aucune connexion** vers PostgreSQL `shop` ni vers les bases Hive `bronze` / `silver`.
2. Les datasets du dashboard pointent uniquement vers `gold.fact_review`, `gold.agg_daily_category`, `gold.agg_monthly`, `gold.agg_product_risk`, `gold.cube_reviews`.
3. Spark Thrift est le seul point JDBC ouvert (`127.0.0.1:10001`). Il reste un outil technique : un client `beeline` lancé à la main pourrait encore lister d'autres bases. En production, on ajouterait une autorisation Hive SQL standard ou un proxy.

Contrôle : `make check-roles` vérifie que `grafana_ro` lit `ops.stream_metrics` et ne peut pas se connecter à `shop`.

## Rôle Superset « Analyste »

Créé par `scripts/bootstrap_superset.py` :

- mêmes droits de lecture que Gamma (dashboard, graphique, dataset en lecture) ;
- pas de `can_write` sur Chart, Dashboard, Dataset ;
- pas d'accès SQL Lab en écriture.

Un compte de démonstration `analyste` / mot de passe dans `.env` (`SUPERSET_ANALYST_PASSWORD`) peut être créé par le même script.
