# Avancement du projet TrustReview AI

Les chiffres cités ici sont détaillés, avec leur commande, dans [mesures.md](mesures.md).

## À reprendre dans le rapport

- **Chapitre 3 (Architecture)** : développer les limites de l'architecture Lambda, peu traitées dans le § 3.1 du cahier, comme l'exige l'énoncé (« justification de votre choix Lambda ou Kappa, avec ses limites »). Par exemple : deux chemins à exploiter, `MERGE` concurrents entre batch et streaming, latence du batch pour les agrégats, coût du rescoring complet.
- **Limites** : Airflow 2.10.x est une version hors support (voir mesures.md).
- **Organisation** : l'énoncé exige un trinôme. Le projet est pour l'instant réalisé par une seule personne ; la répartition des rôles et les fiches de contribution seront faites à la fin.

## Phase 1 – Squelette et infrastructure

**Fait**
- Arborescence du § 11.5, `Makefile` (up-core, up-all, down, demo-reset, seed, test, smoke, e2e), `.gitignore`, `.gitattributes`, `.env.example`, `.env` (secrets tirés au hasard, exclus de Git), `README.md`.
- `docker-compose.yml` : 16 services répartis en 5 profils (core, bi, orchestration, monitoring, tools), ports ouverts sur 127.0.0.1 seulement.
- Images construites : Spark 3.5.3 + Delta 3.2.1 + Kafka + PostgreSQL JDBC + Great Expectations 1.25.0 + MLflow 2.22.5 ; Airflow 2.10.5 + Java 17 + client Spark identique ; Superset 4.1.2 + PyHive ; Hive Metastore 3.1.3 ; MLflow ; générateur.
- Initialisation PostgreSQL : 6 bases (shop, airflow, mlflow, superset, metastore, ops), `wal_level=logical`, rôles `debezium` (REPLICATION) et `moderator`.

**Changements faits sur le poste**
- Docker ne disposait que de 7,6 Gio : `%USERPROFILE%\.wslconfig` fixé à `memory=12GB`, Docker voit 11,68 Gio.
- GNU make installé (`winget install ezwinports.make`).
- Ports de l'hôte déplacés à cause de logiciels locaux : PostgreSQL 5433, Grafana 3001, Thrift 10001 (réglables dans `.env`).

**Sorties clés**
- `make up-core` : 8 services `healthy` (3 min 39 s au premier lancement, construction comprise).
- Test de fumée : table Delta `bronze.smoke_test` écrite depuis `spark-master`, relue depuis `spark-worker` via le Metastore (`LECTURE OK : 5 lignes`, `format=delta`, `MANAGED_TABLE` de fournisseur `delta`) ; réussi deux fois de suite.
- Mémoire du profil core au repos : 3 213 Mio au total (plancher, sans données).

**Limites** : job de streaming provisoire ; profils bi, orchestration et monitoring construits mais non démarrés ni mesurés.

**Fichiers principaux** : `docker-compose.yml` (services et profils), `Makefile` (commandes), `docker/*/Dockerfile` (images), `docker/postgres/init/01-databases-and-roles.sh` (bases et rôles), `docker/common/` (versions et configuration Spark partagées), `tests/smoke/smoke_delta_hms.py` (test de fumée).

PHASE 1 VALIDÉE

## Phase 2 – Données et Bronze

**Fait**
- Sources vérifiées : les anciennes URL Amazon (`datarepo.eng.ucsd.edu`) répondent 404. Les nouvelles (`mcauleylab.ucsd.edu`) sont prises sur la page officielle. Le CSV « Fake Reviews » vient d'OSF ; son SHA-256 est vérifié.
- Volume limité à environ 1 million d'avis Amazon. Un échantillonnage déterministe par catégorie (crc32) est fait en flux, sans stocker les 9 Go compressés. Les avis à partir du 2023-01-01 sont réservés au générateur et exclus de l'historique.
- Chargement Bronze en ajout seul :
  - colonnes `_raw`, `_ingested_at`, `_source`, `_source_file`, `_run_id`, `_ingest_date`, `_parse_error` ;
  - les lignes illisibles sont gardées avec leur motif ;
  - le registre `ops.ingested_files` (chemin et SHA-256) empêche un double chargement.
- Échantillon `data/sample` construit : 3 × environ 2 000 avis, 300 avis de réserve par catégorie, 1/13 du CSV et une ligne JSON cassée exprès.

**Sorties clés**
- Échantillonnage Amazon :
  - 1 001 301 avis gardés, dont 949 585 en historique et 51 716 en réserve ;
  - 385 107 produits ;
  - 0 ligne illisible.
- `make load-full` : pour chacun des 7 fichiers, lignes du fichier = lignes en Bronze. Exemples : Sports 320 011 = 320 011 ; CSV 40 432 = 40 432.
- 2e `make load-full` : les fichiers déjà chargés sont tous « IGNORE (déjà chargé) ».
- Seed lancé deux fois dans une base de test :
  - 1er passage : 6 001 avis (dont 1 ligne illisible), 6 408 meta, 3 111 avis étiquetés ;
  - 2e passage : 0 ajout.
- `pytest` : 11 tests réussis.

**Limites** : le volume est échantillonné, et la catégorie est déduite du nom de fichier. Le téléchargement Sports a été coupé une fois par le serveur, puis relancé avec succès.

**Fichiers créés**
- `scripts/download_data.sh` et `scripts/download_data.ps1` : téléchargent le CSV étiqueté, vérifient son SHA-256, puis lancent l'échantillonnage Amazon.
- `scripts/sample_amazon.py` : lit les gros fichiers Amazon en flux, garde environ 1 avis sur 50 et sépare l'historique de la réserve du générateur. Il écrit un manifeste avec les comptes.
- `scripts/seed_sample.py` : fabrique le petit jeu `data/sample`, utilisé pour les démonstrations et les tests rapides.
- `src/jobs/bronze_files.py` : copie chaque fichier tel quel dans la table Bronze voulue et compare les lignes du fichier et de la table. Il saute les fichiers déjà chargés ; l'option `--database` permet un essai dans une autre base.
- `src/common/ops.py` : tables de suivi dans PostgreSQL (fichiers chargés, exécutions, métriques du flux).
- `sql/ddl/10_bronze.sql` : création des bases bronze, silver et gold et des tables Bronze.
- `tests/unit/test_bronze.py` : vérifie la lecture des lignes illisibles et les colonnes techniques.

PHASE 2 VALIDÉE

## Phase 3 – Flux CDC (PostgreSQL → Kafka → Bronze)

**Fait**
- Base `shop` (avis, produits, décisions de modération), publication logique et connecteur Debezium (`connect/debezium-shop.json`).
- `generator/generator.py` : modes catalog, replay (avis réels de la réserve + part d'avis CG), burst, single, malformed.
- `src/jobs/stream_reviews.py` : 3 requêtes Kafka → Bronze CDC, micro-lots de 5 s, écritures idempotentes (txnAppId/txnVersion), et 3 requêtes aval dans un pool FAIR séparé.

**Sorties clés** (détail dans mesures.md)
- Rejeu de contrôle de 60 s à 20 avis/s : 1 080 avis rejoués + 120 avis CG injectés.
- Redémarrage de `spark-streaming` en plein flux : 1 203 lignes Bronze = 1 203 offsets Kafka = 1 203 lignes PostgreSQL, 0 doublon.
- Latence PostgreSQL → Bronze visible : 5,5 à 9,9 s sur 3 mesures (objectif O3 < 30 s).

**Limites** : le catalogue boutique ne couvre que Pet_Supplies (11 814 produits), seule réserve disponible lors du chargement. La latence jusqu'en Gold n'est pas encore mesurée.

PHASE 3 VALIDÉE

## Phase 4 – Silver et Great Expectations

**Fait**
- `src/jobs/silver_batch.py` : Bronze → Silver par `MERGE` sur `review_id`, incrémental grâce à `ops.silver_watermarks` (`--full` pour tout retraiter). Il utilise les mêmes fonctions (`src/common/reviews.py`) que le streaming.
- Les lignes rejetées vont dans `silver.quarantine`, avec leur raison et un pointeur vers Bronze. L'identifiant utilisateur est pseudonymisé (HMAC-SHA256).
- `src/jobs/gx_validate.py` : deux suites par table (critique, bloquante ; avertissement), Data Docs HTML dans `quality/gx/uncommitted/data_docs/`.
- **Correctif** : `silver.quarantine` contenait 12 doublons (1 279 lignes pour 1 267 `quarantine_id`). Cause : une ligne brute répétée dans un fichier Amazon donne le même `_lineage`, donc le même `quarantine_id` dans un même lot, et le MERGE insère chaque copie. La source est désormais dédoublonnée sur `quarantine_id` avant le MERGE (`split_reviews` et `labelled_from_bronze`). L'existant a été nettoyé (en gardant la plus ancienne ligne par clé). Un test unitaire a été ajouté.

**Critères vérifiés (2026-12-13)**

| Critère | Résultat | Preuve |
| --- | --- | --- |
| Avis mal formé → quarantaine | OK | `generator --mode malformed` à 21:02:03 (avis 1205, note 9, texte vide) : en Bronze à 21:02:14, en `silver.quarantine` avec `empty_text`, lignée `shop.public.reviews#0#413` |
| 2e `make silver` sans changement | OK | Avant/après : reviews 939 920, quarantaine 1 279, produits 385 107, étiquetés 40 420, décisions 0 ; `review_id` distincts = lignes |
| Pas de `user_id` en clair hors Bronze | OK | Aucune colonne `user_id`/`user_ref`/`reviewer`/`email` dans silver.* et gold.* ; `user_pseudo_id` de 64 caractères ; 0 valeur commune avec les 878 693 `user_id` bruts ; 0 adresse e-mail dans les textes (`data/pii_check.log`) |
| Unicité de la quarantaine | OK après correctif | `count(*)` = `count(distinct quarantine_id)` = 1 267 |
| Great Expectations | OK | reviews 8/8 critiques + 4/4 avertissements ; labelled_reviews 4/4 + 3/3 |
| Tests unitaires | OK | 12 réussis |

**Sorties clés** : silver.reviews 939 920 avis ; quarantaine 1 267 ; produits 385 107 ; avis étiquetés 40 420.

**Limites**
- Un `OutOfMemoryError` sur une tâche GX, relancée automatiquement (exécuteur de 2 Gio).
- `silver.moderation_decisions` est vide tant qu'aucun modérateur n'a saisi de décision.
- Le passage `silver_batch.py --full` a été interrompu faute d'espace disque, et n'a pas été relancé (la double exécution incrémentale suffit pour le critère 2).
- Le disque C: est saturé : voir « Espace disque » dans mesures.md.

PHASE 4 VALIDÉE

## Phase 5 – Gold (étoile, features, règles, cube Spark SQL)

**Fait**
- `src/jobs/gold_build.py` (`make gold`) :
  - seuils R1/R2 au percentile 99 de l'historique (`gold.rule_thresholds`) ;
  - `gold.features_reviews` (variables de style et signaux comportementaux, jeux scoring et labelled) ;
  - dimensions date, produit, catégorie, note et statut ; `gold.fact_review` par MERGE sur `review_id` ;
  - agrégats `gold.agg_daily_category`, `gold.agg_monthly`, `gold.agg_product_risk` et cube `gold.cube_reviews`.
- Requêtes analytiques `sql/cube/01` à `07` : cube, ROLLUP, fenêtres (LAG, DENSE_RANK), comparaison de périodes.
- **Correctif mémoire** : le 1er passage a perdu 3 tâches (`OutOfMemoryError`, exécuteur de 1 Go tombé à l'étape 18, qui n'avait que 4 tâches). La mémoire n'a pas été augmentée ; à la place : 48 partitions de shuffle au lieu de 12, une taille cible de 16 Mo après regroupement AQE, et `repartition(48)` de Silver avant sa mise en cache. Le 2e passage n'a perdu aucune tâche (9 min 35 s).
- **Correctif SQL** : `06_rating_status_rollup.sql` échouait (`f.rating` non résolu dans `ORDER BY` après le ROLLUP) ; le tri est déplacé dans une requête externe, avec les mêmes colonnes en sortie.

**Sorties clés** (2026-12-13, `data/gold_run2.log`, `data/cube_check_phase5.log`)
- fact_review 939 923 = silver.reviews 939 923 ; 0 `review_id` en double ; 0 clé de dimension orpheline.
- features_reviews 980 343 (939 923 scoring + 40 420 étiquetés) ; dim_product 385 107 ; dim_date 10 483 jours ; cube 5 226 cellules, total du cube = total du fait.
- Seuils p99 sur 938 721 / 930 401 observations : `burst_10min` = 1, `user_per_day` = 1.
- Drapeaux : R1 368, R2 16 362, R3 33 ; 17 195 avis suspects (1,83 %) avant le vrai modèle.
- Les 7 requêtes du cube s'exécutent (1,6 à 73 s).

**Limites**
- Les seuils p99 valent 1 : l'échantillon garde environ 1 avis sur 50, donc deux avis du même produit en 10 min, ou du même utilisateur le même jour, sont rares. R2 domine les avis suspects.
- Les 1 202 avis du flux portent encore une prédiction du modèle factice v0 (`scored_by = stream`). Elle sera remplacée par le champion au scoring batch (phase 6), et Gold sera reconstruit.

PHASE 5 VALIDÉE

## Phase 6 – Apprentissage automatique (MLlib, MLflow) et scoring

**Fait**
- `src/ml/pipelines.py` : trois familles (régression logistique, forêt aléatoire, Naive Bayes). Tout le prétraitement est dans le Pipeline (TF-IDF, variables de style, catégorie), ajusté sur le seul jeu d'entraînement.
- `src/ml/evaluate.py` : seuil choisi sur la validation (F1 maximal), six métriques, matrice de confusion, courbes ROC et PR enregistrées dans MLflow.
- `src/ml/train.py` (`make train`) : découpage stratifié 70/15/15 sans empreinte commune, TrainValidationSplit, références naïves, ablation, leave-one-category-out, variante déséquilibrée, choix du modèle, évaluation unique sur le test, Model Registry (alias `challenger` puis `champion`).
- `src/ml/score.py` + `src/jobs/batch_score.py` (`make score`) : même fonction de scoring en batch et en streaming ; MERGE prioritaire (version supérieure, ou batch à version égale).
- **Correctif** `load_champion()` : le modèle est téléchargé dans le volume partagé `/lakehouse/_mlflow_tmp/registry/v<N>` (avant, il allait dans le `/tmp` local du driver, invisible des exécuteurs : `FileNotFoundException`).
- `src/ml/reload_check.py` : contrôle « mêmes résultats après rechargement depuis le registry », relançable seul.
- **Correctif** `gold_build.py` : `dim_date` est prolongée d'un an après la date du jour. Les avis arrivés par le flux trouvent leur `date_key` sans attendre le batch (3 faits orphelins constatés avant le correctif).
- `tests/checks/gold_checks.py` et `tests/checks/sql.py` : contrôles de cohérence Gold et exécution des 7 requêtes du cube.

**Sorties clés** (détail dans mesures.md)
- Validation : régression logistique F1 0,9227 / AUC-PR 0,9796 ; Naive Bayes 0,8859 / 0,9598 ; forêt aléatoire 0,8436 / 0,9324 ; référence « longueur » 0,6757.
- **Champion v1** (régression logistique, seuil 0,48), **test** : précision 0,9336, rappel 0,9132, F1 0,9233, AUC-ROC 0,9783, AUC-PR 0,9808.
- Rechargement depuis le registry : même matrice de confusion sur les 6 066 avis de test.
- Scoring batch : 939 923 avis scorés par la v1 (93 694 au-dessus du seuil) ; les 1 202 prédictions v0 ont toutes été remplacées.
- Streaming (2026-12-14) : log `Modèle de scoring chargé : version 1` ; 3 avis insérés (shop 1211 à 1213) → `model_version = 1` dans `gold.review_predictions` et `gold.fact_review` (1211 et 1213 scorés par le flux ; 1212, avis de la réserve déjà rejoué, garde son score batch v1, priorité batch à version égale).
- Contrôles Gold après `make gold` (`data/gold_checks_phase6.log`) : 0 doublon ; fact_review = silver.reviews = 939 925 ; 0 clé orpheline ; total du cube = total du fait = 939 925 ; 0 prédiction v0.
- Cube : 108 485 avis suspects (11,54 %), dont 93 694 par le modèle et 16 362 par R2 ; Toys_and_Games 36,49 % des suspects, Pet_Supplies 33,91 %, Sports_and_Outdoors 29,60 %. Les 7 requêtes s'exécutent en 1,1 à 9,6 s.

**Limites**
- **Seuils R1/R2 = 1** : l'échantillonnage garde environ 1 avis sur 50, donc deux avis du même produit en 10 minutes, ou du même utilisateur le même jour, deviennent rares, et le percentile 99 tombe à 1. Les règles signalent dès le 2e avis ; R2 en signale 16 362.
- **Ce que mesure le modèle** : il est entraîné sur le Fake Reviews Dataset (avis générés par ordinateur contre avis originaux), puis appliqué à de vrais avis Amazon **sans étiquette**. Les 93 694 avis signalés (10 %) sont des « avis au style suspect », proches du style des avis générés, et **pas des faux avis prouvés**. Leur proportion réelle de faux avis n'est pas mesurable sans étiquettes ; seule la décision d'un modérateur fait foi.
- **Variante déséquilibrée** (10 % de suspects) : la pondération des classes **n'améliore pas** le résultat (F1 0,725 avec pondération contre 0,758 sans ; AUC-PR 0,815 contre 0,840).
- Le leave-one-category-out montre une baisse hors du domaine d'entraînement (F1 de 0,836 pour Movies_and_TV à 0,926 pour Sports_and_Outdoors).
- Entraînement complet : environ 35 minutes de calcul. Le PC doit rester branché et ne pas se mettre en veille pendant ce temps.
- Les agrégats et le cube ne sont recalculés que par le batch (`make gold`) : entre deux constructions, le total du cube est en retard sur le fait du nombre d'avis arrivés par le flux.

PHASE 6 VALIDÉE

## Phase 7 – RGPD : droit à l'effacement

**Fait**
- `src/jobs/erase_user.py` + `make erase USER=<user_id>` (ou `SHOP_USER=<user_ref>`) :
  - demande enregistrée dans `ops.erasure_requests` (statut `pending`, horodatage) avec le seul pseudonyme HMAC : le `user_id` brut n'est écrit dans aucune table, aucun journal et aucune sortie ;
  - pseudonyme ajouté à `ops.erased_users` **avant** les suppressions ;
  - suppressions dans bronze.amazon_reviews_raw et bronze.cdc_reviews (via `_raw`), silver.reviews, silver.quarantine, gold.fact_review, puis par `review_id` dans gold.review_predictions, gold.features_reviews, silver.moderation_decisions ; PostgreSQL `shop.reviews` et les décisions et la file de modération de ses avis ;
  - agrégats Gold et cube recalculés (`rebuild_aggregates`, partagé avec `gold_build.py`) ;
  - `VACUUM RETAIN 0 HOURS` sur les tables touchées, `spark-streaming` arrêté puis relancé par la cible `make` ;
  - demande au statut `done` avec le nombre de lignes supprimées par table (ou `failed` avec l'erreur, identifiant masqué).
- **Liste de blocage** : `silver_batch.py` et le streaming appellent la même fonction (`annotate_reviews` de `src/common/reviews.py`) avec les pseudonymes de `ops.erased_users`, relus à chaque micro-lot. Un nouvel avis d'un utilisateur effacé part en quarantaine avec le motif `erased_user`, note et extrait de texte à NULL. Test unitaire : `tests/unit/test_erasure.py`.
- **Correctifs trouvés par la preuve** :
  - `skipChangeCommits` sur les sources Delta aval du streaming : sans lui, le `DELETE` dans Bronze arrêtait `reviews_aval` ;
  - suppression Bronze par `MERGE` sur `_raw` (`delete_raw_rows`) au lieu d'un `DELETE` dont le prédicat écrivait l'identifiant brut dans l'historique Delta ; les 2 commits déjà écrits ont été masqués.
- `tests/checks/erasure_proof.py` : comptages par table et voyage dans le temps.

**Critères vérifiés (2026-12-14, détail dans mesures.md)**

| Critère | Résultat |
| --- | --- |
| Utilisateur réel avec avis historiques et CDC | 27 avis Amazon + 2 avis du flux (29 en Silver et Gold) |
| Lignes après effacement | 0 dans les 9 tables Delta et PostgreSQL concernées |
| Voyage dans le temps vers la version antérieure | Illisible (fichiers supprimés par VACUUM) ou 0 ligne |
| Nouvel avis de l'utilisateur | En `silver.quarantine`, motif `erased_user` ; absent de Silver et Gold |
| 2e / 3e exécution | 2e : supprime l'avis arrivé entre-temps (3 lignes) ; 3e : 0 ligne partout |
| fact_review = silver.reviews | 939 896 = 939 896 |
| Total du cube = total du fait | 939 896 |
| Great Expectations | OK (8/8 + 4/4 ; 4/4 + 3/3) |
| Identifiant brut hors des tables | 0 fichier dans `/lakehouse`, 0 dans les logs |

**Limites**
- **Kafka : traité (2026-12-14), rejeu perdu.** Les 3 événements de création de l'utilisateur (avis 208, 209 et 1214, partitions 0 et 1 de `shop.public.reviews`) ne sont plus lisibles : purge des partitions 0 et 1 par `kafka-delete-records.sh` (voir « Purge Kafka » ci-dessous). **Limite acceptée** : le rejeu depuis Kafka des partitions 0 et 1 (offsets 0 à 421 et 0 à 391) est perdu ; Bronze en garde la seule copie. **Reste physique** : `kafka-delete-records.sh` avance le début logique de la partition mais ne supprime pas le segment actif ; les octets restent sur disque (`erased_bytes_scan.py` : 2 occurrences dans `shop.public.reviews-0`, 1 dans `-1`) jusqu'à la bascule du segment (`segment.ms`, 7 jours par défaut, au prochain message de la partition), après laquelle Kafka supprime l'ancien segment. Pour l'accélérer : réduire temporairement `segment.ms` du topic (sans toucher `retention.ms`, qui viderait aussi la partition 2) puis attendre un message sur chaque partition — non fait, à décider.
- **PostgreSQL (fichiers internes)** : la table est propre (`VACUUM FULL public.reviews`, `ANALYZE`, 0 dans `erased_scan.py`). Le heartbeat Debezium (`heartbeat.interval.ms` = 60000, ajouté dans `connect/debezium-shop.json`) **ne suffit pas** à faire avancer le slot : sans changement capté dans la base `shop`, `restart_lsn` et `catalog_xmin` sont restés figés 12 h (seul `confirmed_flush_lsn` a avancé une fois). Les 2 avis insérés après la purge Kafka l'ont fait avancer (`catalog_xmin` 2603 → 2632), mais pas encore au-delà de l'`ANALYZE` du 14/12 (21:42). Restent donc, retenus par le slot : l'ancienne version de la ligne de `pg_statistic` (recopiée par `VACUUM FULL` car encore nécessaire au décodage logique ; aucune ligne vivante ne contient la valeur) et les segments WAL `…04` et `…05` (`erased_bytes_scan.py` : 1, 7 et 5 occurrences). Ils partiront quand le slot aura dépassé ces transactions (prochains événements CDC), suivi de `CHECKPOINT` et `VACUUM FULL pg_catalog.pg_statistic` ; un segment WAL libéré est recyclé (renommé) et n'est écrasé qu'au fil des écritures. Correctif durable proposé : `heartbeat.action.query` (écriture périodique dans une petite table de la publication), qui crée un changement capté à chaque heartbeat — non fait, demande une table et une modification de la publication.
- **Bronze CDC en ajout seul** : un nouvel événement d'un utilisateur effacé est écrit tel quel en Bronze avant d'être bloqué en Silver (constaté avec l'avis 1214, supprimé ensuite par la 2e exécution). Solution proposée : filtrer `ops.erased_users` dès l'écriture Bronze (pseudonyme calculé sur `user_ref`), ou relancer `make erase` régulièrement pour les utilisateurs effacés (DAG `trustreview_erasure`).
- **Fichiers sources : traité (2026-12-14).** `src/jobs/purge_erased_files.py` a réécrit les fichiers d'avis sans les lignes des utilisateurs de `ops.erased_users` (comparaison par pseudonyme HMAC, même calcul que Silver) : 32 lignes retirées (`data/landing` 27, `data/replay` 2, `data/sample` 3) ; 2e exécution : 0. Le registre `ops.ingested_files` porte les nouvelles empreintes SHA-256, et Bronze compte exactement les lignes des fichiers réécrits : `make load-full` les ignore toujours. `scripts/sample_amazon.py` et `scripts/seed_sample.py` écartent désormais les utilisateurs effacés (filtre commun `src/common/erased_filter.py`, testé dans `tests/unit/test_erasure.py`). La base de test `bronze_seedtest` (phase 2), qui gardait 1 ligne de l'utilisateur, a été supprimée puis reconstruite par `make seed BRONZE_DB=bronze_seedtest` : fichier = Bronze pour les 7 fichiers, 2e passage entièrement ignoré. **Reste** : l'historique Git, s'il contient déjà un commit de l'ancien `data/sample`, garde ces 3 lignes ; les retirer demande une réécriture de l'historique (`git filter-repo`), à décider par l'équipe. À refaire après chaque nouvel effacement : `docker compose exec -T spark-master python3 /opt/trustreview/jobs/purge_erased_files.py`.
- **Modèle** : non réentraîné. Le Fake Reviews Dataset (`category, rating, label, text_`) ne contient aucun identifiant d'utilisateur ni avis Amazon ; les variables de l'utilisateur ont été supprimées de `gold.features_reviews`.
- **Historique Delta** : le masquage des 2 commits a été fait une fois à la main ; le code actuel n'écrit plus d'identifiant brut dans les prédicats.
- L'effacement prend environ 10 minutes sur les données complètes (VACUUM compris) et arrête le streaming pendant ce temps.

**Purge Kafka de `shop.public.reviews` (2026-12-14, 22:05–22:15 UTC, après la phase 7)**

Justification : architecture Lambda, Kafka n'est qu'un tampon de transport (rétention 7 jours) ; la référence durable est Bronze (`bronze.cdc_reviews`, Delta, ajout seul), d'où la couche batch et le streaming recalculent Silver et Gold. Kafka ne sait pas supprimer un message isolé : on supprime tout le début des partitions concernées, une fois vérifié que Bronze en a la copie complète.

Procédure (rejouable pour un futur effacement) :
1. `tests/checks/kafka_bronze_coverage.py --partitions 0,1,2` : chaque offset Kafka doit être en Bronze ; les seuls trous admis sont les événements d'utilisateurs effacés (par pseudonyme), et l'offset du dernier lot du checkpoint streaming doit égaler la fin de partition. Résultat : partition 0 offsets 0–421 (422 messages, 420 en Bronze, 2 manquants = utilisateur effacé), partition 1 offsets 0–391 (392, 391, 1), partition 2 offsets 0–405 (406, 406, 0) ; checkpoint lot 14 = 422 / 392 / 406 ; aucun autre trou (`data/kafka_coverage_before.log`).
2. Vérifier que le dernier lot est validé (`offsets` = `commits` dans le checkpoint), puis `docker compose stop spark-streaming`.
3. Relire les offsets de fin (inchangés), puis `kafka-delete-records.sh` avec `{"partitions":[{"topic":"shop.public.reviews","partition":0,"offset":422},{"topic":"shop.public.reviews","partition":1,"offset":392}]}` : début des partitions 0 et 1 = 422 et 392 (= fin), partition 2 inchangée. Pas de changement de rétention.
4. `docker compose --profile core start spark-streaming` : les 6 requêtes redémarrent depuis leurs checkpoints, 0 ligne `ERROR`, `Exception`, « data loss » ou « out of range » dans le log (le checkpoint était déjà à la fin de partition, rien n'a été sauté).
5. 2 avis insérés (`generator --mode single --id 1` et `--id 2`) : 1215 (partition 1, offset 392) et 1216 (partition 2, offset 406), présents en Bronze, Silver, `gold.fact_review` et `gold.review_predictions` (`data/kafka_purge_new_reviews.log`).
6. `tests/checks/erased_scan.py` : 28 emplacements, **0 partout, Kafka compris**, `RESULTAT OK` (`data/erased_scan_after_kafka_purge.log`).

Limite : le rejeu depuis Kafka des partitions 0 et 1 avant les offsets 422 et 392 est perdu ; un streaming relancé avec un checkpoint neuf ne relirait que la suite. Les octets restent sur disque jusqu'à la bascule du segment actif (voir Limites). Mesures : `data/kafka_pg_purge_measures.log`, `docs/mesures.md`.

PHASE 7 VALIDÉE
