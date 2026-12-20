# Mesures et choix vérifiés

Ce fichier contient uniquement des valeurs mesurées ou vérifiées, avec la commande ou la source qui les a produites. Aucune valeur ne doit être recopiée de mémoire.

## Environnement d'exécution

| Élément | Valeur | Commande | Date |
| --- | --- | --- | --- |
| Mémoire vue par Docker (avant réglage) | 8 209 989 632 octets (≈ 7,6 Gio) | `docker info --format '{{.MemTotal}}'` | 2026-12-11 |
| Mémoire vue par Docker (après `.wslconfig` `memory=12GB`) | 12 544 802 816 octets (11,68 Gio) | idem | 2026-12-11 |
| Cœurs vus par Docker | 8 | `docker info --format '{{.NCPU}}'` | 2026-12-11 |
| Docker Engine / Compose | 29.2.1 / v5.0.2 | `docker version`, `docker compose version` | 2026-12-11 |
| Espace libre sur C: (début de la phase 2) | 11 464 069 120 octets (≈ 10,7 Gio) sur 238 Go, disque utilisé à 96 % | `powershell Get-PSDrive C` ; `df -h /c` | 2026-12-11 |
| Espace occupé par Docker | Images 30 Go (14,26 Go récupérables), volumes 3,6 Go, cache de construction 10,31 Go | `docker system df` | 2026-12-11 |
| Débit de téléchargement vers mcauleylab.ucsd.edu | 3 595 713 octets/s (≈ 3,6 Mo/s, sur 15 s) | `curl --max-time 15 -w "%{speed_download}"` | 2026-12-11 |

Sous Windows, Docker Desktop (backend WSL2) prenait la valeur par défaut de WSL, soit la moitié de la RAM. La limite de 12 Go est fixée dans `%USERPROFILE%\.wslconfig` (`[wsl2] memory=12GB processors=8 swap=4GB`).

## Versions

| Composant | Version | Remarque / commande de vérification |
| --- | --- | --- |
| Apache Airflow | 2.10.5 (image `apache/airflow:2.10.5-python3.10`) | Version hors support (fin de support d'Airflow 2 vers avril 2026, à confirmer). Choisie pour sa stabilité et sa documentation avec Spark. À citer comme limite dans le rapport. |
| Apache Spark | 3.5.3 (Scala 2.12, Java 17.0.12, Python 3.10.12) | `spark-submit --version`, `java -version`, `python3 --version` dans `spark-master` |
| Delta Lake | delta-spark 3.2.1 (JAR et paquet Python) | `pip3 list`, `ls /opt/spark/jars` |
| Connecteur Kafka de Spark | spark-sql-kafka-0-10_2.12 3.5.3, kafka-clients 3.4.1 | `ls /opt/spark/jars` |
| Pilote JDBC PostgreSQL | 42.7.4 | `ls /opt/spark/jars` |
| Great Expectations | 1.25.0 | `pip3 list` dans `spark-master` |
| MLflow (client et serveur) | 2.22.5 | `pip3 list` ; `mlflow --version` dans `mlflow` |
| PostgreSQL | 16.16 | `postgres --version` |
| Apache Kafka (broker, KRaft) | 3.9.1 | `kafka-topics.sh --version` |
| Kafka Connect + Debezium | Image `quay.io/debezium/connect:2.7.3.Final`, Connect 3.7.0 | `curl localhost:8083/` |
| Hive Metastore | 3.1.3 | `hive --version` dans `hive-metastore` |

## Validation de la phase 1

| Contrôle | Résultat | Commande |
| --- | --- | --- |
| Démarrage du profil core | 8 services `healthy` et `init-volumes` terminé avec le code 0, en 3 min 39 s au premier lancement (construction comprise) | `make up-core` (`docker compose --profile core up -d --build --wait`), puis `docker compose --profile core ps -a` |
| Cluster Spark | 1 worker, 6 cœurs, 3 072 Mo pour les exécuteurs | `curl localhost:8080/json/` |
| Bases PostgreSQL | airflow, metastore, mlflow, ops, shop, superset ; `wal_level = logical` ; `debezium` avec `REPLICATION` | `psql -U postgres -c ...` |
| Tests unitaires de l'image Spark | 3 réussis | `make test` (pytest) |
| Test de fumée Delta + Metastore | Table `bronze.smoke_test` écrite depuis `spark-master`, relue depuis `spark-worker` : 5 lignes, `format=delta`, `location=file:/lakehouse/bronze/smoke_test` ; enregistrée dans le Metastore comme `MANAGED_TABLE`, fournisseur `delta` | `make smoke` ; requête sur `metastore."TBLS"` |
| Rejeu du test après figement des versions | Deux passages consécutifs de `make test` terminés avec le code 0 (16:29Z et 16:32Z). Un essai précédent avait échoué (`DELTA_PROTOCOL_CHANGED`) : deux écritures simultanées avaient laissé un dossier Delta orphelin. Le test supprime désormais ce dossier avant d'écrire. | `make test` ×2 |

## Volumes des données

### Sources officielles vérifiées (2026-12-11)

| Jeu | URL vérifiée | Volume publié / mesuré | Commande |
| --- | --- | --- | --- |
| Amazon Reviews 2023 (page officielle) | https://amazon-reviews-2023.github.io/ | Avis publiés (#Rating) : Pet_Supplies 16,8 M, Toys_and_Games 16,3 M, Sports_and_Outdoors 19,6 M | lecture de la page (`curl`) |
| Fichiers Amazon | `https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/{review_categories,meta_categories}/…` (les anciennes URL `datarepo.eng.ucsd.edu` répondent 404) | Taille compressée (Content-Length) : Pet 2 329 691 237 + meta 399 655 746 ; Toys 1 948 910 944 + meta 658 655 829 ; Sports 2 634 864 204 + meta 1 037 418 105 ; **total 9 009 190 065 octets** | `curl -sI` |
| Fake Reviews Dataset | Projet OSF https://osf.io/tyue9/, fichier `fake reviews dataset.csv`, téléchargement https://osf.io/download/3vds7/ | 15 324 616 octets ; SHA-256 publié par OSF = calculé = `ea03422988824bc917b5f7217e3867e27b597c647d5261adfae73cd7a85e1e1a` ; 40 432 enregistrements (20 216 CG, 20 216 OR), 72 223 lignes physiques (textes multilignes), 10 catégories | API `api.osf.io/v2/nodes/tyue9/files/osfstorage/`, `sha256sum`, `csv.DictReader` |

### Choix : échantillon d'environ 1 million d'avis Amazon

Les 9,01 Go compressés ne tiennent pas avec 11,46 Go libres sur C:, et le volume dépasse ce qui est traitable dans le temps du projet. `scripts/sample_amazon.py` lit donc chaque fichier **en flux** (rien n'est stocké en entier) et garde une ligne si `crc32(ligne) < taux × 2^32`. Ce tirage est déterministe : il donne le même échantillon à chaque exécution. Le taux vaut (1 000 000 / 3) / nombre d'avis publié pour la catégorie. Les métadonnées sont filtrées sur les produits cités par les avis gardés.

**Réserve du générateur** : les avis datés du 2023-01-01 UTC ou après vont dans `data/replay/amazon/` et sont exclus de l'historique (`data/landing`).

| Catégorie | Lignes lues | Gardées | Historique | Réserve (≥ 2023-01-01) | Illisibles | Produits cités = meta gardées | Lignes meta lues | Durée |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Pet_Supplies (taux 0,01984) | 16 827 862 | 334 794 | 315 456 | 19 338 | 0 | 86 792 | 492 798 | 1 268 s |
| Toys_and_Games (taux 0,02045) | 16 260 406 | 332 404 | 314 118 | 18 286 | 0 | 142 690 | 890 874 | 990 s |
| Sports_and_Outdoors (taux 0,01701) | 19 595 170 | 334 103 | 320 011 | 14 092 | 0 | 155 625 | 1 587 421 | 2 848 s (2e tentative ; la 1re a été coupée à 19:06 UTC par un `ConnectionResetError` du serveur) |
| **Total** | 52 683 438 | **1 001 301** | **949 585** | **51 716** | 0 | 385 107 | 2 971 093 | |

Source : `data/landing/amazon/manifest.json`, écrit par `python scripts/sample_amazon.py --target-total 1000000 --cutoff 2023-01-01`.

### Bronze (phase 2)

| Fichier | Lignes du fichier (comptage Python indépendant) | Lignes en Bronze | Commande |
| --- | --- | --- | --- |
| amazon/reviews/Pet_Supplies.jsonl.gz | 315 456 | 315 456 | `make load-full` (8 min 35 s pour les 5 fichiers) |
| amazon/reviews/Toys_and_Games.jsonl.gz | 314 118 | 314 118 | idem |
| amazon/meta/meta_Pet_Supplies.jsonl.gz | 86 792 | 86 792 | idem |
| amazon/meta/meta_Toys_and_Games.jsonl.gz | 142 690 | 142 690 | idem |
| fake_reviews/fake_reviews_dataset.csv | 40 432 enregistrements | 40 432 | idem |
| amazon/reviews/Sports_and_Outdoors.jsonl.gz | 320 011 | 320 011 | 2e `make load-full` (433 s) : les 5 fichiers déjà chargés sont marqués « IGNORE (déjà chargé) » |
| amazon/meta/meta_Sports_and_Outdoors.jsonl.gz | 155 625 | 155 625 | idem |
| **Total Bronze fichiers** | avis 949 585, meta 385 107, fake 40 432 | identique | registre `ops.ingested_files` |

**Échantillon `data/sample`** (`python scripts/seed_sample.py`, puis `bronze_files.py --root /data/sample --database bronze_seedtest`, lancé deux fois, base de test pour ne pas doubler Bronze) :

| Table | 1er passage | 2e passage | Dont lignes illisibles (`_parse_error`) |
| --- | --- | --- | --- |
| amazon_reviews_raw | 6 001 (2 001 + 2 000 + 2 000) | 0 ajout (3 × IGNORE) | 1 (ligne JSON cassée ajoutée exprès dans l'échantillon Pet_Supplies) |
| amazon_meta_raw | 6 408 | 0 ajout | 0 |
| fake_reviews_raw | 3 111 | 0 ajout | 0 |

Réserve d'échantillon pour le générateur : 300 avis par catégorie.

## Flux CDC (phase 3)

| Mesure | Valeur | Commande |
| --- | --- | --- |
| Catalogue boutique | 11 814 produits (tous ceux cités par la réserve Pet_Supplies, seule disponible à ce moment-là) | `generator --mode catalog` |
| Topic `shop.public.reviews` | 3 partitions, `retention.ms=604800000` | `kafka-topics.sh --describe` |
| Premier micro-lot après démarrage à froid (3 requêtes) | 78 004 ms (reviews), 91 693 ms (products, 11 814 lignes) | `ops.stream_metrics` |
| Rejeu de contrôle | 60 s à 20 avis/s : 1 080 `replay_amazon` + 120 `injected_cg` | `generator --mode replay --rate 20 --duration 60 --cg-ratio 0.1` |
| Redémarrage de `spark-streaming` en plein flux (17:11:56 à 17:12:01 UTC) | Bronze : 1 203 lignes = 1 203 couples (partition, offset) distincts = offsets Kafka (413 + 388 + 402) = 1 203 lignes PostgreSQL ; 0 groupe en double | requêtes `spark-sql` sur `bronze.cdc_reviews` |

## Silver et Great Expectations (2026-12-13)

Commandes : `make silver` puis `make gx` (logs `data/silver_run2.log`, `data/gx_run2.log`). Un `make load-full` lancé juste avant ignore les 7 fichiers, tous déjà chargés.

| Table Silver | Lignes |
| --- | --- |
| silver.reviews (Amazon historique + boutique CDC) | 939 920 |
| silver.quarantine | 1 278 |
| silver.products | 385 107 (= produits de l'échantillonnage) |
| silver.labelled_reviews | 40 420 |
| silver.moderation_decisions | 0 (aucune décision saisie) |

Passage incrémental : `RAPPORT {}`, aucune nouvelle ligne Bronze depuis le dernier filigrane (`ops.silver_watermarks`). Un 1er passage partiel (11/12, avant le chargement de Sports) donnait 623 701 avis.

| Suite GX | Lignes | Critique | Avertissement |
| --- | --- | --- | --- |
| silver.reviews | 939 920 | 8/8 réussies | 4/4 réussies |
| silver.labelled_reviews | 40 420 | 4/4 réussies | 3/3 réussies |

Incident : une tâche de l'exécuteur a fait un `OutOfMemoryError: Java heap space` pendant le calcul des métriques de `silver.reviews` (20:53:39). Spark l'a relancée et le job a fini avec le code 0. Il y a peu de marge mémoire à ce volume (exécuteur de 2 Gio).

## Espace disque (2026-12-13)

| Moment (UTC) | Libre sur C: | docker_data.vhdx | Build cache Docker |
| --- | --- | --- | --- |
| 21:0x, avant la phase 4 bis | 3,0 Go | 35,99 Go | 10,31 Go (3,27 récupérables) |
| 21:24, avant `docker builder prune -f` | 2,9 Go | — | 10,31 Go |
| 21:25, après `docker builder prune -f` | 2,8 Go | — | 7,04 Go (0 récupérable) |
| 21:3x, `silver_batch.py --full` interrompu | 0,77 Go | 37,18 Go | 7,04 Go |
| 22:20, après VACUUM, Docker arrêté (avant compactage) | 0,76 Go | 37,18 Go | — |
| 22:45, après `diskpart compact vdisk` + `powercfg -h off` | 7,83 Go | 37,10 Go | — |
| 22:5x, profil core relancé | 7,6 Go | — | — |

VACUUM RETAIN 0 HOURS (`retentionDurationCheck` désactivé, streaming arrêté) sur bronze.* et silver.* : silver.products 262 → 35 Mo, silver.labelled_reviews 119 → 24 Mo, bronze.fake_reviews_raw 17 → 9 Mo, les autres inchangées ; environ 370 Mo libérés dans le volume `lakehouse`. Avant le VACUUM, les comptages Silver étaient intacts (939 920 / 1 279 / 385 107 / 40 420) et `silver.reviews` était resté à la version 4 (le MERGE interrompu n'avait rien validé).

Compactage : `diskpart compact vdisk` ne gagne que 0,08 Go, car le `fstrim` dans la VM Docker n'a pas pu être lancé. Le gain sur C: vient surtout de la suppression de `hiberfil.sys` (`powercfg -h off`, fait manuellement sur le poste). Seuil d'arrêt retenu pour la suite : 2 Go libres.

Redémarrage après compactage : 8 services `healthy`, connecteur `debezium-shop` et sa tâche `RUNNING`, 6 requêtes de streaming relancées depuis leurs checkpoints. Un rejeu de 5 avis (`generator --mode replay --rate 1 --duration 5`) arrive en Bronze (micro-lots 9 et 10 de `reviews`), puis en aval (`reviews_aval` lot 3 : 2 avis scorés). Premiers micro-lots lents après le démarrage à froid (24 à 142 s), sans erreur.

Constat : le prune libère 3,27 Go **dans** le disque virtuel de Docker, mais pas sur C:, car `docker_data.vhdx` ne rétrécit pas tout seul. Le `--full` (réécriture MERGE de silver.reviews) a fait grossir le `.vhdx` de 1,2 Go. Travaux arrêtés sous le seuil de 1,5 Go libre. Log : `data/space_cleanup.log`.

### Disque plein et plantages de WSL (2026-12-14)

| Moment (UTC) | Libre sur C: | docker_data.vhdx | Remarque |
| --- | --- | --- | --- |
| 09:10, fin du scoring batch | 4,6 Go | — | |
| 10:56 | 0,25 Go | 41,76 Go | Travaux arrêtés (seuil de 2 Go) ; `spark-streaming` arrêté à 11:0x |
| 11:30, après redémarrage avec `pagefile.sys` fixé à 12 Go | 23 Go | 41,77 Go | |
| 12:13, avant prune, suppression d'images et `pip cache purge` | 19 Go | — | Images 30,57 Go ; cache de build 8,16 Go |
| 12:14, après | 20 Go | — | Cache de build : 32,77 Ko récupérés ; 3 images supprimées ; cache pip : 1 535 fichiers, 332 Mo |
| 18:2x, reprise | 16,8 Go | — | |

**Cause du disque plein** : `C:\pagefile.sys`, géré automatiquement par Windows, occupait 26,7 Go (utilisation de 3,8 Go, pic de 7,4 Go), avec une écriture à 10:20, dans la fenêtre où l'espace libre est passé de 4,6 à 0,25 Go. `docker_data.vhdx` a aussi grossi de 37,10 à 41,76 Go depuis le compactage : anciennes versions des tables Gold, image `trustreview/spark` reconstruite, fichiers temporaires de Spark. Les 20 plus gros fichiers modifiés ce jour-là ne montraient rien d'autre de notable lié au projet (`C:\Ora19` 4,3 Go, `ext4.vhdx` d'Ubuntu 3,2 Go, hors projet).

**Deux plantages de WSL avec le fichier d'échange fixé à 12 Go** (11:34, puis quelques minutes plus tard, à la relance du même VACUUM ; heure exacte non relevée). Tous les conteneurs sont sortis avec le code 255 ; la carte réseau Hyper-V de la VM WSL a été supprimée puis recréée (journal Système, Hyper-V-VmSwitch, 11:34:05 → 11:34:16). Les deux fois, un job Spark (VACUUM de Gold) démarrait. Mesure juste après : limite de mémoire promise (commit limit) **27,78 Go**, dont 6,64 Go disponibles, alors que la VM WSL n'utilisait que 1,5 Go. Oracle 19 (`OracleServiceORCL`) et Ubuntu tournaient. **Cause probable** : la VM WSL atteint la limite de mémoire promise de Windows (RAM 15,8 Go + fichier d'échange 12 Go) quand Spark la fait grossir. Le journal ne contient pas d'alerte explicite de manque de ressources : c'est une déduction, pas une preuve.

**Correction** (faite manuellement sur le poste) : fichier d'échange de 16 Go minimum à 24 Go maximum, Oracle arrêté et passé en démarrage manuel, Ubuntu fermé, redémarrage. Limite de mémoire promise : **31,78 Go**, dont 17,59 Go disponibles à 12:00. Le VACUUM de Gold s'est ensuite terminé sans plantage (voir le tableau ci-dessous). À 18:2x, Ubuntu tournait de nouveau (probablement relancé par l'intégration WSL de Docker Desktop) et il ne restait que 7,72 Go de mémoire promise disponible.

**VACUUM RETAIN 0 HOURS sur gold.*** (`data/space_cleanup.log`, comptages inchangés) :

| Table | Avant | Après | Lignes |
| --- | --- | --- | --- |
| gold.fact_review | 806 Mo | 207 Mo | 939 923 |
| gold.features_reviews | 234 Mo | 79 Mo | 980 343 |
| gold.dim_product | 107 Mo | 36 Mo | 385 107 |
| gold.agg_product_risk | 86 Mo | 30 Mo | 365 573 |
| gold.review_predictions | 63 Mo | 63 Mo | 939 923 |
| 8 autres tables Gold | 1 Mo chacune | 1 Mo | — |

## Apprentissage automatique (phase 6, 2026-12-13/14)

Commande : `make train` (`data/train_run1.log`). `spark-streaming` était arrêté et les profils bi et monitoring ne tournaient pas. 4,9 Go libres sur C: au départ, 4,8 Go à la fin. Aucune `OutOfMemoryError` : ni le vocabulaire (30 000 termes pour LR et NB, 5 000 pour RF) ni l'échantillon n'ont été réduits.

**Données** : silver.labelled_reviews version Delta 7, 40 420 avis → 40 391 après dédoublonnage par empreinte du texte (0 empreinte à étiquettes contradictoires). Découpage stratifié label × catégorie : entraînement 28 268, validation 6 057, test 6 066 (environ 50 % de CG partout). 0 empreinte commune entre entraînement et test.

| Modèle (validation, seuil choisi sur la validation) | Précision | Rappel | F1 | AUC-ROC | AUC-PR |
| --- | --- | --- | --- | --- | --- |
| Régression logistique (TF-IDF + style + catégorie), regParam 0,1, elasticNet 0 | 0,9322 | 0,9134 | **0,9227** | 0,9756 | 0,9796 |
| Naive Bayes multinomial (comptages) | 0,8876 | 0,8843 | 0,8859 | 0,9537 | 0,9598 |
| Forêt aléatoire (vocabulaire 5 000) | 0,8023 | 0,8893 | 0,8436 | 0,9275 | 0,9324 |
| Référence : longueur du texte seule | 0,5121 | 0,9931 | 0,6757 | 0,5635 | 0,5287 |
| Ablation LR : texte seul | 0,9243 | 0,9085 | 0,9163 | 0,9727 | 0,9772 |
| Ablation LR : style + catégorie seuls | 0,7592 | 0,7733 | 0,7662 | 0,8362 | 0,8462 |

- Leave-one-category-out (LR, F1 sur la catégorie exclue) : de 0,836 (Movies_and_TV) à 0,926 (Sports_and_Outdoors).
- Variante déséquilibrée à 10 % de CG : F1 0,758 sans pondération, 0,725 avec pondération des classes (AUC-PR 0,840 et 0,815).
- **Modèle retenu** : régression logistique, seuil 0,48. **Test** (seule utilisation) : précision 0,9336, rappel 0,9132, F1 **0,9233**, AUC-ROC 0,9783, AUC-PR 0,9808 ; matrice tn 2 838, fp 197, fn 263, tp 2 768.
- Registry : `trustreview-classifier` version 1, alias `challenger` et `champion` (aucun champion avant ; F1 validation 0,9227 > plancher 0,6757).
- Rechargement depuis le registry (`src/ml/reload_check.py`, `data/reload_check.log`) : même matrice de confusion sur les 6 066 avis de test ; écart maximal sur les métriques 8,9e-6 (AUC, regroupement par paliers de l'évaluateur).

**Durée** : environ 35 min de calcul (23:40 → 00:15). Le PC est ensuite passé en veille moderne de 00:15 à 08:44 (journal Windows, Kernel-Power 506/507). Le contrôle de rechargement a échoué au réveil (08:48), pour une autre raison : `mlflow.spark.load_model("models:/…")` copiait le modèle dans le `/tmp` local du driver, invisible des exécuteurs. Correctif dans `load_champion()` : téléchargement dans le volume partagé `/lakehouse/_mlflow_tmp/registry/v<N>`.

**Scoring batch** (`make score`, `data/score_run1.log`) : 939 923 avis scorés en 9 min 18 s par le champion v1 ; 93 694 au-dessus du seuil (10,0 %), p moyen 0,2616. Après le scoring, `gold.review_predictions` ne contient plus que `model_version = 1, scored_by = batch` : les 1 202 prédictions du modèle factice v0 sont remplacées.

## Mémoire des conteneurs (docker stats)

**Conditions** : profil core seul, au repos, environ 3 min après le démarrage et juste après le test de fumée. Le job de streaming n'est qu'un emplacement provisoire et aucune donnée n'est chargée. Ces chiffres sont donc un **plancher**, pas la consommation en charge : la mémoire des exécuteurs Spark (jusqu'à 3 Go sur le worker) n'est quasiment pas utilisée. À remesurer en phase 3 (flux réel) et en phase 6.

Commande : `docker stats --no-stream --format "{{.Name}}|{{.MemUsage}}|{{.CPUPerc}}"`, lancée 3 fois à 13 s d'intervalle (15:30:13Z, 15:30:26Z, 15:30:39Z). Valeurs de la 3e mesure ; les écarts entre les mesures restent sous 31 Mio.

| Service | Mémoire mesurée | Estimation du cahier (§ 11.1) |
| --- | --- | --- |
| postgres | 123,5 Mio | 0,5 Go |
| kafka | 537,8 Mio | 1 Go |
| kafka-connect | 498,1 Mio | 1 Go |
| hive-metastore | 420,9 Mio | 0,5 Go |
| spark-master | 324,0 Mio | 0,5 Go |
| spark-worker (avec l'exécuteur inactif du job provisoire) | 429,9 Mio | 3,5 Go |
| spark-streaming (driver du job provisoire) | 430,2 Mio | 1 Go |
| mlflow | 448,8 Mio | 0,3 Go |
| **Total core** | **3 213,2 Mio (≈ 3,1 Gio)** | 8,3 Go |

Constat : seul MLflow dépasse son estimation (448,8 Mio contre 0,3 Go, avec 2 workers gunicorn). Les profils bi, orchestration et monitoring n'ont pas encore été mesurés.

## Latence de bout en bout

### PostgreSQL → Bronze (phase 3, 2026-12-11)

3 `INSERT` manuels dans `shop.reviews`, à environ 13 s d'intervalle, avec le streaming déjà chaud. Deux mesures :
- **borne basse** : `_ingested_at - created_at`, l'heure de début du micro-lot ;
- **visibilité réelle** : horodatage du commit Delta (`DESCRIBE HISTORY bronze.cdc_reviews`) - `created_at`.

| Avis (id) | created_at (PostgreSQL) | Horodatage Kafka | _ingested_at | Commit Delta | Borne basse | **Visibilité réelle** |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 17:07:57.670 | 17:07:58.374 | 17:08:00.296 | 17:08:07.541 (v2) | 2,63 s | **9,87 s** |
| 2 | 17:08:11.357 | 17:08:11.917 | 17:08:15.288 | 17:08:20.555 (v3) | 3,93 s | **9,20 s** |
| 3 | 17:08:24.110 | 17:08:24.443 | 17:08:25.148 | 17:08:29.612 (v4) | 1,04 s | **5,50 s** |

Les 3 avis sont visibles en Bronze en moins de 30 s (objectif O3 pour Bronze). La latence jusqu'en Gold sera mesurée quand Silver et Gold seront branchés sur le flux.

## Droit à l'effacement (phase 7, 2026-12-14)

**Utilisateur de test** : un vrai `user_id` Amazon ayant des avis dans l'historique **et** dans le flux CDC (2 avis rejoués par le générateur, shop 208 et 209). Son identifiant brut n'est écrit dans aucun fichier du dépôt ni aucun log : seul le début de son pseudonyme est affiché (`2344edd2f716…`). Commande : `make erase USER=<user_id>` ; preuve : `tests/checks/erasure_proof.py` (identifiant passé par variable d'environnement).

**Comptages avant / après** (`data/erasure_proof_before.log`, `data/erasure_proof_after.log`) :

| Table | Avant | Lignes supprimées (1re exécution) | Après |
| --- | --- | --- | --- |
| bronze.amazon_reviews_raw | 27 | 27 | 0 |
| bronze.cdc_reviews | 2 | 2 | 0 |
| silver.reviews | 29 | 29 | 0 |
| silver.quarantine | 0 | 0 | 0 |
| gold.fact_review | 29 | 29 | 0 |
| gold.review_predictions | 29 | 29 | 0 |
| gold.features_reviews | 29 | 29 | 0 |
| silver.moderation_decisions, shop.moderation_decisions, shop.moderation_queue | — | 0 | 0 |
| shop.reviews (PostgreSQL) | 2 | 2 | 0 |
| ops.erased_users | 0 | — | 1 |

1re exécution (demande 1) : 19:03:28 → 19:14:08 UTC, dont suppressions, recalcul des agrégats et du cube, puis `VACUUM RETAIN 0 HOURS` sur les 6 tables touchées (`data/erase_run1.log`). `ops.erasure_requests` : statut `done`, nombre de lignes par table, versions Delta d'avant.

**Voyage dans le temps** vers la version d'avant l'effacement (`erasure_proof.py --time-travel`) : `silver.reviews` v9, `gold.fact_review` v11, `bronze.cdc_reviews` v14 et `bronze.amazon_reviews_raw` v5 sont **illisibles** (fichiers supprimés par le VACUUM) ; `silver.quarantine` v12 se lit mais contient 0 ligne de l'utilisateur (il n'y en avait pas).

**Nouvel avis après effacement** : avis shop 1214 inséré à 19:19:26 UTC pour le même utilisateur. Après traitement par le flux : `silver.quarantine` 1 ligne, motif `erased_user`, `rating_raw` et `text_excerpt` à NULL ; `silver.reviews`, `gold.fact_review` et `gold.review_predictions` : 0 (`data/erasure_proof_new_review.log`).

**Deux défauts trouvés pendant la preuve, corrigés** :
1. Le `DELETE` dans `bronze.cdc_reviews` a arrêté la requête `reviews_aval` (`DELTA_SOURCE_TABLE_IGNORE_CHANGES`) ; le conteneur redémarrait en boucle et l'avis 1214 n'était pas traité. Correctif : option `skipChangeCommits` sur les 3 sources Delta aval (`stream_reviews.py`).
2. Le prédicat du `DELETE` Bronze (condition sur `_raw`) contenait l'identifiant brut ; Delta l'écrit dans `_delta_log/*.json` (`DESCRIBE HISTORY`), que le VACUUM ne supprime pas. Il est aussi apparu dans les logs du conteneur `spark-streaming`, dans le message de l'erreur 1. Correctifs : suppression Bronze par `MERGE` sur `_raw` à partir d'un DataFrame filtré (`delete_raw_rows`, le commit ne contient que `t._raw = s._raw`) ; masquage de l'identifiant dans les 2 commits concernés (`amazon_reviews_raw` v6 : 1 occurrence, `cdc_reviews` v15 : 2), suppression de leurs 2 fichiers de somme de contrôle Hadoop (`.json.crc`) devenus faux ; conteneur `spark-streaming` recréé (ses anciens logs disparaissent). Ensuite : `grep` de l'identifiant sur tout `/lakehouse` = 0 fichier, dans les logs Docker de `spark-streaming` = 0, `/tmp` et `/opt/spark/work` des 3 conteneurs Spark = 0. PostgreSQL ne journalise pas les requêtes (`log_statement = none`).

**2e exécution** (demande 2, 19:48:36 → 19:53:49, avec le correctif MERGE) : supprime ce qui est arrivé après la 1re : bronze.cdc_reviews 1, silver.quarantine 1, shop.reviews 1 ; VACUUM de ces 2 tables Delta ; identifiant absent du `_delta_log` ensuite (`data/erase_run2.log`).

**3e exécution** (demande 3, 19:54:32 → 19:57:06) : **0 ligne supprimée partout**, aucun VACUUM, `ops.erased_users` toujours à 1 ligne : l'opération est idempotente (`data/erase_run3.log`). Comptages finaux : 0 partout (`data/erasure_proof_final.log`).

**Cohérence après effacement** (`data/gold_checks_phase7.log`, `data/gx_phase7.log`) :
- `gold.fact_review` = `silver.reviews` = **939 896** (939 925 − 29) ; 0 doublon ; 0 clé orpheline ;
- total du cube = total du fait = 939 896 ; 0 prédiction v0 ;
- Great Expectations : silver.reviews 8/8 critiques + 4/4 avertissements, labelled_reviews 4/4 + 3/3. Le 1er `make gx` a échoué en écrivant les Data Docs (`PermissionError` sur une police dans le dossier monté depuis Windows), après les validations ; relancé tel quel, il a réussi ;
- tests unitaires : 14 réussis (dont `test_erasure.py`).

**Fichiers sources** (comptage `zcat | grep -cF`, sans afficher l'identifiant) : l'utilisateur figure encore dans `data/landing/amazon/reviews` (5 + 9 + 13 = 27 lignes, origine des 27 lignes Bronze), `data/replay/amazon` (2) et dans l'échantillon versionné `data/sample` (1 dans `amazon/reviews`, 2 dans `replay/amazon`).

**Modèle** : le Fake Reviews Dataset n'a que les colonnes `category, rating, label, text_` : aucun identifiant d'utilisateur ; le champion n'a pas appris sur les avis Amazon de l'utilisateur.

### Purge des fichiers sources et recherche globale (2026-12-14, après la phase 7)

`src/jobs/purge_erased_files.py` (comparaison par pseudonyme HMAC, `data/purge_files_run1.log`) :

| Fichier | Lignes gardées | Retirées | Registre mis à jour |
| --- | --- | --- | --- |
| landing/amazon/reviews/Pet_Supplies | 315 451 | 5 | oui |
| landing/amazon/reviews/Sports_and_Outdoors | 320 002 | 9 | oui |
| landing/amazon/reviews/Toys_and_Games | 314 105 | 13 | oui |
| replay/amazon/Pet_Supplies | 19 336 | 2 | non enregistré (lu par le générateur) |
| sample/amazon/reviews/Sports_and_Outdoors | 1 999 | 1 | oui (base de test) |
| sample/replay/amazon/Pet_Supplies | 298 | 2 | non enregistré |
| 6 autres fichiers d'avis | inchangés | 0 | — |

Total 32 lignes retirées (= 27 Bronze + 2 réserve + 3 échantillon, comptées avant par `grep`) ; 2e exécution : 0 (`data/purge_files_run2.log`). Bronze par fichier = lignes du fichier réécrit (315 451 / 320 002 / 314 105) et SHA-256 du registre = SHA-256 des fichiers. `data/sample/sample_manifest.json` mis à jour (Sports 1 999 avis, réserve Pet 298).

`seed_sample.py` avec le filtre, lancé vers un dossier temporaire : 1 utilisateur exclu, 0 ligne effacée dans les 6 fichiers produits (le filtre lui-même est prouvé par le test unitaire, `data/landing` étant déjà purgé). Tests unitaires : 15 réussis.

`make seed BRONZE_DB=bronze_seedtest` (après suppression de l'ancienne base de test, qui gardait 1 ligne de l'utilisateur) : fichier = Bronze pour les 7 fichiers (2 001 / 1 999 / 2 000 avis, 2 029 / 2 187 / 2 192 méta, 3 111 CSV), 1 ligne `_parse_error` (la ligne tronquée exprès) ; 2e passage : 7 fichiers « IGNORE (déjà chargé) » (`data/seed_test_run1.log`, `data/seed_test_run2.log`).

**Recherche globale par pseudonyme** (`tests/checks/erased_scan.py`, `data/erased_scan_final.log`) : 28 emplacements — toutes les tables avec `user_pseudo_id` ou `_raw` de toutes les bases, les 3 topics Kafka, `shop.reviews`, les 12 fichiers d'avis — **0 partout sauf `kafka:shop.public.reviews` = 3**.

**Recherche de l'identifiant en clair** (dernière vérification avant suppression du fichier temporaire qui le contenait) : 0 fichier dans le dépôt (y compris `.gz` et logs `data/*.log`), 0 dans `/lakehouse`, 0 dans les logs des conteneurs ; Kafka : segments actifs `shop.public.reviews-0` (2) et `-1` (1) ; PostgreSQL : après `VACUUM FULL` de `reviews` et `pg_statistic`, restent l'ancienne ligne de `pg_statistic` et les segments WAL `…04` et `…05`, retenus par le slot Debezium (voir avancement.md).

### Purge Kafka et heartbeat Debezium (2026-12-14 22:05 – 2026-12-15 10:50 UTC)

**Heartbeat** : `heartbeat.interval.ms` = 60000 ajouté à `connect/debezium-shop.json`, enregistré par `make connect` à 22:05:05 ; connecteur et tâche `RUNNING`, topic `__debezium-heartbeat.shop` créé. Slot `trustreview_slot` (`confirmed_flush_lsn` / `restart_lsn` / `catalog_xmin`, WAL courant) :

| Moment (UTC) | confirmed_flush | restart | catalog_xmin | WAL courant |
| --- | --- | --- | --- | --- |
| 22:05:20 (avant) | 0/4966260 | 0/4966260 | 2603 | 0/5000260 |
| 22:07:28 | 0/496D320 | 0/4966260 | 2603 | 0/5000260 |
| 22:10:53 | 0/496D320 | 0/4966260 | 2603 | 0/5000260 |
| 10:39 (15/12, 12 h plus tard) | 0/496D320 | 0/4966260 | 2603 | 0/50003E0 |
| 10:47, après les 2 avis 1215 et 1216 | 0/5003558 | 0/4971438 | 2632 | 0/500C0C8 |

Le heartbeat seul n'a fait avancer que `confirmed_flush_lsn`, une fois ; ce sont les événements CDC qui font avancer `restart_lsn` et `catalog_xmin`. Après `CHECKPOINT`, `VACUUM FULL pg_catalog.pg_statistic`, `CHECKPOINT` : `pg_statistic` passe de `base/16392/24610` à `base/16392/24616` (ancien fichier supprimé), xid suivant 2703.

**Couverture Kafka → Bronze avant purge** (`tests/checks/kafka_bronze_coverage.py`, `data/kafka_coverage_before.log`) :

| Partition | Offsets | Messages Kafka | En Bronze | Manquants (utilisateur effacé) | Autres manquants | Checkpoint (lot 14) |
| --- | --- | --- | --- | --- | --- | --- |
| 0 | 0–421 | 422 | 420 | 2 | 0 | 422 |
| 1 | 0–391 | 392 | 391 | 1 | 0 | 392 |
| 2 | 0–405 | 406 | 406 | 0 | 0 | 406 |

**Purge** (`kafka-delete-records.sh`, 22:11, `spark-streaming` arrêté à 22:11:12) : début des partitions 0 / 1 / 2 = 422 / 392 / 0 (avant 0 / 0 / 0), fin inchangée 422 / 392 / 406. Relance à 22:14:24 : 6 requêtes démarrées, 0 ligne `ERROR` / `Exception` / « data loss » / « out of range » dans le log jusqu'au 15/12 10:47.

**Après purge** : 2 avis (`generator --mode single`, 10:40:21–10:40:30) ; 1215 → partition 1 offset 392, 1216 → partition 2 offset 406 (partitions prévues par le hachage murmur2 de la clé, vérifié sur 200 clés existantes : 200/200). Tous deux en Bronze, Silver (`injected_cg`, notes 5 et 4), `gold.fact_review` et `gold.review_predictions` (p_suspect 0,9199 et 0,3367), 0 en quarantaine (`data/kafka_purge_new_reviews.log`). `erased_scan.py` : 28 emplacements, **0 partout, Kafka compris**, `RESULTAT OK` (`data/erased_scan_after_kafka_purge.log`).

**Recherche physique par pseudonyme** (`tests/checks/erased_bytes_scan.py` : suites alphanumériques d'au moins 8 caractères pseudonymisées par HMAC ; contrôle positif : retrouve les 3 événements Kafka connus ; `data/kafka_pg_purge_measures.log`) :

| Fichier | Occurrences |
| --- | --- |
| Kafka `shop.public.reviews-0/…0.log` (segment actif, sous le début logique) | 2 |
| Kafka `shop.public.reviews-1/…0.log` | 1 |
| Kafka `shop.public.reviews-2/…0.log` | 0 |
| WAL `000000010000000000000004` | 7 |
| WAL `000000010000000000000005` | 5 |
| `pg_statistic` (`24616`, après VACUUM FULL) | 1 (ligne morte retenue par `catalog_xmin`) |
| TOAST de `pg_statistic` | 0 |
| Lignes vivantes de `pg_statistic` (`stavalues1..5`) et `pg_stats` des 26 colonnes | 0 |

## Test de bout en bout (échantillon, 2026-12-19)

| Mesure | Valeur | Commande |
| --- | --- | --- |
| Insertion boutique | shop_review_id 16 | `make e2e` (`scripts/e2e.py`, generator `--mode single`) |
| Présence Gold | review_id `152a38885ccfe23ffec1d4a5cb7d3de9658c23220620ada2330e96fcde9f44b6`, model_version 1, scored_by stream | PySpark local sur `gold.fact_review` joint à `silver.reviews` |
| Délai insertion → Gold | 192.2 s | horloge hôte, validation du micro-lot puis lecture Spark unique |
| Micro-lots reviews_aval | 15 → 16 | `ops.stream_metrics` |
