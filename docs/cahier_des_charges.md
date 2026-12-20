# TrustReview AI – Cahier des charges technique

Dec 11, 2026 ·
## Partie A – Fiche de proposition (à remettre pour validation)

**TrustReview AI** est une plateforme Big Data locale, en architecture Lambda sur Delta Lake. Elle détecte les avis clients suspects par classification Spark MLlib, en batch et en temps réel. Les avis signalés sont transmis à des modérateurs humains : une prédiction n'est jamais une preuve de fraude.

| Rubrique | Proposition |
| --- | --- |
| Problème métier | Les faux avis (bots, textes générés, avis rémunérés, campagnes) faussent les notes produits et la confiance des acheteurs. |
| Objectif | Classer chaque avis en *légitime* ou *suspect*, avec un score de 0 à 1. Fournir des indicateurs de fraude par produit, catégorie et période. Traiter les nouveaux avis en quelques secondes. |
| Données réelles | Amazon Reviews 2023 (McAuley Lab, JSON Lines, non étiqueté) : sous-ensemble de 3 à 5 catégories. Fake Reviews Dataset (Salminen et al., 2022, CSV, 40 432 avis étiquetés « original » / « généré par ordinateur »). |
| Données simulées | Base PostgreSQL d'une boutique fictive (produits, avis, décisions de modération), alimentée par un générateur Python qui rejoue des avis réels et injecte des avis générés. |
| Architecture | Lambda : couche batch (Spark sur l'historique, réentraînement) et couche vitesse (Spark Structured Streaming sur Kafka). Médaillon Bronze / Silver / Gold en Delta Lake. Réconciliation par `MERGE` sur un identifiant d'avis unique. |
| Chaîne technique | PostgreSQL → Debezium / Kafka Connect → Kafka → Spark → Delta Lake (Hive Metastore) → Great Expectations → Spark SQL / MLlib → MLflow → Superset et Grafana. Orchestration batch par Airflow. Déploiement Docker Compose. |
| Machine Learning | Classification binaire sur le texte (TF-IDF, n-grammes) et des variables de style et de note. Modèles comparés : régression logistique, Random Forest, Naive Bayes. Métriques : Accuracy, Precision, Recall, F1, AUC-ROC, AUC-PR, matrice de confusion. Aucun résultat n'est annoncé avant expérimentation. |
| Décisionnel | Cube Spark SQL (temps, produit, catégorie, note, statut). Tableau de bord Superset pour les équipes métier et la modération. Supervision Grafana pour l'équipe technique. |
| Gouvernance | Catalogue Hive Metastore, dictionnaire de données, traçabilité par Delta `HISTORY` et identifiants d'exécution Airflow. Pseudonymisation HMAC des identifiants utilisateurs, masquage des données personnelles présentes dans les textes, durées de conservation, procédure d'effacement. |
| Équipe | Membre 1 : ingestion, Lakehouse, qualité, analytics, ML et RGPD. Membre 2 : orchestration, visualisation, supervision, catalogue et rôles. |
| Livrables | Dépôt Git, rapport de 15 à 20 pages, soutenance de 10 à 15 diapositives, démonstration en direct, fiches de contribution. |

**Limites assumées.** Le seul jeu étiqueté qualifie des textes générés par un modèle de langue (GPT-2), pas les avis rémunérés écrits par des humains. Les signaux comportementaux (rafales d'avis, comptes récents) sont donc calculés en règles explicites et non appris. Le taux d'avis suspects mesuré sur Amazon 2023 est un taux de signalement du modèle, pas un taux de fraude réel.

**Faisabilité.** L'ensemble tourne sur un poste de 16 Go de RAM (12 Go alloués à Docker), avec des profils Compose qui démarrent les services par groupe.

# Partie B – Cahier des charges technique

## 1. Contexte, objectifs et périmètre

La plateforme sert deux publics : les modérateurs, qui traitent une file d'avis suspects, et les responsables e-commerce, qui suivent la fraude par produit et catégorie. Une prédiction déclenche un examen humain, jamais une suppression automatique.

### 1.1 Objectifs mesurables

| Id | Objectif | Critère de réussite |
| --- | --- | --- |
| O1 | Ingérer l'historique d'avis | Sous-ensemble Amazon 2023 chargé en Bronze, Silver et Gold, avec comptages réconciliés à chaque couche |
| O2 | Classer les avis | Pipeline MLlib entraîné, évalué sur un jeu de test jamais vu, enregistré dans MLflow |
| O3 | Traiter le flux | Un avis inséré dans PostgreSQL apparaît scoré en Gold en moins de 30 s en démonstration (cible, à mesurer) |
| O4 | Restituer | Tableau de bord Superset de 8 indicateurs, tableau de bord Grafana de 8 indicateurs |
| O5 | Gouverner | Tables documentées dans le catalogue, identifiants pseudonymisés, procédure d'effacement testée |

### 1.2 Périmètre

- **Inclus** : ingestion batch et temps réel, Lakehouse médaillon, qualité, cube décisionnel, classification, MLOps, tableaux de bord, gouvernance, déploiement local.
- **Exclus** : interface web de modération (simulée par des requêtes SQL sur PostgreSQL), collecte réelle sur un site marchand, haute disponibilité, sécurité réseau de production.

### 1.3 Définition opérationnelle d'un avis suspect

Un avis est *suspect* si au moins une des conditions suivantes est vraie :

1. Score du classifieur MLlib ≥ seuil choisi sur le jeu de validation (signal **textuel**).
2. Une règle comportementale explicite se déclenche (signal **comportemental**, voir § 5.9).

Le statut de modération (en attente, fraude confirmée, avis rétabli) est une dimension distincte du statut prédit.

## 2. Sources de données

Les quatre sources sont retenues, chacune pour un rôle précis. Seules les deux premières contiennent des données réelles ; PostgreSQL et Kafka transportent des données simulées construites à partir d'elles.

| Source | Nature | Format | Volume | Accès | Couche |
| --- | --- | --- | --- | --- | --- |
| [Amazon Reviews 2023](https://amazon-reviews-2023.github.io/) | Réelle, non étiquetée | JSON Lines compressé (`.jsonl.gz`), un fichier avis et un fichier métadonnées par catégorie | Corpus complet annoncé à environ 571 M d'avis sur 33 catégories. Projet : échantillon de 1 à 3 M d'avis sur 3 catégories, volume exact mesuré et reporté après téléchargement | Téléchargement HTTP ou Hugging Face (`McAuley-Lab/Amazon-Reviews-2023`) par script | Batch |
| [Fake Reviews Dataset](https://osf.io/tyue9/) | Réelle (textes originaux) et synthétique (textes générés par GPT-2), étiquetée | CSV | 40 432 avis, équilibrés entre les deux classes, 10 catégories Amazon | Téléchargement OSF ou Kaggle, versionné par empreinte SHA-256 | Batch (entraînement) |
| PostgreSQL `shop` | Simulée : catalogue issu des métadonnées Amazon, avis rejoués, décisions de modération | Tables relationnelles | Environ 50 000 produits, flux de 1 à 50 avis/s, quelques centaines de décisions | JDBC ; CDC par Debezium (réplication logique) | Streaming (CDC) et batch (instantané initial) |
| Kafka | Transport des événements CDC | JSON (enveloppe Debezium `before` / `after` / `op` / `ts_ms`) | Celui du générateur ; test de charge à quelques centaines de messages/s | Client Kafka de Spark Structured Streaming | Streaming |

### 2.1 Champs utilisés

| Source | Champs réellement présents et utilisés | Absents (à ne pas supposer) |
| --- | --- | --- |
| Amazon 2023 – avis | `rating`, `title`, `text`, `asin`, `parent_asin`, `user_id`, `timestamp` (ms), `helpful_vote`, `verified_purchase`, `images` | Toute étiquette de fraude ; âge du compte ; adresse IP ; appareil |
| Amazon 2023 – métadonnées | `parent_asin`, `title`, `main_category`, `categories`, `price`, `average_rating`, `rating_number`, `store` | Historique des prix ; vendeur certifié |
| Fake Reviews Dataset | `category`, `rating`, `label` (`CG` = généré, `OR` = original), `text_` | Identifiant utilisateur, date, produit : aucune variable comportementale n'est calculable |
| PostgreSQL | `products`, `reviews` (dont `user_ref`, `created_at`, `source`), `moderation_decisions` | — |

### 2.2 Choix structurants

- **L'étiquette vient uniquement du Fake Reviews Dataset.** Le modèle apprend à reconnaître un texte généré automatiquement. Il ne détecte pas directement un avis rémunéré écrit par un humain.
- **Amazon 2023 sert à l'analytique et au scoring**, pas à l'évaluation : sans étiquette, on n'y mesure ni précision ni rappel. Il fournit en revanche les variables comportementales (fréquence par utilisateur, rafales par produit).
- **Les catégories de l'échantillon Amazon sont choisies parmi celles du Fake Reviews Dataset** (par exemple Pet\_Supplies, Toys\_and\_Games, Sports\_and\_Outdoors) pour limiter l'écart de domaine. Le choix final dépend de la taille des fichiers téléchargés.
- **Le flux temps réel est simulé.** Un générateur Python insère dans PostgreSQL des avis Amazon réservés (période la plus récente, exclue de l'historique) et des avis `CG` du jeu de test. Chaque ligne porte `source = 'replay_amazon' | 'injected_cg' | 'synthetic_burst'` pour distinguer réel et simulé jusqu'en Gold.
- **Licence** : les deux jeux sont diffusés à des fins de recherche ; ils ne sont pas recopiés dans le dépôt Git, qui contient le script de téléchargement et un échantillon de test de quelques milliers de lignes.

## 3. Architecture

L'architecture retenue est **Lambda**, sous une forme simplifiée par Delta Lake : les couches batch et vitesse écrivent dans les mêmes tables et partagent le même code de transformation.

### 3.1 Justification Lambda contre Kappa

| Critère | Lambda (retenue) | Kappa |
| --- | --- | --- |
| Historique volumineux sur fichiers | Lu directement en batch par Spark | Devrait être réinjecté dans Kafka : stockage et temps de rejeu inutiles en local |
| Réentraînement du modèle | Naturellement batch, sur un jeu figé et versionné | Possible mais artificiel |
| Rescoring complet après un nouveau modèle | Un job batch sur Silver | Rejeu complet du journal Kafka |
| Détection temps réel | Couche vitesse Structured Streaming | Idem |
| Inconvénient classique : deux bases de code | Évité : fonctions de transformation communes appelées par le batch et par `foreachBatch` | — |

Kappa serait pertinent si toute la donnée arrivait par Kafka avec une rétention longue. Ici l'historique est un ensemble de fichiers statiques et le modèle se réentraîne périodiquement : Lambda est plus simple et moins coûteux.

### 3.2 Vue d'ensemble

```mermaid
flowchart LR
  subgraph SRC[Sources]
    F[Fichiers Amazon 2023<br/>JSONL.gz]
    FR[Fake Reviews Dataset<br/>CSV]
    PG[(PostgreSQL shop<br/>products, reviews,<br/>moderation_decisions)]
    GEN[Générateur Python]
  end
  GEN -->|INSERT| PG
  PG -->|WAL logique| DBZ[Kafka Connect<br/>Debezium]
  DBZ --> K[(Kafka<br/>shop.public.*)]

  subgraph LH[Lakehouse Delta Lake + Hive Metastore]
    B[Bronze<br/>données brutes]
    S[Silver<br/>nettoyé, validé]
    G[Gold<br/>étoile, features,<br/>prédictions, agrégats]
  end

  F -->|Spark batch| B
  FR -->|Spark batch| B
  K -->|Spark Structured Streaming<br/>couche vitesse| B
  B -->|batch + streaming| S
  S -->|Great Expectations| S
  S --> G

  G -->|features| ML[Spark MLlib<br/>entraînement]
  ML -->|runs, métriques, modèle| MLF[MLflow<br/>tracking + registry]
  MLF -->|modèle champion| SC[Scoring batch<br/>et streaming]
  SC -->|MERGE| G
  G -->|JDBC: avis suspects| PG

  AF[Airflow] -.orchestre le batch.-> B
  AF -.-> S
  AF -.-> G
  AF -.-> ML

  G --> TS[Spark Thrift Server] --> SS[Superset]
  SC -->|métriques de flux| OPS[(PostgreSQL ops)] --> GR[Grafana]
  K --> KE[kafka-exporter] --> PR[Prometheus] --> GR
```

La couche batch suit les flèches pilotées par Airflow. La couche vitesse est un job Spark Structured Streaming permanent, lancé par Docker Compose et non par Airflow.

### 3.3 Couches du médaillon

| Couche | Tables Delta | Règles |
| --- | --- | --- |
| Bronze | `bronze.amazon_reviews_raw`, `bronze.amazon_meta_raw`, `bronze.fake_reviews_raw`, `bronze.cdc_reviews`, `bronze.cdc_products`, `bronze.cdc_moderation` | Ajout seul (append). Contenu d'origine conservé dans `_raw` (chaîne JSON). Colonnes techniques : `_ingested_at`, `_source`, `_source_file` ou `_kafka_topic`/`_kafka_partition`/`_kafka_offset`, `_run_id`. Partitionnement par `_ingest_date`. Aucun filtrage : les lignes illisibles vont aussi en Bronze, avec `_parse_error`. |
| Silver | `silver.reviews`, `silver.products`, `silver.labelled_reviews`, `silver.moderation_decisions`, `silver.quarantine` | Parsing et typage (`timestamp` ms → `TIMESTAMP`, `rating` → `TINYINT`). Normalisation du texte (Unicode NFKC, minuscules dans une colonne dédiée, espaces, HTML retiré). Dédoublonnage sur `review_id`. Valeurs manquantes : texte vide → quarantaine ; titre absent → chaîne vide ; prix absent → `NULL` conservé. Cohérence : note entre 1 et 5, date non future, produit existant. Pseudonymisation de `user_id` et masquage des données personnelles dans le texte. Contrôles Great Expectations. |
| Gold | `gold.dim_date`, `gold.dim_product`, `gold.dim_category`, `gold.dim_rating`, `gold.dim_status`, `gold.fact_review`, `gold.review_predictions`, `gold.features_reviews`, `gold.agg_daily_category`, `gold.agg_product_risk`, `gold.agg_monthly` | Modèle en étoile, tables de features, prédictions horodatées avec version du modèle, agrégats pour les tableaux de bord. |

### 3.4 Identifiant unique et dédoublonnage

Chaque avis reçoit en Silver un identifiant déterministe :

```latex
\text{review\_id} = \text{SHA256}(\text{source\_system} \,\|\, \text{id\_natif})
```

Pour Amazon, l'identifiant natif est `user_id || parent_asin || timestamp` (le jeu ne fournit pas d'identifiant d'avis). Pour PostgreSQL, c'est la clé primaire `reviews.id`. Un avis rejoué depuis Amazon garde `source_system = 'amazon'` et son identifiant natif d'origine : s'il est déjà présent dans l'historique, il est reconnu comme doublon.

### 3.5 Réconciliation batch et streaming dans Gold

Le double comptage est impossible par construction, grâce à quatre règles :

1. **Une seule table de faits par avis.** `gold.fact_review` et `gold.review_predictions` ont `review_id` pour clé. Le batch et le streaming y écrivent par `MERGE INTO` (mise à jour si l'identifiant existe, insertion sinon), jamais par `INSERT` simple.
2. **Priorité explicite.** Chaque prédiction porte `model_version` (entier, numéro de version du Model Registry), `scored_by` (`batch` ou `stream`) et `scored_at`. Le `MERGE` ne remplace une ligne que si la nouvelle version de modèle est supérieure ou égale, et un résultat batch remplace un résultat streaming de même version. Après promotion d'un nouveau modèle, le rescoring batch réaligne tout l'historique.
3. **Les agrégats ne s'additionnent jamais entre couches.** `gold.agg_*` sont recalculés à partir de `gold.fact_review`, qui contient chaque avis une fois. Le streaming n'écrit pas d'agrégats métier.
4. **Idempotence du streaming.** `dropDuplicatesWithinWatermark("review_id")` (Spark 3.5) avec un *watermark* de 1 heure sur la colonne d'horodatage d'événement dans le flux, plus le `MERGE` déjà idempotent, plus les *checkpoints* Spark : un micro-lot rejoué après un redémarrage ne crée pas de doublon.

```sql
MERGE INTO gold.review_predictions AS t
USING batch_predictions AS s
ON t.review_id = s.review_id
WHEN MATCHED AND (s.model_version > t.model_version
               OR (s.model_version = t.model_version AND s.scored_by = 'batch'))
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

Pour l'affichage, Superset lit `gold.fact_review` rafraîchie toutes les heures. Les avis plus récents sont déjà dans cette table, puisque le streaming y fait aussi un `MERGE`.

## 4. Technologies et flux de données

Toutes les technologies demandées par l'énoncé sont retenues. Trois composants légers s'ajoutent pour la supervision : Prometheus, kafka-exporter et blackbox-exporter, car Grafana n'est qu'une couche de visualisation et a besoin d'une source de métriques.

### 4.1 Rôle de chaque composant

| Domaine | Technologie (version indicative) | Fonction précise dans TrustReview AI |
| --- | --- | --- |
| Base relationnelle | PostgreSQL 16 | Base métier `shop` (produits, avis, file et décisions de modération). Instance partagée avec des bases séparées pour Airflow, MLflow, Superset, Hive Metastore et le schéma `ops` des métriques. `wal_level=logical` pour Debezium. |
| Connecteurs / CDC | Kafka Connect + Debezium 2.x (connecteur PostgreSQL, plugin `pgoutput`) | Capture les insertions et mises à jour de `products`, `reviews`, `moderation_decisions` et les publie dans Kafka, sans double écriture applicative. |
| Ingestion | Apache Kafka 3.x en mode KRaft (sans ZooKeeper), 1 broker | Journal des événements, topics `shop.public.reviews` (3 partitions), `shop.public.products`, `shop.public.moderation_decisions`, rétention 7 jours. |
| Traitement distribué | Apache Spark 3.5 (standalone : 1 master, 1 worker) | Jobs batch Bronze → Silver → Gold, job Structured Streaming permanent, entraînement MLlib. |
| Stockage Lakehouse | Delta Lake 3.2 (compatible Spark 3.5) sur volume Docker | Transactions ACID, `MERGE`, voyage dans le temps pour les retraitements, `DELETE` + `VACUUM` pour l'effacement RGPD. |
| Catalogue | Hive Metastore 3.1 standalone, base PostgreSQL | Registre des bases `bronze`, `silver`, `gold` et des tables Delta ; commentaires de colonnes et propriétés de gouvernance. |
| Qualité | Great Expectations (GX Core 1.x) | Suites d'attentes sur Silver, exécutées par Airflow ; rapports Data Docs publiés en HTML. |
| Analytics | Spark SQL + Spark Thrift Server | Cube décisionnel (`CUBE`, `ROLLUP`, `GROUPING SETS`) ; point d'accès JDBC/Hive pour Superset. |
| Machine Learning | Spark MLlib (`pyspark.ml`) | Pipeline de features, entraînement, recherche d'hyperparamètres, scoring batch et streaming. |
| Suivi ML | MLflow 2.x (tracking + Model Registry) | Paramètres, métriques, matrices de confusion, modèles `PipelineModel` ; alias `champion` lu par les jobs de scoring. |
| Orchestration | Apache Airflow (LocalExecutor, base PostgreSQL) | DAG batch quotidien, réentraînement hebdomadaire, vérification de santé du streaming. Ne fait pas tourner le flux continu. |
| Tableau de bord métier | Apache Superset | Indicateurs de fraude pour modérateurs et responsables e-commerce. |
| Supervision | Grafana + Prometheus + kafka-exporter + blackbox-exporter | Débit, latence, retard, erreurs, état des services. |
| Conteneurisation | Docker Compose v2, profils | Démarrage par groupes de services sur un poste étudiant. |

### 4.2 Flux de données

| Flux | De → Vers | Mode | Fréquence | Format |
| --- | --- | --- | --- | --- |
| F1 Historique | Fichiers Amazon → `bronze.amazon_*_raw` | Batch Spark | À l'initialisation, puis par nouveau fichier | JSONL → Delta |
| F2 Jeu étiqueté | CSV → `bronze.fake_reviews_raw` → `silver.labelled_reviews` | Batch Spark | Une fois, versionné | CSV → Delta |
| F3 Avis en temps réel | Générateur → PostgreSQL → Debezium → Kafka → `bronze.cdc_reviews` → `silver.reviews` → scoring → `gold.review_predictions` | Streaming | Micro-lots de 5 s | Ligne SQL → JSON Debezium → Delta |
| F4 Référentiel produits | PostgreSQL → Kafka → `bronze.cdc_products` → `silver.products` | Streaming (Bronze), batch (Silver) | Continu / horaire | Idem |
| F5 Modération sortante | `gold.review_predictions` (suspects) → `shop.moderation_queue` | Batch JDBC et `foreachBatch` | Horaire / micro-lot | Delta → SQL |
| F6 Modération entrante | `shop.moderation_decisions` → Kafka → `silver.moderation_decisions` → `gold.dim_status`, `gold.fact_review` | Streaming puis batch | Continu / horaire | Idem F3 |
| F7 Entraînement | `gold.features_reviews` → MLlib → MLflow | Batch | Hebdomadaire ou manuel | Delta → modèle |
| F8 Restitution | Gold → Thrift Server → Superset ; `ops` + Prometheus → Grafana | Requête | À la demande, rafraîchissement 10 s à 1 h | SQL, PromQL |

Le flux F5 n'est pas capturé par Debezium (la table `moderation_queue` est exclue de la publication) : cela évite une boucle Gold → PostgreSQL → Kafka → Gold.

## 5. Machine Learning avec Spark MLlib

Le modèle est un `PipelineModel` MLlib unique, entraîné sur le Fake Reviews Dataset et appliqué tel quel aux avis Amazon et au flux. Le pipeline embarque tout le prétraitement : batch et streaming produisent donc exactement les mêmes features.

### 5.1 Problème

Classification binaire supervisée : prédire si un avis présente les caractéristiques d'un texte généré automatiquement.

- **Cible** : `label = 1` si `label_source = 'CG'` (généré par ordinateur), `0` si `'OR'` (original).
- **Sortie** : probabilité `p_suspect` dans \[0, 1\] et prédiction binaire au seuil `t` choisi sur la validation.

### 5.2 Variables explicatives

| Groupe | Variables | Disponible dans le jeu étiqueté | Transformation MLlib |
| --- | --- | --- | --- |
| Texte | Tokens unigrammes et bigrammes | Oui | `RegexTokenizer` → `StopWordsRemover` → `NGram(2)` → `CountVectorizer` (vocabulaire 20 000 à 50 000, `minDF=5`) → `IDF` |
| Longueur | Nombre de caractères, nombre de mots, nombre de phrases, longueur moyenne des mots | Oui | Fonctions SQL (`length`, `size(split)`) |
| Style | Diversité lexicale (mots uniques / mots), part de majuscules, nombre de `!` et `?`, part de chiffres, part de pronoms à la première personne | Oui | Fonctions SQL et UDF Pandas vectorisée |
| Note | Note de 1 à 5, indicateur de note extrême (1 ou 5) | Oui | Numérique |
| Catégorie | Catégorie produit | Oui | `StringIndexer(handleInvalid='keep')` → `OneHotEncoder` |
| Comportement | Avis par utilisateur et par jour, rafale d'avis sur un produit, écart à la note moyenne du produit, `verified_purchase`, `helpful_vote` | **Non** | Hors modèle : règles explicites (§ 5.9) |

Les variables numériques passent par `VectorAssembler` puis `StandardScaler` pour la régression logistique. Naive Bayes exige des valeurs positives : il reçoit uniquement le vecteur de comptages textuels (`CountVectorizer`, sans IDF ni standardisation).

### 5.3 Préparation et séparation sans fuite

1. **Dédoublonnage avant découpage** : suppression des textes identiques après normalisation (empreinte SHA-256 du texte normalisé), pour qu'un même texte ne soit pas à la fois en entraînement et en test.
2. **Découpage stratifié** par `label` × `category` : 70 % entraînement, 15 % validation, 15 % test, graine fixe enregistrée dans MLflow.
3. **Ajustement sur l'entraînement seul** : vocabulaire, IDF, indexeurs et standardisation sont des étapes du `Pipeline`, donc appris uniquement sur le jeu d'entraînement.
4. **Test utilisé une seule fois**, pour le modèle final.
5. **Généralisation hors domaine** : évaluation complémentaire *leave-one-category-out* (entraîner sur 9 catégories, tester sur la 10e).
6. **Jeu de démonstration isolé** : les avis `CG` injectés par le générateur proviennent exclusivement du jeu de test.

### 5.4 Modèles candidats

| Modèle | Entrée | Hyperparamètres explorés | Intérêt |
| --- | --- | --- | --- |
| `LogisticRegression` | TF-IDF + numériques standardisées | `regParam` {0.0, 0.01, 0.1}, `elasticNetParam` {0, 0.5} | Référence solide en texte, rapide, coefficients interprétables |
| `RandomForestClassifier` | Numériques + TF-IDF réduit (vocabulaire 5 000) | `numTrees` {50, 100}, `maxDepth` {8, 12} | Interactions non linéaires entre style et note ; plus lent sur vecteurs creux larges |
| `NaiveBayes` (multinomial) | Comptages de tokens | `smoothing` {0.5, 1.0} | Référence textuelle très rapide |

Recherche d'hyperparamètres par `TrainValidationSplit` sur le jeu d'entraînement (plus économe que `CrossValidator` en local). Chaque combinaison est un *run* MLflow imbriqué.

### 5.5 Métriques

| Métrique | Outil MLlib | Lecture métier |
| --- | --- | --- |
| Accuracy | `MulticlassClassificationEvaluator(metricName='accuracy')` | Peu informative si les classes sont déséquilibrées |
| Precision (classe suspecte) | `metricName='precisionByLabel'`, `metricLabel=1` | Part des avis signalés réellement générés : charge inutile des modérateurs |
| Recall (classe suspecte) | `metricName='recallByLabel'`, `metricLabel=1` | Part des avis générés détectés |
| F1 (classe suspecte) | `metricName='fMeasureByLabel'`, `metricLabel=1` | Compromis des deux |
| AUC-ROC | `BinaryClassificationEvaluator(metricName='areaUnderROC')` | Qualité du classement, indépendante du seuil |
| AUC-PR | `metricName='areaUnderPR'` | Plus fidèle que l'AUC-ROC quand la classe suspecte est rare |
| Matrice de confusion | `MulticlassMetrics.confusionMatrix()` ou `groupBy(label, prediction)` | Enregistrée en image et en JSON dans MLflow |

### 5.6 Déséquilibre des classes

Le Fake Reviews Dataset est équilibré à 50/50, alors qu'en production les avis frauduleux sont minoritaires. Trois mesures :

- **Pondération** (`weightCol`) testée sur une variante d'entraînement sous-échantillonnée à 10 % de classe suspecte, pour simuler une prévalence réaliste.
- **Choix du seuil** sur la validation : le seuil retenu maximise le F1, ou garantit une précision minimale fixée avec les modérateurs (par exemple 0,80) pour maîtriser leur charge.
- **Rapport systématique de l'AUC-PR** et de la précision à rappel fixé, en plus de l'accuracy.

### 5.7 Sélection du modèle final

Critère principal : F1 de la classe suspecte sur la validation. Critères secondaires, dans l'ordre : AUC-PR, latence de scoring par micro-lot, interprétabilité. À performances proches (écart de F1 inférieur à 0,01), la régression logistique est préférée : elle est plus rapide en streaming et ses coefficients justifient un signalement auprès d'un modérateur. Le choix réel sera fait après expérimentation et justifié dans le rapport ; aucune performance n'est promise ici.

Portail de qualité avant promotion en `champion` : le candidat doit battre le champion actuel sur le jeu de test figé, et dépasser un plancher fixé par l'équipe après la première expérimentation.

### 5.8 Pipeline de référence

```python
from pyspark.ml import Pipeline
from pyspark.ml.feature import (RegexTokenizer, StopWordsRemover, NGram, CountVectorizer,
    IDF, SQLTransformer, StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler)
from pyspark.ml.classification import LogisticRegression

num_cols = ["n_chars", "n_words", "n_sentences", "avg_word_len", "lexical_diversity",
            "upper_ratio", "n_exclam", "digit_ratio", "first_person_ratio",
            "rating", "is_extreme_rating"]

stages = [
    SQLTransformer(statement=STYLE_FEATURES_SQL),   # calcule num_cols depuis text_clean
    RegexTokenizer(inputCol="text_clean", outputCol="tokens", pattern="\\W+"),
    StopWordsRemover(inputCol="tokens", outputCol="tokens_f"),
    NGram(n=2, inputCol="tokens_f", outputCol="bigrams"),
    SQLTransformer(statement="SELECT *, concat(tokens_f, bigrams) AS terms FROM __THIS__"),
    CountVectorizer(inputCol="terms", outputCol="tf", vocabSize=30000, minDF=5),
    IDF(inputCol="tf", outputCol="tfidf"),
    StringIndexer(inputCol="category", outputCol="cat_idx", handleInvalid="keep"),
    OneHotEncoder(inputCols=["cat_idx"], outputCols=["cat_ohe"]),
    VectorAssembler(inputCols=num_cols, outputCol="num_vec"),
    StandardScaler(inputCol="num_vec", outputCol="num_scaled"),
    VectorAssembler(inputCols=["tfidf", "num_scaled", "cat_ohe"], outputCol="features"),
    # train_df contient une colonne w : 1.0 par défaut, poids de classe pour la variante déséquilibrée (§ 5.6)
    LogisticRegression(featuresCol="features", labelCol="label", weightCol="w"),
]
model = Pipeline(stages=stages).fit(train_df)
```

### 5.9 Signaux comportementaux (règles, non appris)

Calculés en Gold sur Amazon 2023 et sur le flux, faute d'étiquettes pour les apprendre. Les seuils sont des paramètres, fixés après observation des distributions (percentile 99).

| Règle | Définition | Colonne |
| --- | --- | --- |
| R1 Rafale produit | Nombre d'avis sur un produit dans une fenêtre de 10 min supérieur au percentile 99 de ce produit | `flag_burst` |
| R2 Utilisateur prolifique | Plus de N avis le même jour pour un même `user_id` pseudonymisé | `flag_user_rate` |
| R3 Note déviante en masse | Note 5 ou 1 alors que la moyenne produit est à plus de 2 points, dans une rafale | `flag_rating_dev` |

Ces règles alimentent `is_suspect` et sont affichées séparément du score ML. Le modérateur voit ainsi pourquoi un avis est signalé.

### 5.10 Limites à documenter

- Écart de domaine : textes générés par GPT-2 contre textes générés par des modèles récents. Test de robustesse facultatif : un petit jeu étiqueté *synthétique* produit avec un modèle récent, déclaré comme tel.
- Le taux d'avis signalés sur Amazon 2023 n'est pas un taux de fraude réel.
- Un biais possible contre les avis courts ou non natifs en anglais est à vérifier en comparant le taux de signalement par tranche de longueur.

## 6. Cube décisionnel Spark SQL

Le cube repose sur un schéma en étoile en Gold : une table de faits au grain de l'avis et cinq dimensions. Les agrégats matérialisés sont reconstruits chaque heure par Airflow.

### 6.1 Schéma en étoile

```mermaid
erDiagram
  fact_review }o--|| dim_date : date_key
  fact_review }o--|| dim_product : product_key
  fact_review }o--|| dim_category : category_key
  fact_review }o--|| dim_rating : rating
  fact_review }o--|| dim_status : status_key
  fact_review {
    string review_id PK
    int date_key FK
    string product_key FK
    int category_key FK
    tinyint rating FK
    int status_key FK
    string user_pseudo_id
    double p_suspect
    boolean is_suspect_ml
    boolean flag_burst
    boolean is_suspect
    string source_system
    int model_version
    timestamp review_ts
  }
  dim_date { int date_key PK
    date date
    int year
    int month
    int week
    string day_of_week }
  dim_product { string product_key PK
    string parent_asin
    string title
    string store
    double price }
  dim_category { int category_key PK
    string main_category }
  dim_rating { tinyint rating PK
    string rating_label }
  dim_status { int status_key PK
    string predicted_status
    string moderation_status }
```

`dim_status` croise le statut prédit (*légitime*, *suspect*) et le statut de modération (*non examiné*, *en attente*, *fraude confirmée*, *avis rétabli*).

### 6.2 Mesures

| Mesure | Définition |
| --- | --- |
| Nombre total d'avis | `COUNT(*)` |
| Avis suspects | `SUM(CAST(is_suspect AS INT))` |
| Avis légitimes | `COUNT(*) - SUM(CAST(is_suspect AS INT))` |
| Taux d'avis suspects | Avis suspects / total |
| Répartition par catégorie | Part de chaque catégorie dans les avis suspects |
| Évolution temporelle | Suspects par jour ou mois, variation par rapport à la période précédente |
| Produits à risque | Taux de suspects par produit, avec un minimum d'avis pour éviter les taux sur 2 ou 3 avis |
| Taux de confirmation | Fraudes confirmées / avis examinés : mesure la précision observée en production |

### 6.3 Requêtes

**Cube complet catégorie × mois × note** (matérialisé dans `gold.cube_reviews`) :

```sql
CREATE OR REPLACE TABLE gold.cube_reviews USING DELTA AS
SELECT c.main_category, d.year, d.month, f.rating,
       GROUPING_ID(c.main_category, d.year, d.month, f.rating) AS gid,
       COUNT(*)                                   AS n_reviews,
       SUM(CAST(f.is_suspect AS INT))             AS n_suspect,
       COUNT(*) - SUM(CAST(f.is_suspect AS INT))  AS n_legit,
       ROUND(AVG(CAST(f.is_suspect AS INT)), 4)   AS suspect_rate
FROM gold.fact_review f
JOIN gold.dim_category c ON f.category_key = c.category_key
JOIN gold.dim_date d     ON f.date_key = d.date_key
GROUP BY CUBE (c.main_category, (d.year, d.month), f.rating);
```

**Indicateurs globaux** :

```sql
SELECT COUNT(*) AS total_reviews,
       SUM(CAST(is_suspect AS INT)) AS suspect_reviews,
       COUNT(*) - SUM(CAST(is_suspect AS INT)) AS legit_reviews,
       ROUND(100 * AVG(CAST(is_suspect AS INT)), 2) AS suspect_rate_pct
FROM gold.fact_review;
```

**Répartition des suspects par catégorie** :

```sql
SELECT c.main_category,
       SUM(CAST(f.is_suspect AS INT)) AS n_suspect,
       ROUND(100 * SUM(CAST(f.is_suspect AS INT))
             / SUM(SUM(CAST(f.is_suspect AS INT))) OVER (), 2) AS share_of_suspects_pct
FROM gold.fact_review f
JOIN gold.dim_category c USING (category_key)
GROUP BY c.main_category
ORDER BY n_suspect DESC;
```

**Évolution mensuelle et variation** :

```sql
WITH m AS (
  SELECT d.year, d.month,
         COUNT(*) AS n_reviews,
         SUM(CAST(f.is_suspect AS INT)) AS n_suspect
  FROM gold.fact_review f JOIN gold.dim_date d USING (date_key)
  GROUP BY d.year, d.month)
SELECT year, month, n_reviews, n_suspect,
       ROUND(n_suspect / n_reviews, 4) AS suspect_rate,
       n_suspect - LAG(n_suspect) OVER (ORDER BY year, month) AS delta_vs_prev_month
FROM m ORDER BY year, month;
```

**Produits à taux élevé d'avis suspects** (au moins 30 avis) :

```sql
SELECT * FROM (
  SELECT p.parent_asin, p.title, c.main_category,
         COUNT(*) AS n_reviews,
         SUM(CAST(f.is_suspect AS INT)) AS n_suspect,
         ROUND(AVG(CAST(f.is_suspect AS INT)), 3) AS suspect_rate,
         DENSE_RANK() OVER (PARTITION BY c.main_category
                            ORDER BY AVG(CAST(f.is_suspect AS INT)) DESC) AS rank_in_category
  FROM gold.fact_review f
  JOIN gold.dim_product p  USING (product_key)
  JOIN gold.dim_category c USING (category_key)
  GROUP BY p.parent_asin, p.title, c.main_category
  HAVING COUNT(*) >= 30
) WHERE rank_in_category <= 10
ORDER BY main_category, rank_in_category;
```

**Répartition par note et statut, avec sous-totaux** :

```sql
SELECT COALESCE(CAST(f.rating AS STRING), 'Toutes') AS rating,
       COALESCE(s.predicted_status, 'Tous') AS predicted_status,
       COUNT(*) AS n_reviews
FROM gold.fact_review f JOIN gold.dim_status s USING (status_key)
GROUP BY ROLLUP (f.rating, s.predicted_status)
ORDER BY f.rating, s.predicted_status;
```

**Comparaison de deux périodes** (trimestre courant contre précédent, par catégorie) :

```sql
SELECT c.main_category,
       AVG(CASE WHEN d.date >= add_months(current_date(), -3)
                THEN CAST(f.is_suspect AS INT) END) AS rate_last_3m,
       AVG(CASE WHEN d.date <  add_months(current_date(), -3)
                 AND d.date >= add_months(current_date(), -6)
                THEN CAST(f.is_suspect AS INT) END) AS rate_prev_3m
FROM gold.fact_review f
JOIN gold.dim_date d USING (date_key)
JOIN gold.dim_category c USING (category_key)
GROUP BY c.main_category;
```

Sur l'historique Amazon, `current_date()` est remplacé par la date maximale des données, paramètre du rapport Superset.

## 7. MLOps et orchestration

Airflow orchestre uniquement les traitements batch. Le flux continu Kafka → Delta est un job Spark Structured Streaming permanent, dans son propre conteneur (`spark-streaming`, `restart: unless-stopped`). Airflow se contente de vérifier sa santé.

### 7.1 Répartition batch et streaming

| Traitement | Moteur | Déclenchement |
| --- | --- | --- |
| Kafka → Bronze CDC → Silver → scoring → Gold (`MERGE`) | Spark Structured Streaming, micro-lots de 5 s, checkpoints sur volume | Permanent, démarré par Docker Compose |
| Fichiers → Bronze, Silver complet, Great Expectations, Gold, agrégats | Spark batch | DAG `trustreview_batch`, toutes les heures et chaque nuit à 02:00 |
| Features, entraînement, évaluation, MLflow, rescoring | Spark batch MLlib | Branche du même DAG, le dimanche ou sur déclenchement manuel |
| Contrôle du flux | Airflow `PythonSensor` sur `ops.stream_heartbeat`, puis tâche de relance du job de streaming s'il est arrêté | DAG `trustreview_stream_watchdog`, toutes les 5 min |

### 7.2 DAG `trustreview_batch`

```mermaid
flowchart LR
  A[check_sources] --> B1[bronze_ingest_files]
  A --> B2[bronze_compact_cdc]
  B1 --> C[silver_transform]
  B2 --> C
  C --> D[gx_validate_silver]
  D --> E[gold_build_star]
  E --> F[gold_build_features]
  F --> R{should_retrain}
  R -->|non| P[batch_score]
  R -->|oui| T1[train_logreg]
  R -->|oui| T2[train_random_forest]
  R -->|oui| T3[train_naive_bayes]
  T1 --> V[evaluate_and_compare]
  T2 --> V
  T3 --> V
  V --> M[register_model_mlflow]
  M --> P
  P --> G[gold_aggregates]
  G --> Q[publish_moderation_queue]
  Q --> N[refresh_catalog_and_docs]
```

| Tâche | Opérateur | Entrée → sortie | Remarque |
| --- | --- | --- | --- |
| `check_sources` | `PythonOperator` | Dossier `data/landing`, statut du connecteur Debezium (API REST) | Échec si Debezium est `FAILED` |
| `bronze_ingest_files` | `SparkSubmitOperator` | JSONL, CSV → `bronze.*_raw` | Fichiers déjà chargés ignorés (registre `ops.ingested_files`) |
| `bronze_compact_cdc` | `SparkSubmitOperator` | `OPTIMIZE` sur `bronze.cdc_*` | Limite les petits fichiers produits par le streaming |
| `silver_transform` | `SparkSubmitOperator` | Bronze → `silver.*` par `MERGE` | Incrémental sur `_ingest_date` |
| `gx_validate_silver` | `PythonOperator` (GX + Spark) | `silver.*` → rapport Data Docs | Échec bloquant si une attente critique échoue ; lignes rejetées en `silver.quarantine` |
| `gold_build_star` | `SparkSubmitOperator` | Silver → dimensions et `fact_review` | `MERGE` sur `review_id` |
| `gold_build_features` | `SparkSubmitOperator` | Silver → `gold.features_reviews` et signaux comportementaux |  |
| `should_retrain` | `BranchPythonOperator` | `logical_date` (dimanche **et** heure 02:00), paramètre `force_retrain` | Sans le test de l'heure, le DAG horaire réentraînerait 24 fois le dimanche |
| `train_*` (3 en parallèle) | `SparkSubmitOperator` | Features étiquetées → run MLflow | `pool` Airflow `spark_heavy` de taille 1 pour ne pas saturer le worker |
| `evaluate_and_compare` | `PythonOperator` (client MLflow) | Runs → meilleur candidat | Critères du § 5.7 |
| `register_model_mlflow` | `PythonOperator` | Candidat → Model Registry | Alias `challenger`, puis `champion` si le portail de qualité est franchi |
| `batch_score` | `SparkSubmitOperator` | `models:/trustreview-classifier@champion` + Silver → `gold.review_predictions` | Rescoring complet si le champion a changé, sinon avis non scorés uniquement |
| `gold_aggregates` | `SparkSubmitOperator` | `fact_review` → `gold.agg_*`, `gold.cube_reviews` |  |
| `publish_moderation_queue` | `SparkSubmitOperator` (JDBC) | Nouveaux suspects → `shop.moderation_queue` | Insertion idempotente (`ON CONFLICT DO NOTHING`) |
| `refresh_catalog_and_docs` | `PythonOperator` | `DESCRIBE` des tables → `docs/data_dictionary.md` |  |

Après la branche, \`batch\_score\` porte \`trigger\_rule='none\_failed\_min\_one\_success'\`, sans quoi il serait ignoré lorsque la branche ML est sautée. Paramètres communs : `retries=2`, `retry_delay=5 min`, `max_active_runs=1`, `catchup=False`. Planification : `@hourly` pour la chaîne Bronze → Gold, la branche ML n'étant ouverte que le dimanche à 02:00.

### 7.3 MLflow

| Élément enregistré | Contenu |
| --- | --- |
| Expérience | `trustreview-classification` |
| Paramètres | Modèle, hyperparamètres, taille du vocabulaire, seuil, graine, version Delta du jeu d'entraînement (`VERSION AS OF`), empreinte SHA-256 du CSV source |
| Métriques | Accuracy, precision, recall, F1, AUC-ROC, AUC-PR sur validation et test ; durée d'entraînement ; latence de scoring pour 10 000 avis |
| Artefacts | Matrice de confusion (PNG, JSON), courbes ROC et PR, top 30 des coefficients (régression logistique) ou importances (Random Forest), `PipelineModel` via `mlflow.spark.log_model` |
| Registry | Modèle `trustreview-classifier`, alias `champion` et `challenger` |

Le job de streaming charge `models:/trustreview-classifier@champion` au démarrage et vérifie l'alias toutes les 10 min dans `foreachBatch`. Si la version a changé, il recharge le modèle sans redémarrer le flux. Aucune donnée personnelle n'est enregistrée dans MLflow : seulement des références de version de table.

## 8. Tableaux de bord et supervision

Deux interfaces distinctes : Superset répond aux questions métier sur les données Gold, Grafana surveille la santé technique de la chaîne en temps réel.

### 8.1 Superset – « TrustReview – Fraude aux avis »

Connexion : Spark Thrift Server (`hive://spark-thrift:10000/gold`, pilote PyHive). Filtres globaux : période, catégorie, source (réel / simulé), statut de modération.

| Graphique | Type Superset | Jeu de données |
| --- | --- | --- |
| Avis analysés | Big Number | `gold.fact_review` |
| Avis suspects et taux | Big Number avec ligne de tendance | `gold.agg_daily_category` |
| Évolution mensuelle du taux | Line Chart (mois) avec comparaison à N-1 (*time comparison*) | `gold.agg_monthly` |
| Top 10 des produits à risque | Table triée, minimum 30 avis | `gold.agg_product_risk` |
| Catégories les plus touchées | Bar Chart horizontal | `gold.agg_daily_category` |
| Répartition par note | Bar Chart empilé légitime / suspect par note de 1 à 5 | `gold.cube_reviews` |
| Comparaison de périodes | Table (trimestre courant contre précédent) | Requête SQL Lab du § 6.3 |
| File de modération | Table des suspects non examinés, triée par score | `gold.fact_review` filtré |

Le tableau de bord compte 8 graphiques. Les avis légitimes et l'évolution quotidienne sont lisibles dans le Big Number « Avis suspects et taux » et sa ligne de tendance. Chaque graphique affiche la mention « signalé par le modèle, non confirmé », sauf le taux de fraudes confirmées. Cache Superset : 10 min.

### 8.2 Grafana – « TrustReview – Pipeline temps réel »

Point délicat : Spark Structured Streaming stocke ses offsets Kafka dans ses checkpoints, pas dans un groupe de consommateurs. Le retard de consommation ne peut donc pas être lu par `kafka-exporter`. Il est lu dans les métriques de la source Kafka de Spark (`avgOffsetsBehindLatest`, `maxOffsetsBehindLatest`).

**Collecte** : un `StreamingQueryListener` Python écrit, à chaque micro-lot, une ligne dans `ops.stream_metrics` (PostgreSQL). Prometheus interroge kafka-exporter, l'endpoint Prometheus natif de Spark et blackbox-exporter toutes les 15 s.

| Panneau | Source | Calcul |
| --- | --- | --- |
| Messages produits par topic | Prometheus (kafka-exporter) | `rate(kafka_topic_partition_current_offset[1m])` |
| Avis consommés et traités | `ops.stream_metrics` | `SUM(num_input_rows)` par minute et `processed_rows_per_second` |
| Latence de bout en bout | `ops.stream_metrics` | p50 et p95 de `gold_written_at - kafka_timestamp`, calculés dans `foreachBatch` |
| Erreurs d'ingestion | `ops.stream_metrics`, `silver.quarantine` (compteur exporté dans `ops`) | Lignes `_parse_error` et lignes en quarantaine par minute ; tâches Debezium en échec |
| Retard de consommation | `ops.stream_metrics` | `max_offsets_behind_latest` |
| Temps de traitement Spark | `ops.stream_metrics`, `ops.batch_runs` | `batch_duration_ms` du flux ; durée des jobs batch écrite par Airflow |
| État des services | Prometheus (blackbox-exporter) | `probe_success` des endpoints santé : Kafka Connect, Spark, Airflow, MLflow, Superset, Thrift (TCP), PostgreSQL (TCP), Kafka (TCP) |
| Prédictions produites | `ops.stream_metrics` | `SUM(n_predictions)` et `SUM(n_suspect)` par minute |

Alertes Grafana : retard supérieur à 1 000 messages pendant 2 min, aucun micro-lot depuis 2 min, service hors ligne, latence p95 au-dessus de 30 s.

```sql
-- Table de métriques alimentée par le listener
CREATE TABLE ops.stream_metrics (
  batch_id BIGINT, query_name TEXT, ts TIMESTAMPTZ,
  num_input_rows BIGINT, input_rows_per_second DOUBLE PRECISION,
  processed_rows_per_second DOUBLE PRECISION, batch_duration_ms BIGINT,
  max_offsets_behind_latest BIGINT, n_predictions INT, n_suspect INT,
  n_parse_errors INT, latency_p50_ms INT, latency_p95_ms INT,
  PRIMARY KEY (query_name, batch_id));
```

## 9. Gouvernance, sécurité et RGPD

Un avis public reste une donnée personnelle dès qu'il se rattache à une personne identifiable : par un identifiant, même pseudonyme, ou par son contenu (nom, ville, situation personnelle). Sa publication ne l'exempte pas du RGPD. Une donnée pseudonymisée reste elle aussi une donnée personnelle ; seule l'anonymisation irréversible fait sortir du règlement.

### 9.1 Catalogue et documentation

- **Hive Metastore** : bases `bronze`, `silver`, `gold`, `ops`. Chaque table porte un `COMMENT` et des propriétés :

```sql
ALTER TABLE silver.reviews SET TBLPROPERTIES (
  'layer' = 'silver', 'owner' = 'membre1', 'contains_pii' = 'pseudonymised',
  'retention_days' = '730', 'source' = 'amazon_2023,shop_cdc');
ALTER TABLE silver.reviews ALTER COLUMN user_pseudo_id
  COMMENT 'HMAC-SHA256(user_id, clé secrète) - non réversible sans la clé';
```

- **Dictionnaire de données** `docs/data_dictionary.md`, régénéré par Airflow depuis `DESCRIBE TABLE EXTENDED` : couche, colonnes, types, description, donnée personnelle oui ou non, propriétaire.
- **Contrats de schéma** (`contracts/*.yaml`) pour les tables Silver et Gold, partagés par les deux membres.

### 9.2 Traçabilité

| Niveau | Mécanisme |
| --- | --- |
| Ligne | Colonnes `_source`, `_source_file` ou offset Kafka, `_ingested_at`, `_run_id` (identifiant d'exécution Airflow ou du micro-lot) conservées jusqu'en Gold |
| Table | `DESCRIBE HISTORY` Delta : opération, horodatage, paramètres de chaque écriture ; retour arrière par `RESTORE` |
| Pipeline | Graphe du DAG Airflow et journaux des tâches ; schéma de lignage du § 4.2 dans le rapport |
| Modèle | Run MLflow lié à la version Delta du jeu d'entraînement ; `model_version` sur chaque prédiction |

OpenLineage (fournisseur Airflow) est une extension possible, non retenue pour ne pas ajouter de service.

### 9.3 Rôles et accès

| Rôle | Accès |
| --- | --- |
| Ingénieur données | Lecture et écriture sur toutes les couches ; seul rôle avec accès à Bronze |
| Data scientist | Lecture Silver et Gold, écriture MLflow |
| Modérateur | Superset (tableau de bord et file de modération) ; PostgreSQL rôle `moderator` : `SELECT` sur `moderation_queue`, `INSERT` sur `moderation_decisions` |
| Responsable e-commerce | Superset, tableau de bord en lecture seule, agrégats sans texte d'avis ni identifiant |
| Exploitation | Grafana, Airflow |

Mise en œuvre : rôles PostgreSQL dédiés (`debezium` avec l'attribut `REPLICATION` et le droit SELECT sur les seules tables publiées), rôles Superset (Admin, Alpha, Gamma personnalisés), RBAC Airflow, rôles Grafana Viewer et Editor. Le Lakehouse local n'a pas de contrôle d'accès fin : la restriction sur Bronze repose sur le fait que seul le compte Spark technique y accède, et que le Thrift Server n'expose que la base `gold`.

### 9.4 Protection et minimisation

- **Pseudonymisation** en Silver : `user_pseudo_id = HMAC-SHA256(user_id, clé)`. La clé vit dans `.env` (exclu de Git) et dans un *Docker secret* ; elle n'est jamais écrite dans une table ni dans MLflow. Un hachage simple sans clé serait réversible par dictionnaire.
- **Masquage dans le texte** : adresses e-mail, numéros de téléphone et URL remplacés par `<EMAIL>`, `<PHONE>`, `<URL>` (expressions régulières testées). Les noms propres ne sont pas détectés de façon fiable : limite documentée.
- **Minimisation** : Gold ne contient ni `user_id` en clair ni images ; seuls les champs du § 2.1 sont conservés ; les agrégats Superset destinés aux responsables ne contiennent pas de texte.
- **Chiffrement** : en local, volumes non chiffrés et réseau Docker interne ; secrets hors dépôt. Cible en production, documentée sans être mise en œuvre : TLS et SASL pour Kafka, TLS PostgreSQL, chiffrement des disques ou du stockage objet.

### 9.5 Conservation et effacement

| Donnée | Durée proposée | Justification |
| --- | --- | --- |
| Topics Kafka | 7 jours | Rejeu en cas d'incident |
| Bronze (contient `user_id` en clair) | 6 mois | Retraitements ; accès restreint |
| Silver et Gold pseudonymisés | 24 mois | Analyse de tendances |
| Décisions de modération | 36 mois | Preuve en cas de contestation |
| Agrégats sans identifiant | Illimitée | Données anonymes |

Ces durées sont des propositions à valider. Un DAG mensuel `trustreview_retention` les applique par `DELETE` sur la date d'ingestion, suivi de `VACUUM`.

**Droit à l'effacement** : une demande est enregistrée dans `ops.erasure_requests`. Le DAG `trustreview_erasure` calcule le pseudonyme, exécute `DELETE` dans Bronze, Silver, Gold et PostgreSQL, puis `VACUUM` avec une rétention réduite. Sans `VACUUM`, la ligne resterait lisible par voyage dans le temps. Le modèle n'est pas réentraîné pour une seule suppression ; il le sera au cycle hebdomadaire suivant.

### 9.6 Principes RGPD appliqués

- **Finalité** : détection de fraude aux avis et pilotage de la modération, rien d'autre.
- **Base légale envisagée** : intérêt légitime de la plateforme à lutter contre la fraude, avec mise en balance documentée.
- **Pas de décision entièrement automatisée** (article 22) : aucun avis n'est supprimé sans décision d'un modérateur.
- **Analyse d'impact (AIPD)** : recommandée en contexte réel (traitement à grande échelle, évaluation automatisée) ; une version simplifiée figure dans le rapport.
- **Transparence** : la mention d'information aux auteurs d'avis est hors périmètre technique mais signalée.

## 10. Répartition du trinôme

Les trois membres travaillent en parallèle dès la semaine 2, grâce à des contrats d'interface figés en semaine 1 et à des échantillons de données partagés. Chacun porte environ un tiers de la charge et présente sa partie en soutenance.

| Membre | Périmètre | Livrables techniques |
| --- | --- | --- |
| **Membre 1** – Ingestion, Lakehouse, qualité | Kafka, Kafka Connect, Debezium, schéma PostgreSQL `shop`, générateur, Bronze / Silver / Gold (étoile), Delta Lake, Hive Metastore, Great Expectations, job de streaming (lecture Kafka, Bronze, Silver) | `docker-compose.yml` (cœur), `jobs/bronze_*.py`, `jobs/silver_*.py`, `jobs/gold_star.py`, `jobs/stream_reviews.py`, `quality/` (suites GX), `connect/debezium-shop.json` |
| **Membre 2** – Analytics et ML | Spark SQL, cube, features, pipeline MLlib, évaluation, règles comportementales, fonction de scoring appelée par le streaming | `jobs/gold_features.py`, `ml/train.py`, `ml/evaluate.py`, `ml/score.py`, `sql/cube/*.sql`, carnet d'analyse exploratoire |
| **Membre 3** – Orchestration, visualisation, gouvernance | Airflow, MLflow (serveur, registry, promotion), Superset, Grafana, Prometheus, listener de métriques, catalogue, rôles, RGPD (pseudonymisation, effacement, conservation) | `dags/*.py`, `monitoring/` (tableaux de bord JSON, configuration Prometheus), `superset/` (export du tableau de bord), `governance/`, `docs/data_dictionary.md` |

### 10.1 Contrats d'interface (semaine 1, communs)

| Contrat | Producteur → consommateurs | Contenu |
| --- | --- | --- |
| C1 Schéma `silver.reviews` | M1 → M2, M3 | Colonnes, types, clé `review_id`, colonnes techniques |
| C2 Schéma `gold.features_reviews` et `gold.review_predictions` | M2 → M1 (streaming), M3 | Colonnes, `model_version`, `scored_by` |
| C3 Signature de scoring | M2 → M1 | `score(df: DataFrame, model) -> DataFrame` ajoutant `p_suspect`, `is_suspect_ml` |
| C4 Commandes des jobs | M1, M2 → M3 | Point d'entrée `spark-submit`, arguments, codes de retour |
| C5 Schéma `ops.*` | M3 → M1, M2 | Tables de métriques et de journaux |
| C6 Fonction de pseudonymisation | M3 → M1 | `pseudonymise(col, key) -> Column` |

### 10.2 Travail en parallèle

```mermaid
flowchart LR
  C[S1 : contrats C1 à C6<br/>+ échantillon 10 000 lignes<br/>+ Docker Compose minimal] --> M1[M1 : Kafka, Debezium,<br/>Bronze, Silver réels]
  C --> M2[M2 : ML sur le CSV<br/>étiqueté, en local]
  C --> M3[M3 : DAG avec tâches factices,<br/>tableaux de bord sur Gold d'exemple]
  M1 --> I[S5 : intégration<br/>bout en bout]
  M2 --> I
  M3 --> I
```

- M2 n'attend pas le pipeline : le Fake Reviews Dataset est un CSV autonome, et le cube se développe sur un Gold d'exemple généré depuis l'échantillon.
- M3 n'attend ni les jobs ni le modèle : les tâches Airflow appellent des scripts factices respectant C4 ; Superset et Grafana se construisent sur des tables d'exemple respectant C1, C2 et C5.
- M1 intègre le scoring par la signature C3, d'abord avec un modèle factice qui renvoie un score aléatoire.
- Revue croisée : chaque *pull request* est relue par un autre membre ; une réunion d'intégration de 30 min a lieu chaque semaine.

## 11. Déploiement Docker Compose

La plateforme compte 15 conteneurs permanents et un générateur à la demande, répartis en 5 profils Compose ; un poste de 16 Go de RAM et 8 cœurs suffit si Docker dispose de 12 Go. Les estimations de mémoire ci-dessous sont des ordres de grandeur, à mesurer avec `docker stats` en semaine 2.

### 11.1 Services

| Service | Image (base) | Rôle | Ports hôte | Profil | RAM estimée | Dépend de |
| --- | --- | --- | --- | --- | --- | --- |
| `postgres` | `postgres:16` | Base `shop` et bases techniques (airflow, mlflow, superset, metastore, ops) | 5432 | core | 0,5 Go | — |
| `kafka` | `apache/kafka` (KRaft) | Broker unique | 9092 | core | 1 Go | — |
| `kafka-connect` | `quay.io/debezium/connect` | Debezium PostgreSQL | 8083 | core | 1 Go | kafka, postgres |
| `hive-metastore` | `apache/hive:3.1.3` (`SERVICE_NAME=metastore`) + pilote JDBC PostgreSQL | Catalogue | 9083 | core | 0,5 Go | postgres |
| `spark-master` | Image Spark 3.5 + Delta + GX + MLflow (construite) | Maître standalone | 7077, 8080 | core | 0,5 Go | — |
| `spark-worker` | Idem | Exécuteurs : 6 cœurs, 3 Go | 8081 | core | 3,5 Go | spark-master |
| `spark-streaming` | Idem | Driver du job de streaming permanent (`cores.max=2`) | 4040 | core | 1 Go | kafka, hive-metastore, spark-worker, mlflow |
| `spark-thrift` | Idem | Thrift Server pour Superset (`cores.max=1`) | 10000, 4041 | bi | 1 Go | hive-metastore, spark-worker |
| `airflow` | `apache/airflow` + client Spark et Java (construite) | `airflow standalone` : ordonnanceur et interface en un conteneur | 8082 | orchestration | 1,5 Go | postgres, spark-master |
| `mlflow` | Image Python + `mlflow` | Tracking et registry, artefacts sur volume | 5000 | core | 0,3 Go | postgres |
| `superset` | `apache/superset` + PyHive | Tableau de bord métier | 8088 | bi | 1 Go | postgres, spark-thrift |
| `prometheus` | `prom/prometheus` | Collecte des métriques | 9090 | monitoring | 0,3 Go | — |
| `kafka-exporter` | `danielqsj/kafka-exporter` | Métriques des topics | 9308 | monitoring | 0,05 Go | kafka |
| `blackbox-exporter` | `prom/blackbox-exporter` | Sondes de santé HTTP et TCP | 9115 | monitoring | 0,05 Go | — |
| `grafana` | `grafana/grafana` | Supervision, tableaux de bord provisionnés | 3000 | monitoring | 0,2 Go | prometheus, postgres |
| `generator` | Image Python | Rejoue et injecte des avis, à la demande (`docker compose run --rm generator`) | — | tools | 0,1 Go | postgres |

Total estimé : profil core ≈ 8,3 Go ; core + orchestration + monitoring ≈ 10,4 Go ; core + bi + monitoring ≈ 10,9 Go ; tous les profils ≈ 12,4 Go, au-delà des 12 Go de Docker. On ne lance donc pas tous les profils en même temps : `bi` (Superset, Thrift) est arrêté pendant l'entraînement, et `orchestration` pendant la démonstration Superset si la mémoire manque. Les jobs batch Airflow s'exécutent sur le worker avec `cores.max=3` : streaming (2) + Thrift (1) + batch (3) = 6 cœurs, sans famine.

### 11.2 Mutualisations

- **Une seule instance PostgreSQL** pour la base métier et les cinq bases techniques.
- **Une seule image Spark** pour master, worker, streaming et Thrift ; Great Expectations et MLlib ne sont pas des services mais des bibliothèques de cette image.
- **Airflow en un conteneur** (`airflow standalone`), suffisant pour une démonstration.
- **Pas de ZooKeeper** (Kafka en mode KRaft), **pas de MinIO** : les tables Delta sont sur un volume partagé, monté au même chemin `/lakehouse` dans tous les conteneurs Spark et Airflow.
- **À la demande** : `generator`, et l'entraînement MLlib lancé par Airflow. `kafka-ui` reste un ajout facultatif pour le débogage.

### 11.3 Volumes persistants

| Volume | Monté dans | Contenu |
| --- | --- | --- |
| `pg_data` | postgres | Toutes les bases PostgreSQL |
| `kafka_data` | kafka | Journaux Kafka |
| `lakehouse` | spark-\*, airflow | Tables Delta (`/lakehouse/bronze`, `silver`, `gold`) et checkpoints (`/lakehouse/_checkpoints`) |
| `landing` (montage du dossier `./data`) | spark-\*, airflow, generator | Fichiers sources téléchargés |
| `mlflow_artifacts` | mlflow, spark-\*, airflow | Modèles et artefacts |
| `grafana_data`, `superset_home`, `prometheus_data` | services respectifs | État des outils |

### 11.4 Extrait de `docker-compose.yml`

```yaml
x-spark: &spark
  build: ./docker/spark
  volumes: ["lakehouse:/lakehouse", "./data:/data", "mlflow_artifacts:/mlflow", "./src:/opt/trustreview"]
  env_file: .env

services:
  postgres:
    image: postgres:16
    command: ["postgres", "-c", "wal_level=logical"]
    volumes: ["pg_data:/var/lib/postgresql/data", "./docker/postgres/init:/docker-entrypoint-initdb.d"]
    healthcheck: { test: ["CMD", "pg_isready", "-U", "postgres"], interval: 10s }
    profiles: ["core"]

  spark-streaming:
    <<: *spark
    command: >
      spark-submit --master spark://spark-master:7077
      --conf spark.cores.max=2
      /opt/trustreview/jobs/stream_reviews.py
    depends_on:
      kafka: { condition: service_healthy }
      hive-metastore: { condition: service_started }
    restart: unless-stopped
    profiles: ["core"]
```

Commandes : `make up-core`, `make up-all`, `make demo-reset` (vide Kafka, le Lakehouse et les checkpoints), `make seed` (charge l'échantillon).

### 11.5 Organisation du dépôt Git

```text
trustreview-ai/
├── README.md                  # installation, démarrage, démonstration
├── Makefile
├── docker-compose.yml
├── .env.example               # .env réel exclu par .gitignore
├── docker/                    # Dockerfiles : spark, airflow, mlflow, superset, postgres/init
├── connect/
│   └── debezium-shop.json     # configuration du connecteur
├── contracts/                 # schémas C1 à C6 (YAML)
├── src/
│   ├── common/                # session Spark, pseudonymisation, normalisation du texte
│   ├── jobs/                  # bronze_*, silver_*, gold_*, stream_reviews.py
│   ├── ml/                    # features, train, evaluate, score, register
│   └── monitoring/            # StreamingQueryListener
├── sql/
│   ├── ddl/                   # création des tables Bronze, Silver, Gold
│   └── cube/                  # requêtes du § 6.3
├── quality/                   # suites et checkpoints Great Expectations
├── dags/                      # trustreview_batch, stream_watchdog, retention, erasure
├── generator/                 # rejeu et injection d'avis
├── monitoring/                # prometheus.yml, blackbox.yml, tableaux de bord Grafana
├── superset/                  # export ZIP du tableau de bord et des jeux de données
├── governance/                # rôles, politique de conservation, AIPD simplifiée
├── scripts/                   # download_data.sh, seed_sample.py
├── data/
│   └── sample/                # échantillon de quelques milliers de lignes (versionné)
├── tests/                     # unitaires, intégration, bout en bout
├── notebooks/                 # analyse exploratoire
└── docs/                      # rapport, diapositives, dictionnaire, fiches de contribution
```

## 12. Scénario de démonstration (20 min)

La démonstration suit un avis généré automatiquement, de son insertion dans PostgreSQL jusqu'à la décision du modérateur, après avoir montré la chaîne batch. L'historique est chargé la veille : seule une rafale de nouveaux avis est traitée en direct.

### 12.1 Préparation (veille, hors chronomètre)

- [ ] `make up-all`, puis vérification de toutes les sondes au vert dans Grafana.
- [ ] Exécution complète du DAG `trustreview_batch` avec `force_retrain=true` : historique en Gold, modèle `champion` dans MLflow.
- [ ] Choix de l'avis vedette : un avis `CG` du jeu de test, sur un produit de l'échantillon, et note de son `review_id` attendu.
- [ ] Enregistrement vidéo de secours de toute la démonstration.

### 12.2 Déroulé

| Étape | Présentateur | Action concrète | Ce que voit le jury | Durée |
| --- | --- | --- | --- | --- |
| 1 Historique | M1 | Spark SQL : `SELECT COUNT(*)` sur Bronze, Silver et Gold ; ouverture d'un fichier JSONL source | Comptages par couche, lignes écartées expliquées (doublons, quarantaine) | 2 min |
| 2 Ingestion | M1 | `docker compose run --rm generator --mode replay --rate 20 --duration 120` | Insertion dans PostgreSQL ; messages dans `shop.public.reviews` (`kafka-console-consumer`, 3 messages) | 2 min |
| 3 Bronze | M1 | `SELECT _kafka_offset, _ingested_at, _raw FROM bronze.cdc_reviews ORDER BY _ingested_at DESC LIMIT 5` | Enveloppe Debezium d'origine conservée | 1 min |
| 4 Silver | M1 | Ouverture du rapport Data Docs de Great Expectations ; requête sur `silver.quarantine` | Attentes réussies et échouées, avis mal formé injecté volontairement en quarantaine | 2 min |
| 5 Gold | M2 | Requête du cube (§ 6.3) dans Spark SQL | Agrégats par catégorie et mois | 1 min |
| 6 Classification | M2 | `SELECT review_id, p_suspect, is_suspect_ml, scored_by FROM gold.review_predictions ORDER BY scored_at DESC` | Nouveaux avis scorés par le flux (`scored_by = 'stream'`) | 1 min |
| 7 MLflow | M3 | Interface MLflow : comparaison des trois modèles, matrice de confusion, alias `champion` | Métriques réelles obtenues, modèle promu et sa justification | 2 min |
| 8 Superset | M3 | Tableau de bord, filtre sur la dernière heure | Indicateurs mis à jour, produit cible dans le top des produits à risque | 2 min |
| 9 Grafana | M3 | `generator --mode burst --product <asin> --rate 50` pendant 60 s | Pic de débit, retard qui monte puis se résorbe, latence p95, prédictions par minute | 2 min |
| 10 Avis suspect | Tous | Insertion de l'avis vedette (`generator --mode single --id <id>`), suivi à chaque couche par son `review_id`, puis décision du modérateur dans `psql` | Parcours complet et retour de la décision dans Gold | 4 min |
| Questions | — | — | — | 1 min de marge |

### 12.3 Parcours de l'avis suspect (étape 10)

```mermaid
sequenceDiagram
  participant G as Générateur
  participant P as PostgreSQL shop
  participant D as Debezium
  participant K as Kafka
  participant S as Spark Streaming
  participant L as Delta (Bronze/Silver/Gold)
  participant Q as moderation_queue
  participant M as Modérateur
  G->>P: INSERT INTO reviews (texte CG, note 5)
  P->>D: WAL logique
  D->>K: shop.public.reviews (op = c)
  K->>S: micro-lot (5 s)
  S->>L: Bronze append, Silver MERGE
  S->>S: score(df, champion) : p_suspect
  S->>L: MERGE gold.review_predictions, gold.fact_review
  S->>Q: INSERT (suspect, score, raisons)
  M->>Q: lecture de la file
  M->>P: INSERT moderation_decisions (fraude confirmée)
  P->>D: WAL logique
  D->>K: shop.public.moderation_decisions
  K->>S: micro-lot
  S->>L: Bronze CDC, puis statut en Gold au run batch (déclenché à la main en démonstration)
```

Commandes prêtes à coller pour suivre l'avis à chaque couche :

```sql
SELECT _kafka_offset, _ingested_at FROM bronze.cdc_reviews
 WHERE get_json_object(_raw, '$.after.id') = '<id_pg>';
SELECT review_id, text_clean, rating FROM silver.reviews WHERE review_id = '<review_id>';
SELECT p_suspect, is_suspect_ml, flag_burst, model_version, scored_by
  FROM gold.review_predictions WHERE review_id = '<review_id>';
-- après la décision du modérateur
SELECT s.predicted_status, s.moderation_status FROM gold.fact_review f
  JOIN gold.dim_status s USING (status_key) WHERE f.review_id = '<review_id>';
```

Si l'avis vedette n'est pas signalé par le modèle, l'équipe le montre tel quel : c'est un faux négatif, et l'occasion d'expliquer le rôle des règles comportementales et du seuil. Le résultat n'est pas truqué.

## 13. Livrables académiques

| Livrable | Contenu exigé | Critère d'acceptation | Responsable principal |
| --- | --- | --- | --- |
| 1 Dépôt Git | README, `docker-compose.yml`, scripts, échantillon et générateur, tests, DAG, tableaux de bord exportés | Sur une machine vierge, `git clone` puis `make up-all && make seed` puis exécution du DAG donnent un Gold non vide en moins de 30 min | M1 (structure), tous |
| 2 Rapport technique | 15 à 20 pages, plan ci-dessous | Résultats réels uniquement, volumes mesurés, limites explicites | M3 (édition), tous |
| 3 Soutenance | 10 à 15 diapositives, plan ci-dessous | Tient en 15 min, chaque membre présente sa partie | M2 (édition), tous |
| 4 Démonstration | Scénario du § 12 | Répétée deux fois sans incident ; vidéo de secours | Tous |
| 5 Fiches de contribution | Une par membre | Contributions vérifiables dans l'historique Git | Chacun |

### 13.1 README

Objet, schéma d'architecture, prérequis (Docker, RAM, ports), téléchargement des données, démarrage par profil, URL et identifiants de démonstration de chaque interface, exécution des tests, scénario de démonstration, dépannage, licences des jeux de données.

### 13.2 Plan du rapport (18 pages visées)

| Chapitre | Contenu | Pages |
| --- | --- | --- |
| 1 Introduction | Problématique, objectifs, définition d'un avis suspect | 1 |
| 2 Données | Sources, volumes mesurés, analyse exploratoire, réel contre simulé, limites des étiquettes | 2 |
| 3 Architecture | Lambda contre Kappa, schéma, flux, médaillon, réconciliation | 2,5 |
| 4 Ingestion et Lakehouse | Debezium, Kafka, Bronze, Silver, Gold, Delta, catalogue | 2 |
| 5 Qualité des données | Suites Great Expectations, quarantaine, résultats des contrôles | 1 |
| 6 Analytics | Étoile, cube, requêtes, principaux enseignements | 1,5 |
| 7 Machine Learning | Features, découpage, modèles, résultats réels, matrice de confusion, choix du seuil et du modèle, erreurs typiques | 3 |
| 8 MLOps et orchestration | DAG, MLflow, promotion du modèle, streaming | 1,5 |
| 9 Restitution et supervision | Superset, Grafana, captures | 1 |
| 10 Gouvernance et RGPD | Catalogue, traçabilité, rôles, pseudonymisation, conservation, effacement, AIPD simplifiée | 1 |
| 11 Tests, limites, perspectives | Stratégie de test et résultats, risques rencontrés, améliorations | 1 |
| 12 Conclusion |  | 0,5 |
| Annexes (hors décompte) | Dictionnaire de données, configuration, fiches de contribution | — |

### 13.3 Plan des diapositives (14)

1. Titre, équipe, rôles.
2. Problème métier et question posée.
3. Données : ce qui est réel, ce qui est simulé, ce que l'étiquette signifie.
4. Architecture Lambda et justification.
5. Médaillon Bronze, Silver, Gold et réconciliation.
6. Ingestion temps réel : PostgreSQL, Debezium, Kafka, Structured Streaming.
7. Qualité : Great Expectations et quarantaine.
8. Cube décisionnel et exemple d'enseignement.
9. Machine Learning : features et découpage sans fuite.
10. Résultats réels des trois modèles et choix final.
11. MLOps : DAG Airflow et MLflow.
12. Superset et Grafana.
13. Gouvernance et RGPD.
14. Limites, perspectives, passage à la démonstration.

### 13.4 Fiche de contribution individuelle

| Rubrique | Contenu |
| --- | --- |
| Identité et rôle | Nom, rôle dans le trinôme |
| Composants réalisés | Liste avec chemins dans le dépôt |
| Preuves | Liens vers les *pull requests* et *commits* principaux |
| Temps passé | Heures par semaine, déclarées |
| Difficultés et solutions | 3 à 5 lignes |
| Contributions aux parties des autres | Revues, aide à l'intégration |
| Part estimée du travail total | Pourcentage validé par les deux autres membres |
| Signatures | Les trois membres |

## 14. Risques, tests, planning et validation

### 14.1 Risques techniques

| Risque | Effet | Prévention | Contournement |
| --- | --- | --- | --- |
| Mémoire insuffisante sur le poste | Conteneurs tués (OOM) | Profils Compose, `cores.max` et mémoire par application, échantillon réduit | Arrêter Superset et Thrift pendant l'entraînement ; exécuter sur le poste le mieux doté |
| Incompatibilité de versions (Spark, Delta, Hive Metastore, GX) | Jobs en échec au démarrage | Versions figées en S1, image Spark unique, test de fumée dès S1 | Métastore intégré à Spark, connecté en JDBC à PostgreSQL, sans conteneur Hive |
| `MERGE` concurrents batch et streaming sur la même table Delta | `ConcurrentAppendException` | Le batch ne score que les avis de plus d'une heure, sauf rescoring ; partitionnement par date d'avis | Nouvelle tentative avec attente progressive ; rescoring complet flux arrêté |
| Connexion Superset → Thrift Server instable | Tableau de bord vide | Test de connexion en S3 | Export des tables `gold.agg_*` vers un schéma PostgreSQL `mart` par JDBC ; Superset branché sur PostgreSQL |
| Slot de réplication Debezium qui retient le WAL | Disque PostgreSQL saturé si le connecteur est arrêté | Surveillance de `pg_replication_slots` dans Grafana | Suppression du slot dans `make demo-reset` |
| Petits fichiers produits par le streaming | Requêtes lentes | Déclencheur de 5 s, `OPTIMIZE` horaire | Passer le déclencheur à 30 s |
| Checkpoint incompatible après une modification du job | Flux bloqué | Dossiers de checkpoint versionnés | Procédure de réinitialisation documentée (offsets de départ explicites) |
| Écart de domaine des étiquettes | Modèle peu utile sur des avis réels | Limites documentées, règles comportementales | Présenter le modèle comme un détecteur de textes générés |
| Modèle qui s'appuie sur un artefact (longueur du texte, par exemple) | Performance trompeuse | Étude d'ablation : texte seul, style seul, combiné ; *leave-one-category-out* | Retirer la variable en cause |
| Téléchargement Amazon trop long | Retard en S2 | Petites catégories, lecture et échantillonnage en flux | Échantillon versionné dans `data/sample` |
| Échec en direct | Démonstration interrompue | Deux répétitions complètes, état préparé la veille | Vidéo de secours |

### 14.2 Stratégie de test

| Étape | Type | Test | Critère de succès |
| --- | --- | --- | --- |
| Fonctions communes | Unitaire (`pytest`, Spark local) | Normalisation du texte, `review_id`, pseudonymisation, masquage e-mail et téléphone | Cas attendus sur jeux de 20 à 50 lignes |
| Bronze batch | Intégration | Lignes du fichier = lignes Bronze ; second chargement du même fichier | Égalité ; aucune ligne ajoutée au second passage |
| CDC | Intégration | `INSERT` dans `shop.reviews` puis lecture dans `bronze.cdc_reviews` | Ligne présente en moins de 30 s |
| Silver | Qualité | Suites Great Expectations (ci-dessous) ; double exécution | Attentes critiques réussies ; comptage inchangé à la seconde exécution |
| Gold | Intégration | Silver valides = lignes de `fact_review` ; `GROUP BY review_id HAVING COUNT(*) > 1` | Égalité ; zéro doublon |
| Réconciliation Lambda | Intégration | Le même avis traité par le streaming puis par le batch | Une seule ligne, `scored_by = 'batch'` |
| ML | Unitaire et validation | Aucune empreinte de texte commune à l'entraînement et au test ; pipeline sur 1 000 lignes ; modèle rechargé depuis le registry | Intersection vide ; exécution sans erreur ; mêmes scores avant et après rechargement |
| ML | Contrôle de cohérence | Comparaison à une référence naïve (classe majoritaire, longueur seule) | Le modèle retenu fait mieux que la référence |
| Airflow | Unitaire | Import des DAG (`DagBag` sans erreur), `airflow dags test` | Aucune erreur |
| Superset | Recette | Chaque graphique comparé à sa requête de référence | Valeurs identiques |
| Grafana | Recette | Générateur en marche pendant 2 min | Les 8 panneaux affichent des données |
| RGPD | Intégration | Demande d'effacement d'un utilisateur de test ; recherche d'un `user_id` en clair hors Bronze | Zéro ligne dans toutes les couches, voyage dans le temps impossible après `VACUUM` ; zéro identifiant en clair |
| Bout en bout | Scénario | `make e2e` : démarrage, chargement, flux, DAG, contrôles | Script terminé avec le code 0 |

**Suites Great Expectations sur `silver.reviews`** (critiques en gras) :

- **`expect_column_values_to_not_be_null`** sur `review_id`, `text_clean`, `rating`, `review_ts`.
- **`expect_column_values_to_be_unique`** sur `review_id`.
- **`expect_column_values_to_be_between`** sur `rating` (1 à 5) et `review_ts` (1995 à maintenant).
- **`expect_column_values_to_match_regex`** sur `user_pseudo_id` (`^[0-9a-f]{64}$`).
- `expect_column_value_lengths_to_be_between` sur `text_clean` (1 à 20 000 caractères).
- `expect_column_values_to_be_in_set` sur `source_system` et `category`.
- `expect_table_row_count_to_be_between`, bornes déduites du lot précédent.
- Sur `silver.labelled_reviews` : **`label` dans {0, 1}**, proportion de chaque classe entre 0,4 et 0,6.

### 14.3 Planning (8 semaines)

La date de début est une hypothèse, à recaler sur le calendrier réel du module.

```mermaid
gantt
  title TrustReview AI - planning indicatif
  dateFormat YYYY-MM-DD
  axisFormat S%W
  section Commun
  Contrats, Compose minimal, échantillon   :c1, 2027-01-04, 7d
  Intégration bout en bout                  :c2, 2027-02-01, 10d
  Rapport, diapositives, répétitions       :c3, 2027-02-11, 18d
  section Membre 1
  Kafka, Debezium, Bronze                   :m1a, 2027-01-11, 7d
  Silver, Great Expectations                :m1b, 2027-01-18, 7d
  Gold étoile, streaming                    :m1c, 2027-01-25, 7d
  section Membre 2
  Analyse exploratoire, features            :m2a, 2027-01-11, 7d
  Trois modèles, évaluation                 :m2b, 2027-01-18, 7d
  Cube Spark SQL, scoring                   :m2c, 2027-01-25, 7d
  section Membre 3
  Airflow et MLflow (tâches factices)       :m3a, 2027-01-11, 7d
  Superset, Grafana, listener               :m3b, 2027-01-18, 7d
  Gouvernance, RGPD, catalogue              :m3c, 2027-01-25, 7d
  section Jalons
  Validation de la proposition              :milestone, j0, 2027-01-08, 0d
  Chaîne complète fonctionnelle            :milestone, j1, 2027-02-10, 0d
  Soutenance                                :milestone, j2, 2027-03-01, 0d
```

### 14.4 Critères de validation finale

- [ ] Les technologies demandées par l'énoncé tournent dans Docker Compose et ont chacune une fonction visible en démonstration.
- [ ] Bronze conserve les données d'origine avec source et horodatage ; Silver passe les attentes critiques ; Gold contient l'étoile, les features, les prédictions et les agrégats.
- [ ] Aucun `review_id` en double dans Gold après exécution conjointe du batch et du streaming.
- [ ] Trois modèles MLlib comparés dans MLflow sur les six métriques ; choix final justifié par des résultats réellement obtenus.
- [ ] Un avis inséré dans PostgreSQL est scoré en Gold ; la latence mesurée est reportée dans le rapport.
- [ ] Le DAG Airflow enchaîne toute la chaîne batch (§ 7.2) ; le streaming tourne hors Airflow et le DAG watchdog le surveille et le relance.
- [ ] Superset affiche les 8 indicateurs métier, Grafana les 8 indicateurs techniques.
- [ ] Pseudonymisation, conservation et effacement démontrés par un test.
- [ ] Le dépôt s'installe sur une machine vierge en suivant le README.
- [ ] Chaque membre présente et justifie sa partie ; les fiches de contribution sont signées.


## Journal des modifications

| Date | Section | Modification |
| --- | --- | --- |
| 2026-12-11 | § 3.5, § 6.1 | `model_version` devient un entier : la comparaison du `MERGE` est numérique (en chaîne, « 10 » < « 9 »). |
| 2026-12-11 | § 7.2 | `should_retrain` teste le dimanche **et** 02:00 sur `logical_date`, ou `force_retrain`. |
| 2026-12-11 | § 3.5 | Dédoublonnage du flux par `dropDuplicatesWithinWatermark("review_id")` sur l'horodatage d'événement. |
| 2026-12-11 | § 5.8 | Colonne de poids `w` définie explicitement pour `weightCol`. |
| 2026-12-11 | § 11.1 | Exécuteurs du worker ramenés à 3 Go ; totaux recalculés par combinaison de profils. |
| 2026-12-11 | § 8.1, § 8.2, § 14.2 | Exactement 8 graphiques Superset et 8 panneaux Grafana, cohérents avec l'objectif O4. |
| 2026-12-11 | § 4, § 14.4 | Suppression des formules « 14 technologies imposées » et « 10 étapes demandées », absentes de l'énoncé. |
| 2026-12-11 | § 7.1, § 14.4 | Le DAG watchdog relance le job de streaming s'il est arrêté, pour couvrir « orchestrer toute la chaîne ». |
