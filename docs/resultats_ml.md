# Résultats de l'apprentissage automatique

Les chiffres de ce document viennent de [mesures.md](mesures.md) (section « Apprentissage automatique », phase 6, commande `make train`, log `data/train_run1.log`) et du Model Registry MLflow (`trustreview-classifier`, alias `champion`, version 1). Aucune valeur n'est extrapolée.

Le modèle prédit si un avis **ressemble au style des textes générés par ordinateur** (étiquette `CG` du Fake Reviews Dataset). Appliqué aux avis Amazon, qui n'ont pas d'étiquette, il produit un **avis au style suspect**, pas une preuve de faux avis.

## 1. Données et protocole

| Élément | Valeur | Source |
| --- | --- | --- |
| Table d'entrée | `silver.labelled_reviews`, version Delta 7 | mesures.md |
| Avis étiquetés bruts | 40 420 | mesures.md |
| Après dédoublonnage par empreinte du texte | 40 391 (0 empreinte à étiquettes contradictoires) | mesures.md |
| Découpage | 70 / 15 / 15, stratifié `label × catégorie`, graine 42 | `src/ml/train.py` |
| Entraînement / validation / test | 28 268 / 6 057 / 6 066 (environ 50 % de CG partout) | mesures.md |
| Fuite train / test | 0 empreinte commune | mesures.md |
| Prétraitement | Entièrement dans le `Pipeline` MLlib, ajusté sur l'entraînement seul | `src/ml/pipelines.py` |

Le jeu de test n'est utilisé **qu'une fois**, après le choix du modèle et du seuil sur la validation.

## 2. Comparaison des trois modèles et des références

Métriques de **validation**, au seuil choisi sur la validation (F1 maximal de la classe suspecte).

| Modèle | Précision | Rappel | F1 | AUC-ROC | AUC-PR |
| --- | --- | --- | --- | --- | --- |
| Régression logistique (TF-IDF + style + catégorie), `regParam=0,1`, `elasticNet=0` | 0,9322 | 0,9134 | **0,9227** | 0,9756 | 0,9796 |
| Naive Bayes multinomial (comptages de tokens) | 0,8876 | 0,8843 | 0,8859 | 0,9537 | 0,9598 |
| Forêt aléatoire (vocabulaire 5 000) | 0,8023 | 0,8893 | 0,8436 | 0,9275 | 0,9324 |
| Référence : longueur du texte seule | 0,5121 | 0,9931 | 0,6757 | 0,5635 | 0,5287 |

La régression logistique gagne sur le critère principal du cahier des charges (F1 de validation). L'écart avec le deuxième modèle (Naive Bayes) est de 0,037, donc supérieur au seuil de 0,01 en dessous duquel la régression logistique aurait été préférée même en cas de quasi-égalité. Elle reste aussi le modèle le plus adapté au scoring en flux : prédiction rapide et coefficients lisibles pour expliquer un signalement à un modérateur.

La référence « longueur seule » (F1 0,676, AUC-ROC 0,564) montre que le problème n'est pas résolu par un simple effet de taille de texte. Un classifieur utile doit lire le vocabulaire et le style.

## 3. Ablation

Même famille (régression logistique, hyperparamètres du meilleur candidat), trois jeux de variables, toujours sur la validation.

| Variante | Précision | Rappel | F1 | AUC-ROC | AUC-PR |
| --- | --- | --- | --- | --- | --- |
| Texte seul (TF-IDF) | 0,9243 | 0,9085 | 0,9163 | 0,9727 | 0,9772 |
| Style + catégorie seuls | 0,7592 | 0,7733 | 0,7662 | 0,8362 | 0,8462 |
| Combiné (texte + style + catégorie) | 0,9322 | 0,9134 | **0,9227** | 0,9756 | 0,9796 |

Le texte porte l'essentiel du signal (F1 0,916). Le style seul est nettement plus faible (F1 0,766) mais n'est pas vide. La combinaison gagne 0,006 de F1 par rapport au texte seul : le gain est réel, mais petit. On retient le modèle combiné, déjà sélectionné par la recherche d'hyperparamètres.

## 4. Leave-one-category-out

Entraînement de la régression logistique combinée sur 9 catégories, évaluation sur la validation de la catégorie exclue. mesures.md donne l'intervalle de F1, pas le détail catégorie par catégorie (celui-ci est dans les métriques MLflow `loco_<catégorie>_f1`).

| Indicateur | Valeur |
| --- | --- |
| F1 minimal (catégorie exclue) | 0,836 (`Movies_and_TV`) |
| F1 maximal (catégorie exclue) | 0,926 (`Sports_and_Outdoors`) |

Le modèle reste au-dessus de 0,83 même hors de la catégorie d'entraînement, mais la baisse jusqu'à 0,836 montre une dépendance au domaine. Ce n'est pas une garantie de transfert vers Amazon 2023, dont les catégories et le style d'écriture diffèrent du Fake Reviews Dataset.

## 5. Variante déséquilibrée à 10 %

Le jeu étiqueté est équilibré (environ 50 % de CG). Pour simuler une prévalence plus réaliste, l'entraînement et la validation ont été sous-échantillonnés à 10 % de classe suspecte.

| Variante | F1 | AUC-PR |
| --- | --- | --- |
| 10 % de CG, sans pondération | 0,758 | 0,840 |
| 10 % de CG, avec pondération des classes | 0,725 | 0,815 |

La pondération **n'améliore pas** le résultat sur cette variante. Le champion est donc entraîné sur le jeu équilibré d'origine, sans poids de classe autres que `w = 1`.

## 6. Choix du modèle et du seuil

| Décision | Valeur | Justification |
| --- | --- | --- |
| Famille retenue | Régression logistique | Meilleur F1 de validation (0,9227) |
| Hyperparamètres | `regParam=0,1`, `elasticNetParam=0` | Meilleure combinaison du `TrainValidationSplit` |
| Seuil | **0,48** | Seuil qui maximise le F1 sur la validation |
| Plancher de qualité | F1 validation > max(référence longueur, référence majorité) | Portail avant promotion `champion` |
| Registry | `trustreview-classifier` v1, alias `challenger` puis `champion` | mesures.md |

Le seuil 0,48 est légèrement sous 0,50 : sur la validation, un peu plus de rappel était préférable au F1. Ce seuil est enregistré avec le modèle et réutilisé tel quel en batch et en streaming.

## 7. Résultats sur le test (une seule utilisation)

Champion v1, seuil 0,48, 6 066 avis de test.

| Métrique | Valeur |
| --- | --- |
| Précision | 0,9336 |
| Rappel | 0,9132 |
| F1 | **0,9233** |
| AUC-ROC | 0,9783 |
| AUC-PR | 0,9808 |

Matrice de confusion (test) :

|  | Prédit original (OR) | Prédit généré (CG) |
| --- | --- | --- |
| Réel original (OR) | 2 838 (vrais négatifs) | 197 (faux positifs) |
| Réel généré (CG) | 263 (faux négatifs) | 2 768 (vrais positifs) |

Lecture : 197 avis originaux seraient envoyés à tort en file de modération ; 263 avis générés passeraient inaperçus. La précision 0,934 signifie qu'environ 93 % des avis signalés sur ce jeu de test étaient bien des CG.

Les artefacts MLflow du run final (`final_logistic_regression`) contiennent la matrice de confusion (PNG + JSON) et les courbes ROC et PR. Le contrôle de rechargement (`src/ml/reload_check.py`) retrouve la même matrice sur les 6 066 avis de test ; l'écart maximal sur les métriques est 8,9×10⁻⁶ (regroupement par paliers de l'évaluateur d'AUC).

## 8. Application aux avis Amazon (scoring)

| Mesure | Valeur |
| --- | --- |
| Avis scorés par le champion v1 | 939 923 |
| Avis au-dessus du seuil 0,48 | 93 694 (10,0 %) |
| Probabilité moyenne `p_suspect` | 0,2616 |
| Prédictions du modèle factice v0 remplacées | 1 202 |

Ces 93 694 avis sont des **avis au style suspect**. Leur proportion réelle de faux avis n'est pas mesurable sans étiquettes Amazon. Seule une décision de modérateur (`fraud_confirmed` / `review_restored`) fait foi.

Après reconstruction Gold (phase 6) : 108 485 avis suspects au cube (11,54 %), dont 93 694 par le modèle et 16 362 par la règle R2. Un avis peut être suspect pour plusieurs motifs à la fois.

## 9. Limites

1. **Transfert de domaine.** Le modèle apprend à séparer des avis générés par ordinateur et des avis originaux du Fake Reviews Dataset. Il est ensuite appliqué à de vrais avis Amazon 2023 **sans étiquette**. Un score élevé signale un style proche des textes générés, pas une fraude constatée. Les graphiques métier doivent porter la mention « avis au style suspect », jamais « faux avis ».
2. **Seuils R1 / R2 = 1.** L'échantillon Amazon garde environ 1 avis sur 50. Deux avis du même produit en 10 minutes, ou du même utilisateur le même jour, deviennent rares, et le percentile 99 tombe à 1. Les règles se déclenchent dès le 2ᵉ avis ; R2 signale 16 362 avis. Ces seuils ne sont pas transposables tels quels à un flux non échantillonné.
3. **Pondération et déséquilibre.** Sur la variante à 10 % de suspects, pondérer les classes dégrade F1 et AUC-PR. On ne peut pas affirmer que la pondération aiderait en production.
4. **Leave-one-category-out.** Le F1 descend à 0,836 sur `Movies_and_TV`. Le modèle n'est pas invariant à la catégorie.
5. **Ce que le tableau de bord ne dit pas.** Le taux d'avis au style suspect (environ 10 % sur Amazon) n'est pas un taux de fraude. Les règles comportementales et le score ML sont affichés comme des signaux, à confirmer par un humain.
6. **Données d'entraînement.** Le Fake Reviews Dataset oppose surtout des textes de type GPT-2 à des avis originaux. Des générateurs plus récents peuvent produire un style différent, non mesuré ici.

## 10. Où retrouver les artefacts

| Artefact | Emplacement |
| --- | --- |
| Expérience | MLflow `trustreview-classification` (http://localhost:5000, ou `MLFLOW_HOST_PORT`) |
| Runs imbriqués | Un run par combinaison d'hyperparamètres (`*_combinaison`) |
| Modèle | Registry `trustreview-classifier`, alias `champion` = version 1 |
| Matrices et courbes | Artefacts `evaluation/` du run final (`*_confusion_matrix.png`, `*_roc_curve.png`, `*_pr_curve.png`) |
| Commande | `make train` (environ 35 min sur les données complètes) |
