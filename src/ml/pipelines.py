"""Pipelines MLlib (§ 5.4, § 5.8). Le prétraitement est entièrement dans le Pipeline : batch et streaming
calculent les mêmes variables, et tout ce qui s'apprend (vocabulaire, IDF, indexeur, standardisation)
est ajusté sur le seul jeu d'entraînement.
"""
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, NaiveBayes, RandomForestClassifier
from pyspark.ml.feature import (IDF, CountVectorizer, NGram, OneHotEncoder, RegexTokenizer, SQLTransformer,
                                StandardScaler, StopWordsRemover, StringIndexer, VectorAssembler)

from common.features import STYLE_FEATURES_SQL

NUM_COLS = ["n_chars", "n_words", "n_sentences", "avg_word_len", "lexical_diversity", "upper_ratio", "n_exclam",
            "n_question", "digit_ratio", "first_person_ratio", "rating_d", "is_extreme_rating"]
SEED = 42


def text_stages(vocab: int, idf: bool = True):
    stages = [
        RegexTokenizer(inputCol="text_clean", outputCol="tokens", pattern="\\W+"),
        StopWordsRemover(inputCol="tokens", outputCol="tokens_f"),
        NGram(n=2, inputCol="tokens_f", outputCol="bigrams"),
        SQLTransformer(statement="SELECT *, concat(tokens_f, bigrams) AS terms FROM __THIS__"),
        CountVectorizer(inputCol="terms", outputCol="tf", vocabSize=vocab, minDF=5),
    ]
    if idf:
        stages.append(IDF(inputCol="tf", outputCol="tfidf"))
    return stages


def style_stages(scale: bool):
    stages = [SQLTransformer(statement=STYLE_FEATURES_SQL),
              StringIndexer(inputCol="category", outputCol="cat_idx", handleInvalid="keep"),
              OneHotEncoder(inputCols=["cat_idx"], outputCols=["cat_ohe"], handleInvalid="keep"),
              VectorAssembler(inputCols=NUM_COLS, outputCol="num_vec", handleInvalid="keep")]
    if scale:
        stages.append(StandardScaler(inputCol="num_vec", outputCol="num_scaled"))
    return stages


def logistic(features: str = "combined", vocab: int = 30000) -> tuple[Pipeline, LogisticRegression]:
    """features : combined (texte + style + catégorie), text (TF-IDF seul), style (style + catégorie), length."""
    lr = LogisticRegression(featuresCol="features", labelCol="label", weightCol="w", maxIter=100)
    if features == "length":
        stages = [SQLTransformer(statement=STYLE_FEATURES_SQL),
                  VectorAssembler(inputCols=["n_chars"], outputCol="len_vec"),
                  StandardScaler(inputCol="len_vec", outputCol="features")]
        return Pipeline(stages=stages + [lr]), lr
    inputs = {"combined": ["tfidf", "num_scaled", "cat_ohe"], "text": ["tfidf"], "style": ["num_scaled", "cat_ohe"]}[features]
    stages = style_stages(scale=True) + (text_stages(vocab) if "tfidf" in inputs else [])
    stages.append(VectorAssembler(inputCols=inputs, outputCol="features"))
    return Pipeline(stages=stages + [lr]), lr


def random_forest(vocab: int = 5000) -> tuple[Pipeline, RandomForestClassifier]:
    rf = RandomForestClassifier(featuresCol="features", labelCol="label", weightCol="w", seed=SEED,
                                subsamplingRate=0.8, maxMemoryInMB=256)
    stages = style_stages(scale=False) + text_stages(vocab)
    stages.append(VectorAssembler(inputCols=["tfidf", "num_vec", "cat_ohe"], outputCol="features"))
    return Pipeline(stages=stages + [rf]), rf


def naive_bayes(vocab: int = 30000) -> tuple[Pipeline, NaiveBayes]:
    """Naive Bayes multinomial : comptages de tokens seuls (pas d'IDF ni de standardisation, valeurs positives)."""
    nb = NaiveBayes(featuresCol="tf", labelCol="label", weightCol="w", modelType="multinomial")
    return Pipeline(stages=text_stages(vocab, idf=False) + [nb]), nb
