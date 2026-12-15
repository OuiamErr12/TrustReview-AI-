"""Variables de style et de note (§ 5.2), en SQL Spark pur.

STYLE_FEATURES_SQL est utilisé tel quel comme première étape (SQLTransformer) du pipeline MLlib :
batch, streaming et gold.features_reviews calculent donc exactement les mêmes valeurs.
text_clean a des espaces déjà normalisés (un seul espace entre les mots).
"""
from pyspark.sql import DataFrame

STYLE_EXPRS = {
    "n_chars": "CAST(length(text_clean) AS DOUBLE)",
    "n_words": "CAST(size(filter(split(text_clean, ' '), w -> w != '')) AS DOUBLE)",
    "n_sentences": "CAST(greatest(1, size(filter(split(text_clean, '[.!?]+'), s -> trim(s) != ''))) AS DOUBLE)",
    "avg_word_len": "length(replace(text_clean, ' ', '')) / greatest(1, size(filter(split(text_clean, ' '), w -> w != '')))",
    "lexical_diversity": ("size(array_distinct(filter(split(lower(text_clean), '[^a-z0-9]+'), w -> w != ''))) "
                          "/ greatest(1, size(filter(split(lower(text_clean), '[^a-z0-9]+'), w -> w != '')))"),
    "upper_ratio": "(length(text_clean) - length(regexp_replace(text_clean, '[A-Z]', ''))) / greatest(1, length(text_clean))",
    "n_exclam": "CAST(length(text_clean) - length(replace(text_clean, '!', '')) AS DOUBLE)",
    "n_question": "CAST(length(text_clean) - length(replace(text_clean, '?', '')) AS DOUBLE)",
    "digit_ratio": "(length(text_clean) - length(regexp_replace(text_clean, '[0-9]', ''))) / greatest(1, length(text_clean))",
    "first_person_ratio": ("size(filter(split(lower(text_clean), '[^a-z]+'), w -> w IN ('i','me','my','mine','myself','we','us','our','ours'))) "
                           "/ greatest(1, size(filter(split(lower(text_clean), '[^a-z]+'), w -> w != '')))"),
    "rating_d": "CAST(rating AS DOUBLE)",
    "is_extreme_rating": "CAST(CASE WHEN rating IN (1, 5) THEN 1.0 ELSE 0.0 END AS DOUBLE)",
}
STYLE_COLS = list(STYLE_EXPRS)
STYLE_FEATURES_SQL = "SELECT *, " + ", ".join(f"{e} AS {c}" for c, e in STYLE_EXPRS.items()) + " FROM __THIS__"


def add_style_features(df: DataFrame) -> DataFrame:
    return df.selectExpr("*", *[f"{e} AS {c}" for c, e in STYLE_EXPRS.items()])
