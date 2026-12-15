"""Pseudonymisation (§ 9.4) : user_pseudo_id = HMAC-SHA256(user_id, clé secrète).

La clé vient de la variable d'environnement PSEUDONYMISATION_HMAC_KEY (fichier .env). Elle n'est
jamais écrite dans une table ni dans MLflow. Un hachage sans clé serait réversible par dictionnaire.
"""
import hashlib
import hmac
import os

import pandas as pd
from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import StringType


def hmac_key() -> bytes:
    key = os.environ.get("PSEUDONYMISATION_HMAC_KEY")
    if not key:
        raise RuntimeError("PSEUDONYMISATION_HMAC_KEY absente : voir .env")
    return key.encode("utf-8")


def pseudonymise_py(value: str | None, key: bytes) -> str | None:
    if value is None:
        return None
    return hmac.new(key, value.encode("utf-8"), hashlib.sha256).hexdigest()


def pseudonymise(col, key: bytes | None = None) -> Column:
    """Contrat C6 : pseudonymise(col, key) -> Column. La clé est capturée par la fermeture de l'UDF."""
    k = key or hmac_key()

    @pandas_udf(StringType())
    def _udf(s: pd.Series) -> pd.Series:
        return s.map(lambda v: pseudonymise_py(v, k), na_action="ignore")

    return _udf(col if isinstance(col, Column) else F.col(col))
