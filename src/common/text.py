"""Normalisation et masquage du texte des avis. Une seule implémentation Python, utilisée :
- directement par les tests ;
- dans Spark via des UDF Pandas vectorisées (batch et streaming appellent les mêmes fonctions).
"""
import html
import re
import unicodedata

import pandas as pd
from pyspark.sql import Column
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import StringType

TAG_RE = re.compile(r"<[^>]+>")
SPACE_RE = re.compile(r"\s+")
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
URL_RE = re.compile(r"(?:https?://|www\.)\S+", re.IGNORECASE)
# Numéros de téléphone : suite de chiffres séparés par espaces, points, tirets ou parenthèses,
# avec un indicatif + facultatif ; masquée seulement si elle compte 9 à 15 chiffres.
PHONE_CANDIDATE_RE = re.compile(r"(?<![\w.$])\+?\(?\d[\d\s().-]{7,}\d(?![\w.])")


def _mask_phone(m: re.Match) -> str:
    digits = sum(ch.isdigit() for ch in m.group(0))
    return "<PHONE>" if 9 <= digits <= 15 else m.group(0)


def normalize_text(s: str | None) -> str | None:
    """Entités HTML décodées, balises retirées, Unicode NFKC, espaces normalisés."""
    if s is None:
        return None
    s = TAG_RE.sub(" ", s)          # balises retirées avant le décodage : "&lt;ok&gt;" reste du texte
    s = html.unescape(s)
    s = unicodedata.normalize("NFKC", s)
    return SPACE_RE.sub(" ", s).strip()


def mask_pii(s: str | None) -> str | None:
    """Remplace e-mails, URL et numéros de téléphone par <EMAIL>, <URL>, <PHONE>."""
    if s is None:
        return None
    s = EMAIL_RE.sub("<EMAIL>", s)
    s = URL_RE.sub("<URL>", s)
    return PHONE_CANDIDATE_RE.sub(_mask_phone, s)


def clean_text(s: str | None) -> str | None:
    return mask_pii(normalize_text(s))


@pandas_udf(StringType())
def _clean_text_udf(col: pd.Series) -> pd.Series:
    return col.map(clean_text, na_action="ignore")


def clean_text_col(col) -> Column:
    """Colonne Spark : texte normalisé et masqué (text_clean)."""
    return _clean_text_udf(col if isinstance(col, Column) else F.col(col))


def lower_col(col) -> Column:
    """Colonne dédiée en minuscules (text_lower), utilisée par les features."""
    return F.lower(col if isinstance(col, Column) else F.col(col))
