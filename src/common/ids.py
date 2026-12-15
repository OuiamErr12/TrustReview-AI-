"""Identifiant déterministe d'un avis (§ 3.4) : review_id = SHA256(source_system || '|' || id_natif).

Pour Amazon, id_natif = user_id|parent_asin|timestamp (le jeu n'a pas d'identifiant d'avis).
Pour la boutique, id_natif = reviews.id ; un avis rejoué depuis Amazon garde source_system = 'amazon'
et son identifiant natif d'origine, ce qui le fait reconnaître comme doublon s'il existe déjà.
"""
import hashlib

from pyspark.sql import Column
from pyspark.sql import functions as F

SEP = "|"


def review_id_py(source_system: str, native_id: str) -> str:
    return hashlib.sha256(f"{source_system}{SEP}{native_id}".encode("utf-8")).hexdigest()


def amazon_native_id_py(user_id: str, parent_asin: str, timestamp_ms: int) -> str:
    return f"{user_id}{SEP}{parent_asin}{SEP}{timestamp_ms}"


def review_id_col(source_system, native_id) -> Column:
    src = source_system if isinstance(source_system, Column) else F.lit(source_system)
    return F.sha2(F.concat_ws(SEP, src, native_id.cast("string")), 256)


def amazon_native_id_col(user_id: Column, parent_asin: Column, timestamp_ms: Column) -> Column:
    return F.concat_ws(SEP, user_id, parent_asin, timestamp_ms.cast("bigint").cast("string"))


def text_hash_col(text_lower: Column) -> Column:
    """Empreinte du texte normalisé (dédoublonnage avant découpage ML, § 5.3)."""
    return F.sha2(F.coalesce(text_lower, F.lit("")), 256)
