# Configuration Superset : métadonnées dans PostgreSQL, secrets lus dans l'environnement (.env).
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@postgres:5432/superset"
)

# Cache de 10 min pour les graphiques (§ 8.1)
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 600}
DATA_CACHE_CONFIG = CACHE_CONFIG

FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True}
