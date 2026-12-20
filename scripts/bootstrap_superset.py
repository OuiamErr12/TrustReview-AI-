#!/usr/bin/env python3
"""Crée la connexion Gold, les datasets, les graphiques et le dashboard Superset, puis exporte le ZIP.

À lancer depuis l'hôte une fois Superset et Spark Thrift sains :
  python3 scripts/bootstrap_superset.py
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EXPORT = ROOT / "superset" / "trustreview_dashboard.zip"


def load_env() -> dict:
    env = {}
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip()
    env.update({k: v for k, v in os.environ.items() if k.startswith("SUPERSET_")})
    return env


class Superset:
    def __init__(self, base: str, user: str, password: str):
        self.base = base.rstrip("/")
        self.token = None
        self.csrf = None
        self.cookie = None
        self._login(user, password)

    def _req(self, method: str, path: str, body=None, raw=False):
        data = None if body is None else json.dumps(body).encode()
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if self.csrf:
            headers["X-CSRFToken"] = self.csrf
            headers["Referer"] = self.base
        if self.cookie:
            headers["Cookie"] = self.cookie
        req = urllib.request.Request(self.base + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                cookie = resp.headers.get("Set-Cookie")
                if cookie:
                    self.cookie = cookie.split(";", 1)[0]
                payload = resp.read()
                if raw:
                    return payload
                return json.loads(payload.decode() or "{}")
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace")
            raise RuntimeError(f"{method} {path} -> {e.code} {detail}") from e

    def _login(self, user: str, password: str) -> None:
        out = self._req("POST", "/api/v1/security/login",
                        {"username": user, "password": password, "provider": "db", "refresh": True})
        self.token = out["access_token"]
        csrf = self._req("GET", "/api/v1/security/csrf_token/")
        self.csrf = csrf["result"]

    def get(self, path):
        return self._req("GET", path)

    def post(self, path, body):
        return self._req("POST", path, body)

    def put(self, path, body):
        return self._req("PUT", path, body)


def wait_health(base: str, seconds: int = 180) -> None:
    t0 = time.time()
    while time.time() - t0 < seconds:
        try:
            urllib.request.urlopen(base + "/health", timeout=5).read()
            return
        except Exception:
            time.sleep(3)
    raise SystemExit("Superset n'est pas sain")


def find_id(items, key, value):
    for it in items:
        if it.get(key) == value:
            return it["id"]
    return None


def ensure_database(api: Superset) -> int:
    listing = api.get("/api/v1/database/?q=(page_size:100)")
    found = find_id(listing.get("result", []), "database_name", "TrustReview Gold")
    if found:
        return found
    created = api.post("/api/v1/database/", {
        "database_name": "TrustReview Gold",
        "engine": "hive",
        "configuration_method": "sqlalchemy_form",
        "sqlalchemy_uri": "hive://spark-thrift:10000/gold",
        "expose_in_sqllab": True,
        "extra": json.dumps({"allows_virtual_table_explore": True, "metadata_params": {}, "engine_params": {}}),
    })
    return created["id"]


def ensure_dataset(api: Superset, db_id: int, table: str, sql: str | None = None) -> int:
    listing = api.get("/api/v1/dataset/?q=(page_size:200)")
    found = None
    for it in listing.get("result", []):
        if it.get("table_name") == table and (it.get("schema") in (None, "gold", "")):
            found = it["id"]
            break
    if found is None:
        body = {"database": db_id, "schema": "gold", "table_name": table}
        if sql:
            body["sql"] = sql
            body["table_name"] = table
        found = api.post("/api/v1/dataset/", body)["id"]
    elif sql:
        api.put(f"/api/v1/dataset/{found}", {"sql": sql})
    api.put(f"/api/v1/dataset/{found}/refresh", {})
    return found


def ensure_chart(api: Superset, name: str, viz: str, ds_id: int, params: dict) -> int:
    listing = api.get("/api/v1/chart/?q=(page_size:200)")
    found = find_id(listing.get("result", []), "slice_name", name)
    payload = {
        "slice_name": name,
        "viz_type": viz,
        "datasource_id": ds_id,
        "datasource_type": "table",
        "params": json.dumps(params),
        "description": "signalé par le modèle, non confirmé — avis au style suspect",
    }
    if found:
        api.put(f"/api/v1/chart/{found}", payload)
        return found
    created = api.post("/api/v1/chart/", payload)
    return created["id"]


def metric_sql(label: str, sql: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def main() -> int:
    env = load_env()
    base = os.environ.get("SUPERSET_URL", "http://localhost:8088")
    wait_health(base)
    api = Superset(base, env["SUPERSET_ADMIN_USER"], env["SUPERSET_ADMIN_PASSWORD"])
    db_id = ensure_database(api)

    ds_fact = ensure_dataset(api, db_id, "fact_review")
    ds_daily = ensure_dataset(api, db_id, "agg_daily_category")
    ds_month = ensure_dataset(
        api, db_id, "agg_monthly_line",
        sql=("SELECT make_date(year, month, 1) AS month_ts, year, month, main_category, "
             "n_reviews, n_suspect, suspect_rate FROM gold.agg_monthly"),
    )
    ds_risk = ensure_dataset(api, db_id, "agg_product_risk")
    ds_cube = ensure_dataset(api, db_id, "cube_reviews")
    ds_stream = ensure_dataset(
        api, db_id, "fact_review_boutique",
        sql=("SELECT f.review_id, f.review_ts, f.review_source, f.predicted_status, f.p_suspect, "
             "f.is_suspect, c.main_category, f.rating "
             "FROM gold.fact_review f JOIN gold.dim_category c ON f.category_key = c.category_key "
             "WHERE f.review_source <> 'amazon_history'"),
    )

    charts = []
    charts.append(ensure_chart(api, "Avis analysés", "big_number_total", ds_fact, {
        "metric": metric_sql("total", "COUNT(*)"),
        "subheader": "gold.fact_review",
    }))
    charts.append(ensure_chart(api, "Part des avis au style suspect", "big_number_total", ds_fact, {
        "metric": metric_sql("taux_suspect", "AVG(CAST(is_suspect AS INT))"),
        "y_axis_format": ".1%",
        "subheader": "signalé par le modèle, non confirmé",
    }))
    charts.append(ensure_chart(api, "Avis au style suspect par catégorie", "dist_bar", ds_daily, {
        "metrics": [metric_sql("n_suspect", "SUM(n_suspect)")],
        "groupby": ["main_category"],
        "row_limit": 20,
        "show_legend": False,
        "y_axis_label": "Avis au style suspect",
    }))
    charts.append(ensure_chart(api, "Évolution mensuelle", "echarts_timeseries_line", ds_month, {
        "metrics": [metric_sql("suspect_rate", "AVG(suspect_rate)")],
        "groupby": ["main_category"],
        "x_axis": "month_ts",
        "time_grain_sqla": "P1M",
        "row_limit": 10000,
        "show_legend": True,
    }))
    charts.append(ensure_chart(api, "Top produits à risque (n ≥ 30)", "table", ds_risk, {
        "all_columns": ["title", "main_category", "n_reviews", "n_suspect", "suspect_rate", "avg_p_suspect"],
        "adhoc_filters": [{
            "clause": "WHERE", "expressionType": "SIMPLE", "subject": "n_reviews",
            "operator": ">=", "comparator": 30,
        }],
        "order_by_cols": ['["suspect_rate", false]'],
        "row_limit": 20,
        "query_mode": "raw",
    }))
    charts.append(ensure_chart(api, "Note × statut prédit", "dist_bar", ds_cube, {
        "metrics": [metric_sql("n_reviews", "SUM(n_reviews)")],
        "groupby": ["rating"],
        "columns": ["gid"],
        "adhoc_filters": [{
            "clause": "WHERE", "expressionType": "SQL",
            "sqlExpression": "gid = 0",
        }],
        "row_limit": 50,
    }))
    charts.append(ensure_chart(api, "Flux temps réel (boutique)", "table", ds_stream, {
        "all_columns": ["review_ts", "main_category", "review_source", "rating", "predicted_status", "p_suspect"],
        "order_by_cols": ['["review_ts", false]'],
        "row_limit": 50,
        "query_mode": "raw",
    }))
    charts.append(ensure_chart(api, "Avis suspects et légitimes par note", "dist_bar", ds_fact, {
        "metrics": [metric_sql("n", "COUNT(*)")],
        "groupby": ["rating"],
        "columns": ["predicted_status"],
        "row_limit": 50,
        "show_legend": True,
    }))

    listing = api.get("/api/v1/dashboard/?q=(page_size:100)")
    dash_id = find_id(listing.get("result", []), "dashboard_title", "TrustReview – modération")
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID",
                      "meta": {"text": "TrustReview – avis au style suspect (signalé par le modèle, non confirmé)"}},
    }
    row_ids = []
    for i, cid in enumerate(charts):
        row = f"ROW-{i}"
        node = f"CHART-{cid}"
        row_ids.append(row)
        position[row] = {"type": "ROW", "id": row, "children": [node], "parents": ["ROOT_ID", "GRID_ID"],
                         "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        position[node] = {"type": "CHART", "id": node, "children": [], "parents": ["ROOT_ID", "GRID_ID", row],
                          "meta": {"chartId": cid, "width": 12, "height": 50,
                                   "sliceName": f"chart-{cid}"}}
    position["GRID_ID"]["children"] = row_ids

    native_filters = [
        {"id": "NATIVE_FILTER-category", "name": "Catégorie", "filterType": "filter_select",
         "targets": [{"datasetId": ds_daily, "column": {"name": "main_category"}}],
         "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
         "defaultDataMask": {}, "controlValues": {"multiSelect": True}},
        {"id": "NATIVE_FILTER-source", "name": "Source", "filterType": "filter_select",
         "targets": [{"datasetId": ds_daily, "column": {"name": "review_source"}}],
         "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
         "defaultDataMask": {}, "controlValues": {"multiSelect": True}},
        {"id": "NATIVE_FILTER-period", "name": "Période", "filterType": "filter_time",
         "targets": [{"datasetId": ds_fact, "column": {"name": "review_ts"}}],
         "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
         "defaultDataMask": {}, "controlValues": {}},
    ]
    body = {
        "dashboard_title": "TrustReview – modération",
        "slug": "trustreview-moderation",
        "published": True,
        "position_json": json.dumps(position),
        "json_metadata": json.dumps({
            "native_filter_configuration": native_filters,
            "timed_refresh_immune_slices": [],
            "expanded_slices": {},
            "refresh_frequency": 0,
            "color_scheme": "supersetColors",
            "label_colors": {},
            "shared_label_colors": [],
            "cross_filters_enabled": True,
        }),
    }
    if dash_id:
        api.put(f"/api/v1/dashboard/{dash_id}", body)
    else:
        dash_id = api.post("/api/v1/dashboard/", body)["id"]

    # Relie les graphiques au dashboard
    for cid in charts:
        try:
            api.put(f"/api/v1/chart/{cid}", {"dashboards": [dash_id]})
        except RuntimeError:
            pass

    EXPORT.parent.mkdir(parents=True, exist_ok=True)
    raw = api._req("GET", f"/api/v1/dashboard/export/?q=!({dash_id})", raw=True)
    EXPORT.write_bytes(raw)
    print(f"DASHBOARD id={dash_id} export={EXPORT} charts={charts}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
