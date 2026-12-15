"""Great Expectations 1.x sur Silver (§ 14.2). Deux suites par table : critique (bloquante) et avertissement.

Les Data Docs HTML sont publiées dans quality/gx/uncommitted/data_docs/local_site/index.html.
Code de retour 1 si une attente critique échoue (la tâche Airflow gx_validate_silver échoue alors).

Usage : spark-submit /opt/trustreview/jobs/gx_validate.py
"""
import json
import sys

import great_expectations as gx
import great_expectations.expectations as gxe

from common.ops import ops_conn
from common.spark import get_spark

PROJECT = "/opt/quality"
AMAZON_CATEGORIES = ["Pet_Supplies", "Toys_and_Games", "Sports_and_Outdoors"]
FAKE_CATEGORIES = ["Kindle_Store", "Books", "Pet_Supplies", "Home_and_Kitchen", "Electronics", "Sports_and_Outdoors",
                   "Tools_and_Home_Improvement", "Clothing_Shoes_and_Jewelry", "Toys_and_Games", "Movies_and_TV"]


def previous_count(table):
    with ops_conn() as c, c.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS ops.gx_runs (table_name TEXT, run_at TIMESTAMPTZ DEFAULT now(), "
                    "row_count BIGINT, critical_success BOOLEAN, details JSONB)")
        cur.execute("SELECT row_count FROM ops.gx_runs WHERE table_name=%s AND critical_success ORDER BY run_at DESC LIMIT 1",
                    (table,))
        r = cur.fetchone()
        return r[0] if r else None


def save_run(table, n, ok, details):
    with ops_conn() as c, c.cursor() as cur:
        cur.execute("INSERT INTO ops.gx_runs (table_name, row_count, critical_success, details) VALUES (%s,%s,%s,%s)",
                    (table, n, ok, json.dumps(details)))


def suites_for(table, prev):
    if table == "silver.reviews":
        critical = [gxe.ExpectColumnValuesToNotBeNull(column=c) for c in ("review_id", "text_clean", "rating", "review_ts")]
        critical += [
            gxe.ExpectColumnValuesToBeUnique(column="review_id"),
            gxe.ExpectColumnValuesToBeBetween(column="rating", min_value=1, max_value=5),
            gxe.ExpectColumnValuesToBeBetween(column="review_ts", min_value="1995-01-01T00:00:00",
                                              max_value="2100-01-01T00:00:00"),  # date future : contrôlée avant Silver
            gxe.ExpectColumnValuesToMatchRegex(column="user_pseudo_id", regex=r"^[0-9a-f]{64}$"),
        ]
        warning = [
            gxe.ExpectColumnValueLengthsToBeBetween(column="text_clean", min_value=1, max_value=20000),
            gxe.ExpectColumnValuesToBeInSet(column="source_system", value_set=["amazon", "shop"]),
            gxe.ExpectColumnValuesToBeInSet(column="category", value_set=AMAZON_CATEGORIES),
            gxe.ExpectTableRowCountToBeBetween(min_value=prev or 1),
        ]
    else:
        critical = [
            gxe.ExpectColumnValuesToNotBeNull(column="label"),
            gxe.ExpectColumnValuesToBeInSet(column="label", value_set=[0, 1]),
            gxe.ExpectColumnMeanToBeBetween(column="label", min_value=0.4, max_value=0.6),
            gxe.ExpectColumnValuesToBeUnique(column="review_id"),
        ]
        warning = [
            gxe.ExpectColumnValuesToBeInSet(column="category", value_set=FAKE_CATEGORIES),
            gxe.ExpectColumnValueLengthsToBeBetween(column="text_clean", min_value=1, max_value=20000),
            gxe.ExpectTableRowCountToBeBetween(min_value=prev or 1),
        ]
    return {"critical": critical, "warning": warning}


def main():
    spark = get_spark("trustreview-gx-validate", cores=3)
    ctx = gx.get_context(mode="file", project_root_dir=PROJECT)
    ds = ctx.data_sources.add_or_update_spark(name="silver")
    all_ok, summary = True, {}
    for table in ("silver.reviews", "silver.labelled_reviews"):
        df = spark.table(table).cache()
        n = df.count()
        name = table.replace(".", "_")
        try:
            asset = ds.get_asset(name)
        except LookupError:
            asset = ds.add_dataframe_asset(name=name)
        try:
            bd = asset.get_batch_definition("whole")
        except (KeyError, LookupError, ValueError):
            bd = asset.add_batch_definition_whole_dataframe("whole")
        vds = []
        suites = suites_for(table, previous_count(table))
        for level, expectations in suites.items():
            suite = ctx.suites.add_or_update(gx.ExpectationSuite(name=f"{name}_{level}", meta={"level": level}))
            for e in expectations:
                suite.add_expectation(e)
            suite.save()
            vds.append(ctx.validation_definitions.add_or_update(
                gx.ValidationDefinition(name=f"{name}_{level}_vd", data=bd, suite=suite)))
        cp = ctx.checkpoints.add_or_update(gx.Checkpoint(
            name=f"{name}_checkpoint", validation_definitions=vds,
            actions=[gx.checkpoint.UpdateDataDocsAction(name="data_docs")]))
        res = cp.run(batch_parameters={"dataframe": df})
        details = {}
        for vr in res.run_results.values():
            level = "critical" if vr.suite_name.endswith("_critical") else "warning"
            failed = [f"{r.expectation_config.type}({r.expectation_config.kwargs.get('column', '')}) "
                      f"unexpected={r.result.get('unexpected_count', r.result.get('observed_value'))}"
                      for r in vr.results if not r.success]
            details[level] = {"success": vr.success, "evaluated": len(vr.results), "failed": failed}
        ok = details["critical"]["success"]
        all_ok &= ok
        save_run(table, n, ok, details)
        summary[table] = {"rows": n, **details}
        df.unpersist()
    print("GX_RESULT", json.dumps(summary, indent=1))
    print("DATA_DOCS", ctx.get_docs_sites_urls())
    spark.stop()
    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
