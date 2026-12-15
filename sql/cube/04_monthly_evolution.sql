-- Evolution mensuelle et variation par rapport au mois precedent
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
