-- Repartition des avis suspects par categorie
SELECT c.main_category,
       SUM(CAST(f.is_suspect AS INT)) AS n_suspect,
       ROUND(100 * SUM(CAST(f.is_suspect AS INT))
             / SUM(SUM(CAST(f.is_suspect AS INT))) OVER (), 2) AS share_of_suspects_pct
FROM gold.fact_review f
JOIN gold.dim_category c USING (category_key)
GROUP BY c.main_category
ORDER BY n_suspect DESC;
