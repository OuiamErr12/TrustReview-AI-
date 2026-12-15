-- Indicateurs globaux
SELECT COUNT(*) AS total_reviews,
       SUM(CAST(is_suspect AS INT)) AS suspect_reviews,
       COUNT(*) - SUM(CAST(is_suspect AS INT)) AS legit_reviews,
       ROUND(100 * AVG(CAST(is_suspect AS INT)), 2) AS suspect_rate_pct
FROM gold.fact_review;
