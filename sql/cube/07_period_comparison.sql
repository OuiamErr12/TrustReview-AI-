-- Comparaison de deux periodes (3 derniers mois contre les 3 precedents), par categorie.
-- Sur l'historique, current_date() est remplace par la date maximale des donnees (ref.max_date).
WITH ref AS (SELECT MAX(d.date) AS max_date FROM gold.fact_review f JOIN gold.dim_date d USING (date_key)
             WHERE f.review_source = 'amazon_history')
SELECT c.main_category,
       AVG(CASE WHEN d.date >= add_months(ref.max_date, -3)
                THEN CAST(f.is_suspect AS INT) END) AS rate_last_3m,
       AVG(CASE WHEN d.date <  add_months(ref.max_date, -3)
                 AND d.date >= add_months(ref.max_date, -6)
                THEN CAST(f.is_suspect AS INT) END) AS rate_prev_3m
FROM gold.fact_review f
JOIN gold.dim_date d USING (date_key)
JOIN gold.dim_category c USING (category_key)
CROSS JOIN ref
WHERE f.review_source = 'amazon_history'
GROUP BY c.main_category;
