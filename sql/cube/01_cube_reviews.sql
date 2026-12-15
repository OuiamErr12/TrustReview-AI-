-- Cube complet categorie x mois x note, materialise dans gold.cube_reviews (§ 6.3)
CREATE OR REPLACE TABLE gold.cube_reviews USING DELTA AS
SELECT c.main_category, d.year, d.month, f.rating,
       GROUPING_ID(c.main_category, d.year, d.month, f.rating) AS gid,
       COUNT(*)                                   AS n_reviews,
       SUM(CAST(f.is_suspect AS INT))             AS n_suspect,
       COUNT(*) - SUM(CAST(f.is_suspect AS INT))  AS n_legit,
       ROUND(AVG(CAST(f.is_suspect AS INT)), 4)   AS suspect_rate
FROM gold.fact_review f
JOIN gold.dim_category c ON f.category_key = c.category_key
JOIN gold.dim_date d     ON f.date_key = d.date_key
GROUP BY CUBE (c.main_category, (d.year, d.month), f.rating);
