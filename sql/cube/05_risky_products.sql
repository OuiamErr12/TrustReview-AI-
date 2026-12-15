-- Produits a taux eleve d'avis suspects (au moins 30 avis), top 10 par categorie
SELECT * FROM (
  SELECT p.parent_asin, p.title, c.main_category,
         COUNT(*) AS n_reviews,
         SUM(CAST(f.is_suspect AS INT)) AS n_suspect,
         ROUND(AVG(CAST(f.is_suspect AS INT)), 3) AS suspect_rate,
         DENSE_RANK() OVER (PARTITION BY c.main_category
                            ORDER BY AVG(CAST(f.is_suspect AS INT)) DESC) AS rank_in_category
  FROM gold.fact_review f
  JOIN gold.dim_product p  USING (product_key)
  JOIN gold.dim_category c USING (category_key)
  GROUP BY p.parent_asin, p.title, c.main_category
  HAVING COUNT(*) >= 30
) WHERE rank_in_category <= 10
ORDER BY main_category, rank_in_category;
