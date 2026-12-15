-- Repartition par note et statut predit, avec sous-totaux (ROLLUP)
-- Tri dans une requete externe : apres l'agregation, l'alias rating du SELECT masque f.rating.
SELECT COALESCE(CAST(r AS STRING), 'Toutes') AS rating,
       COALESCE(ps, 'Tous') AS predicted_status,
       n_reviews
FROM (SELECT f.rating AS r, s.predicted_status AS ps, COUNT(*) AS n_reviews
      FROM gold.fact_review f JOIN gold.dim_status s USING (status_key)
      GROUP BY ROLLUP (f.rating, s.predicted_status))
ORDER BY r NULLS LAST, ps NULLS LAST;
