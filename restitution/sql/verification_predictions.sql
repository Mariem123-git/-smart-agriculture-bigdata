SELECT COUNT(*) AS total FROM predictions_et0;                      -- 1550
SELECT COUNT(DISTINCT region_id) AS villes FROM predictions_et0;    -- 50
SELECT region_id, COUNT(*) AS n FROM predictions_et0
GROUP BY region_id HAVING n <> 31;                                  -- aucune ligne
SELECT COUNT(*) AS sans_reel FROM predictions_et0 WHERE et0_reel IS NULL;  -- 0
SELECT ROUND(AVG(ABS(erreur)), 4) AS mae, ROUND(SQRT(AVG(erreur * erreur)), 4) AS rmse
FROM predictions_et0;                                               -- 0.4348 / 0.6455
SELECT * FROM metriques_modele WHERE periode = '2025-01';
