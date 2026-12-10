ADD JAR /opt/hive/hcatalog/share/hcatalog/hive-hcatalog-core-2.3.2.jar;
USE adsb;
DROP VIEW IF EXISTS obs_validas;
CREATE VIEW obs_validas AS
SELECT hex, flight, gs, lat, lon, `now`,
  CASE WHEN alt_baro = 'ground' THEN 'en_tierra'
       WHEN CAST(alt_baro AS DOUBLE) < 10000 THEN 'baja'
       WHEN CAST(alt_baro AS DOUBLE) < 25000 THEN 'media'
       ELSE 'alta' END AS rango,
  CASE WHEN alt_baro = 'ground' THEN 1
       WHEN CAST(alt_baro AS DOUBLE) < 10000 THEN 2
       WHEN CAST(alt_baro AS DOUBLE) < 25000 THEN 3
       ELSE 4 END AS orden
FROM observaciones
WHERE alt_baro = 'ground' OR CAST(alt_baro AS DOUBLE) IS NOT NULL;
