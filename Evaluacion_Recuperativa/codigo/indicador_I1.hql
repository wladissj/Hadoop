ADD JAR /opt/hive/hcatalog/share/hcatalog/hive-hcatalog-core-2.3.2.jar;
USE adsb;
set hive.cli.print.header=true;
SELECT rango, COUNT(*) AS cantidad_observaciones, MIN(orden) AS orden
FROM obs_validas
GROUP BY rango
ORDER BY orden;
