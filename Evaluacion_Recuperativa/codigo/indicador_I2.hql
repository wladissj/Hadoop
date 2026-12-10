ADD JAR /opt/hive/hcatalog/share/hcatalog/hive-hcatalog-core-2.3.2.jar;
USE adsb;
set hive.cli.print.header=true;
SELECT rango, ROUND(AVG(gs), 2) AS velocidad_promedio_kt
FROM obs_validas
WHERE rango <> 'en_tierra' AND gs IS NOT NULL
GROUP BY rango, orden
ORDER BY orden;
