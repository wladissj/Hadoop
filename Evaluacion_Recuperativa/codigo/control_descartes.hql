ADD JAR /opt/hive/hcatalog/share/hcatalog/hive-hcatalog-core-2.3.2.jar;
USE adsb;
set hive.cli.print.header=true;
SELECT (SELECT COUNT(*) FROM observaciones) AS total,
       (SELECT COUNT(*) FROM obs_validas) AS con_altitud_valida,
       (SELECT COUNT(*) FROM observaciones) - (SELECT COUNT(*) FROM obs_validas) AS descartados;
