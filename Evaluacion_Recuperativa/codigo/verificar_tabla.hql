ADD JAR /opt/hive/hcatalog/share/hcatalog/hive-hcatalog-core-2.3.2.jar;
USE adsb;
DESCRIBE observaciones;
SELECT hex, flight, alt_baro, gs, lat, lon, `now` FROM observaciones LIMIT 5;
SELECT COUNT(*) AS total_registros FROM observaciones;
