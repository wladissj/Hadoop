CREATE DATABASE IF NOT EXISTS adsb;
USE adsb;
ADD JAR /opt/hive/hcatalog/share/hcatalog/hive-hcatalog-core-2.3.2.jar;

DROP TABLE IF EXISTS observaciones;
CREATE EXTERNAL TABLE observaciones (
  hex      STRING,
  flight   STRING,
  alt_baro STRING,
  gs       DOUBLE,
  lat      DOUBLE,
  lon      DOUBLE,
  `now`    BIGINT
)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/user/root/evaluacion_recuperativa/adsb/';
