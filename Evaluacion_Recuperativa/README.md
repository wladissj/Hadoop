cat > README.md << 'EOF'
# Evaluación recuperativa Big Data 2026 - Caso A

**Estudiante:** TU_NOMBRE
**Sede:** INACAP Renca | **Fecha:** 10-12-2026
**Caso:** A (recuperación evaluación 2)
**Flujo:** API adsb.lol → HDFS → Hive → indicadores HiveQL (I1 e I2)

## 1. Servicios operativos
Hadoop y Hive corren en contenedores Docker (`namenode`, `datanode`, `hive-metastore-postgresql`, `hive-metastore`, `hive-server`), levantados con `docker compose up -d`.

![Servicios](evidencias/01_servicios.png)

## 2. Captura automatizada
Script `codigo/captura_adsb.py`: 30 consultas a `https://api.adsb.lol/v2/point/-33.393/-70.785/150`, una cada 10 segundos. Cada observación del arreglo `ac` se guarda con el campo `now` de la respuesta en `datos/observaciones.jsonl` (JSON Lines).

Resultado: **166 observaciones**. La consulta 28 falló por timeout de la API (`Read timed out`), por lo que respondieron 29 de las 30 consultas. El script continuó con las siguientes.

![Captura](evidencias/02_captura.png)

## 3. Verificación local
Se verificó la estructura, la marca temporal `now` en cada registro y la cantidad de líneas (166).

![Conteo local](evidencias/03_conteo_local.png)

## 4. Almacenamiento en HDFS
```bash
docker cp observaciones.jsonl namenode:/tmp/observaciones.jsonl
docker exec namenode hdfs dfs -mkdir -p /user/root/evaluacion_recuperativa/adsb
docker exec namenode hdfs dfs -put -f /tmp/observaciones.jsonl /user/root/evaluacion_recuperativa/adsb/
docker exec namenode hdfs dfs -ls /user/root/evaluacion_recuperativa/adsb
```
![HDFS ls](evidencias/04_hdfs_ls.png)

## 5. Verificación en HDFS
Existencia (`-test -e`), contenido (`-cat | head`) y conteo (`-cat | wc -l`): **166 registros**, igual que en local.

![HDFS conteo](evidencias/05_hdfs_conteo.png)

## 6. Tabla Hive desde HDFS
Tabla externa `adsb.observaciones` con `JsonSerDe` sobre `/user/root/evaluacion_recuperativa/adsb/` (`codigo/crear_tabla.hql`). `COUNT(*)` = **166**.

![Tabla Hive](evidencias/06_hive_tabla.png)

## 7. Indicadores
La vista `obs_validas` (`codigo/vista_obs_validas.hql`) clasifica la altitud en `en_tierra`, `baja` (< 10.000 ft), `media` (10.000 a < 25.000) y `alta` (25.000 o más), y excluye altitudes ausentes o inválidas. La columna `orden` solo ordena los rangos (1 en tierra, 2 baja, 3 media, 4 alta). Los indicadores se calculan sobre observaciones acumuladas, no aeronaves únicas.

### I1: observaciones por rango de altitud
`codigo/indicador_I1.hql`
