# Evaluación recuperativa Big Data 2026 - Caso A
 
**Estudiante:** COMPLETAR_NOMBRE
**Sede:** INACAP Renca | **Fecha:** 10-12-2026
**Caso:** A (recuperación evaluación 2)
**Flujo:** API adsb.lol → HDFS → Hive → indicadores HiveQL (I1 e I2)
 
## 1. Servicios operativos
 
Hadoop y Hive corren en contenedores Docker (`namenode`, `datanode`, `hive-metastore-postgresql`, `hive-metastore`, `hive-server`), levantados con:
 
```bash
docker compose up -d namenode datanode hive-metastore-postgresql hive-metastore hive-server
```
 
![Servicios](evidencias/01_servicios.png)
 
## 2. Captura automatizada
 
Script `codigo/captura_adsb.py`: 30 consultas a `https://api.adsb.lol/v2/point/-33.393/-70.785/150`, una cada 10 segundos. Cada observación del arreglo `ac` se guarda junto con el campo `now` de su respuesta en `datos/observaciones.jsonl` (JSON Lines, una observación por línea). El log completo está en `datos/log_captura.txt`.
 
Resultado: **166 observaciones acumuladas**. La consulta 28 falló por timeout de la API (`Read timed out`), por lo que respondieron 29 de las 30 consultas; el script continuó con las siguientes.
 
![Captura](evidencias/02_captura.png)
 
## 3. Verificación local
 
Se verificó la estructura de los registros, la presencia de la marca temporal `now` en cada línea y la cantidad total de registros (166).
 
```bash
wc -l observaciones.jsonl
head -n 3 observaciones.jsonl
grep -c '"now"' observaciones.jsonl
```
 
![Conteo local](evidencias/03_conteo_local.png)
 
## 4. Almacenamiento en HDFS
 
```bash
docker cp observaciones.jsonl namenode:/tmp/observaciones.jsonl
docker exec namenode hdfs dfs -mkdir -p /user/root/evaluacion_recuperativa/adsb
docker exec namenode hdfs dfs -put -f /tmp/observaciones.jsonl /user/root/evaluacion_recuperativa/adsb/
docker exec namenode hdfs dfs -ls /user/root/evaluacion_recuperativa/adsb
```
 
![HDFS ls](evidencias/04_hdfs_ls.png)
 
## 5. Verificación de registros en HDFS
 
Se comprobó la existencia del archivo (`-test -e`), su contenido (`-cat | head`) y la cantidad de registros (`-cat | wc -l`): **166 registros**, igual que en el archivo local.
 
![HDFS conteo](evidencias/05_hdfs_conteo.png)
 
## 6. Tabla Hive desde HDFS
 
Tabla externa `adsb.observaciones` con `JsonSerDe`, apuntando al directorio de HDFS (`codigo/crear_tabla.hql`). Se verificó con `DESCRIBE`, `SELECT ... LIMIT 5` y `COUNT(*)` = **166**, igual que en local y en HDFS (`codigo/verificar_tabla.hql`).
 
Definición de la tabla:
 
![Definición de la tabla](evidencias/06a_hive_definicion_tabla.png)
 
Muestra de registros y conteo:
 
![Tabla Hive](evidencias/06_hive_tabla.png)
 
## 7. Indicadores
 
La vista `obs_validas` (`codigo/vista_obs_validas.hql`) clasifica la altitud en:
 
- `en_tierra`: `alt_baro = 'ground'`
- `baja`: menos de 10.000 pies
- `media`: desde 10.000 hasta menos de 25.000
- `alta`: 25.000 o más
 
Se excluyen altitudes ausentes o inválidas. La columna `orden` solo sirve para ordenar los rangos (1 en tierra, 2 baja, 3 media, 4 alta). Ambos indicadores se calculan sobre observaciones acumuladas, no sobre aeronaves únicas.
 
Control de la vista: `COUNT(*)` sobre `obs_validas` = 166, es decir, **no se descartó ninguna observación** por altitud inválida o ausente.
 
![Conteo de la vista](evidencias/06b_hive_conteo_vista.png)
 
### I1: observaciones por rango de altitud
 
Consulta: `codigo/indicador_I1.hql`. Resultado en `datos/resultado_I1.txt`.
 
| rango | cantidad_observaciones |
|---|---|
| baja | 127 |
| media | 16 |
| alta | 23 |
 
La suma es 127 + 16 + 23 = 166. No aparece el rango `en_tierra` porque ninguna observación capturada estaba en tierra.
 
![I1](evidencias/07_I1.png)
 
### I2: velocidad promedio (nudos) por rango de altitud
 
Consulta: `codigo/indicador_I2.hql`. Excluye observaciones en tierra y las sin altitud o velocidad válida. Resultado en `datos/resultado_I2.txt`.
 
| rango | velocidad_promedio_kt |
|---|---|
| baja | COMPLETAR |
| media | COMPLETAR |
| alta | COMPLETAR |
 
![I2](evidencias/08_I2.png)
 
## Estructura del repositorio
 
- `codigo/`: script de captura (`captura_adsb.py`) y scripts HiveQL (`crear_tabla.hql`, `verificar_tabla.hql`, `vista_obs_validas.hql`, `indicador_I1.hql`, `indicador_I2.hql`, `control_descartes.hql`).
- `datos/`: `observaciones.jsonl`, `log_captura.txt` y archivos de resultados (`resultado_I1.txt`, `resultado_I2.txt`, `resultado_control.txt`).
- `evidencias/`: capturas de ejecución en PNG.
 
