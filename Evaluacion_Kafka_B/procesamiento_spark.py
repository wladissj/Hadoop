import argparse
import os

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

GITHUB_USER = "wladissj"
TOPIC = "bicing_abastecimiento_" + GITHUB_USER
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "172.27.1.16:9092")

BASE = "file:///tmp/evaluacion_kafka_b"
RUTA_REGISTROS = BASE + "/registros_parquet"
CHECKPOINT = BASE + "/checkpoint_bicing_b"
RUTA_JSON = BASE + "/indicadores_json"

ESQUEMA = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType()),
])


def calcular_indicadores(df):
    w = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc_nulls_last(),
        F.col("kafka_timestamp").desc(),
        F.col("kafka_offset").desc(),
    )
    ultimas = (df.filter(F.col("station_id").isNotNull() & F.col("num_bikes_available").isNotNull())
                 .withColumn("rn", F.row_number().over(w))
                 .filter(F.col("rn") == 1))
    agg = ultimas.agg(
        F.count(F.lit(1)).alias("total_estaciones"),
        F.coalesce(F.sum(F.when(F.col("num_bikes_available") == 0, 1).otherwise(0)), F.lit(0)).alias("estaciones_sin_bicicletas"),
        F.coalesce(F.sum(F.when(F.col("num_bikes_available") > 0, 1).otherwise(0)), F.lit(0)).alias("estaciones_con_bicicletas"),
    )
    return agg.select(
        F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("fecha_calculo"),
        "total_estaciones",
        "estaciones_sin_bicicletas",
        "estaciones_con_bicicletas",
        F.when(F.col("total_estaciones") > 0,
               F.round(F.col("estaciones_sin_bicicletas") / F.col("total_estaciones") * 100, 2)
               ).alias("porcentaje_estaciones_sin_bicicletas"),
    )


def modo_stream(spark, duracion):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "earliest")
           .load())
    parsed = (raw.select(
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
                F.col("timestamp").alias("kafka_timestamp"),
                F.from_json(F.col("value").cast("string"), ESQUEMA).alias("d"))
              .select("kafka_partition", "kafka_offset", "kafka_timestamp", "d.*"))

    def procesar_lote(batch_df, batch_id):
        n = batch_df.count()
        print("\n=== [STREAMING] micro-lote %s: %d eventos nuevos ===" % (batch_id, n))
        if n == 0:
            return
        batch_df.orderBy("kafka_partition", "kafka_offset").show(5, truncate=False)
        batch_df.write.mode("append").parquet(RUTA_REGISTROS)
        acumulado = spark.read.parquet(RUTA_REGISTROS)
        print("Registros acumulados: %d" % acumulado.count())
        calcular_indicadores(acumulado).show(truncate=False)

    q = (parsed.writeStream
         .foreachBatch(procesar_lote)
         .option("checkpointLocation", CHECKPOINT)
         .trigger(processingTime="10 seconds")
         .start())
    q.awaitTermination(duracion)
    q.stop()


def modo_batch(spark):
    df = spark.read.parquet(RUTA_REGISTROS)
    ind = calcular_indicadores(df)
    print("\n=== [BATCH] indicadores finales (corte analitico) ===")
    ind.show(truncate=False)
    ind.coalesce(1).write.mode("overwrite").json(RUTA_JSON)
    print("JSON escrito en " + RUTA_JSON)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("modo", choices=["stream", "batch"])
    ap.add_argument("--duracion", type=int, default=180)
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("bicing_abastecimiento_B")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    if a.modo == "stream":
        modo_stream(spark, a.duracion)
    else:
        modo_batch(spark)
    spark.stop()
