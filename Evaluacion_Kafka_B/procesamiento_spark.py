# -*- coding: utf-8 -*-
import json
import os
import time
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType
from pyspark.sql.window import Window

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "bicing_abastecimiento_Monj3L0k0")
STREAM_CHECKPOINT = os.getenv(
    "STREAM_CHECKPOINT", "/tmp/chk_bicing_streaming_Monj3L0k0_evalB_v3"
)
STREAM_WAIT_SEC = int(os.getenv("STREAM_WAIT_SEC", "25"))
JSON_OUT_PATH = os.getenv("JSON_OUT_PATH", "/tmp/evalB_out/indicadores.json")


def construir_esquema_estacion():
    return StructType([
        StructField("station_id", StringType(), True),
        StructField("num_bikes_available", IntegerType(), True),
        StructField("num_docks_available", IntegerType(), True),
        StructField("last_reported", LongType(), True),
    ])


def calcular_indicadores_df(df_registros):
    df_validos = df_registros.filter(
        F.col("station_id").isNotNull() & F.col("last_reported").isNotNull()
    ).withColumn(
        "num_bikes_available",
        F.coalesce(F.col("num_bikes_available").cast("int"), F.lit(0)),
    ).withColumn(
        "num_docks_available",
        F.coalesce(F.col("num_docks_available").cast("int"), F.lit(0)),
    ).withColumn(
        "last_reported",
        F.col("last_reported").cast("long"),
    )

    w = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc(),
        F.col("num_bikes_available").desc(),
        F.col("num_docks_available").desc(),
    )
    df_ultimas = (
        df_validos.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    agg = df_ultimas.agg(
        F.count("*").alias("total_estaciones"),
        F.sum(F.when(F.col("num_bikes_available") == 0, 1).otherwise(0)).alias(
            "estaciones_sin_bicicletas"
        ),
        F.sum(F.when(F.col("num_bikes_available") > 0, 1).otherwise(0)).alias(
            "estaciones_con_bicicletas"
        ),
    ).collect()[0]

    total = int(agg["total_estaciones"] or 0)
    sin_bici = int(agg["estaciones_sin_bicicletas"] or 0)
    con_bici = int(agg["estaciones_con_bicicletas"] or 0)
    fecha_calculo = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    if total == 0:
        porcentaje = None
    else:
        porcentaje = round((sin_bici / float(total)) * 100.0, 2)

    return {
        "fecha_calculo": fecha_calculo,
        "total_estaciones": total,
        "estaciones_sin_bicicletas": sin_bici,
        "estaciones_con_bicicletas": con_bici,
        "porcentaje_estaciones_sin_bicicletas": porcentaje,
    }


def guardar_json(indicadores):
    out_dir = os.path.dirname(JSON_OUT_PATH)
    if out_dir and not os.path.exists(out_dir):
        os.makedirs(out_dir)
    with open(JSON_OUT_PATH, "w") as f:
        json.dump(indicadores, f, indent=2)
        f.write("\n")


def main():
    spark = (
        SparkSession.builder.appName("EvaluacionKafkaBicingStructuredStreaming")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    esquema = construir_esquema_estacion()
    estado = {"indicadores": None}

    df_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    df_parsed = (
        df_kafka.selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS json_str")
        .select(F.from_json(F.col("json_str"), esquema).alias("data"))
        .select(
            F.col("data.station_id").alias("station_id"),
            F.col("data.num_bikes_available").alias("num_bikes_available"),
            F.col("data.num_docks_available").alias("num_docks_available"),
            F.col("data.last_reported").alias("last_reported"),
        )
        .filter(F.col("station_id").isNotNull() & F.col("last_reported").isNotNull())
    )

    def procesar_microbatch(batch_df, batch_id):
        count = batch_df.count()
        print("--- Microbatch {} recibido en Structured Streaming (filas: {}) ---".format(batch_id, count))
        if count > 0:
            batch_df.show(10, truncate=False)
            ind = calcular_indicadores_df(batch_df)
            estado["indicadores"] = ind
            guardar_json(ind)

    query = (
        df_parsed.writeStream.foreachBatch(procesar_microbatch)
        .option("checkpointLocation", STREAM_CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("=== Structured Streaming activo sobre topico: {} ===".format(KAFKA_TOPIC))
    print("Checkpoint: {} | Esperando {}s...".format(STREAM_CHECKPOINT, STREAM_WAIT_SEC))
    time.sleep(STREAM_WAIT_SEC)

    query.stop()
    print("=== Streaming detenido ===")

    if estado["indicadores"] is None:
        estado["indicadores"] = {
            "fecha_calculo": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC"),
            "total_estaciones": 0,
            "estaciones_sin_bicicletas": 0,
            "estaciones_con_bicicletas": 0,
            "porcentaje_estaciones_sin_bicicletas": None,
        }
        guardar_json(estado["indicadores"])

    print("=== Indicadores finales (ultima observacion por estacion) ===")
    print(json.dumps(estado["indicadores"], indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
