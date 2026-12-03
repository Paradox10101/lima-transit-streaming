from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOGO = spark.conf.get("lima.catalogo")
UMBRAL_CONGESTION_KMH = 5
MINUTOS_MINIMOS_CONGESTION = 15


@dp.table(
    name=f"{CATALOGO}.gold.velocidad_tramo_5min",
    comment="Velocidad, ocupación y latencia por corredor, sentido y kilómetro, en ventanas de 5 minutos con watermark de 3 minutos",
)
def velocidad_tramo_5min():
    return (
        spark.readStream.table(f"{CATALOGO}.silver.posiciones")
        .withWatermark("ts_evento", "3 minutes")
        .groupBy(F.window("ts_evento", "5 minutes").alias("ventana"), "corredor", "sentido", "tramo_km")
        .agg(
            F.round(F.avg("velocidad_kmh"), 1).alias("velocidad_promedio_kmh"),
            F.count("*").alias("eventos"),
            F.approx_count_distinct("bus_id").alias("buses"),
            F.round(F.avg("ocupacion"), 3).alias("ocupacion_promedio"),
            F.round(F.avg("latencia_s"), 2).alias("latencia_promedio_s"),
        )
        .select(
            F.col("ventana.start").alias("inicio"),
            F.col("ventana.end").alias("fin"),
            "corredor",
            "sentido",
            "tramo_km",
            "velocidad_promedio_kmh",
            "eventos",
            "buses",
            "ocupacion_promedio",
            "latencia_promedio_s",
        )
    )


@dp.materialized_view(
    name=f"{CATALOGO}.gold.estado_actual_buses",
    comment="Última posición conocida de cada bus, para el mapa del dashboard",
)
def estado_actual_buses():
    columnas = ["ts_evento", "corredor", "sentido", "lat", "lon", "km_ruta", "velocidad_kmh", "pasajeros", "ocupacion", "latencia_s"]
    return (
        spark.read.table(f"{CATALOGO}.silver.posiciones")
        .groupBy("bus_id")
        .agg(F.max_by(F.struct(*columnas), "ts_evento").alias("ultimo"))
        .select("bus_id", "ultimo.*")
    )


@dp.materialized_view(
    name=f"{CATALOGO}.gold.episodios_congestion",
    comment="Tramos con velocidad promedio menor a 5 km/h durante 15 minutos o más seguidos",
)
def episodios_congestion():
    clave = ["corredor", "sentido", "tramo_km"]
    orden = Window.partitionBy(*clave).orderBy("inicio")
    lentas = spark.read.table(f"{CATALOGO}.gold.velocidad_tramo_5min").where(
        F.col("velocidad_promedio_kmh") < UMBRAL_CONGESTION_KMH
    )
    return (
        lentas.withColumn("fin_anterior", F.lag("fin").over(orden))
        .withColumn("nuevo", F.when(F.col("fin_anterior") == F.col("inicio"), 0).otherwise(1))
        .withColumn("episodio", F.sum("nuevo").over(orden))
        .groupBy(*clave, "episodio")
        .agg(
            F.min("inicio").alias("inicio"),
            F.max("fin").alias("fin"),
            F.round(F.avg("velocidad_promedio_kmh"), 1).alias("velocidad_promedio_kmh"),
            F.sum("eventos").alias("eventos"),
        )
        .withColumn("duracion_min", (F.col("fin").cast("long") - F.col("inicio").cast("long")) / 60)
        .where(F.col("duracion_min") >= MINUTOS_MINIMOS_CONGESTION)
        .drop("episodio")
    )
