from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOGO = spark.conf.get("lima.catalogo")

ESQUEMA = (
    "evento_id STRING, bus_id STRING, corredor STRING, sentido STRING, ts_evento TIMESTAMP, lat DOUBLE, lon DOUBLE, "
    "km_ruta DOUBLE, velocidad_kmh DOUBLE, pasajeros INT, capacidad INT, version_esquema INT"
)

REGLAS = {
    "evento_id_presente": "evento_id IS NOT NULL",
    "bus_presente": "bus_id IS NOT NULL",
    "ts_evento_presente": "ts_evento IS NOT NULL",
    "corredor_conocido": "corredor IN ('javier_prado', 'via_expresa', 'panamericana_sur')",
    "sentido_conocido": "sentido IN ('ida', 'vuelta')",
    "gps_en_lima": "lat BETWEEN -12.35 AND -11.70 AND lon BETWEEN -77.25 AND -76.70",
    "velocidad_valida": "velocidad_kmh IS NOT NULL AND velocidad_kmh BETWEEN 0 AND 120",
    "pasajeros_validos": "pasajeros IS NOT NULL AND capacidad > 0 AND pasajeros BETWEEN 0 AND capacidad",
}


def eventos_parseados():
    return (
        spark.readStream.table(f"{CATALOGO}.bronze.eventos_crudos")
        .select(F.from_json("valor", ESQUEMA).alias("e"), "valor", "particion", "desplazamiento", "ts_ingesta")
        .select("e.*", "valor", "particion", "desplazamiento", "ts_ingesta")
    )


@dp.table(
    name=f"{CATALOGO}.silver.posiciones",
    comment="Posiciones válidas y sin duplicados; los eventos que llegan después del watermark se descartan",
)
@dp.expect_all_or_drop(REGLAS)
def posiciones():
    return (
        eventos_parseados()
        .withWatermark("ts_evento", "10 minutes")
        .dropDuplicatesWithinWatermark(["evento_id"])
        .withColumn("tramo_km", F.floor("km_ruta").cast("int"))
        .withColumn("ocupacion", F.round(F.col("pasajeros") / F.col("capacidad"), 3))
        .withColumn("latencia_s", F.round(F.col("ts_ingesta").cast("double") - F.col("ts_evento").cast("double"), 3))
        .drop("valor")
    )


@dp.table(
    name=f"{CATALOGO}.silver.eventos_rechazados",
    comment="Cuarentena: cada evento que falla una regla, con la lista de reglas, el mensaje original y su offset",
)
def eventos_rechazados():
    fallas = [F.when(~F.coalesce(F.expr(condicion), F.lit(False)), F.lit(nombre)) for nombre, condicion in REGLAS.items()]
    return (
        eventos_parseados()
        .withColumn("reglas_fallidas", F.filter(F.array(*fallas), lambda regla: regla.isNotNull()))
        .where(F.size("reglas_fallidas") > 0)
        .select(
            "reglas_fallidas",
            "evento_id",
            "bus_id",
            "ts_evento",
            "valor",
            "particion",
            "desplazamiento",
            "ts_ingesta",
            F.current_timestamp().alias("ts_procesamiento"),
        )
    )
