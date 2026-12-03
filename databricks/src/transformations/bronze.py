from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOGO = spark.conf.get("lima.catalogo")
NAMESPACE = spark.conf.get("lima.eh.namespace")
CONEXION = dbutils.secrets.get(scope=spark.conf.get("lima.eh.scope"), key=spark.conf.get("lima.eh.clave"))

OPCIONES_KAFKA = {
    "kafka.bootstrap.servers": f"{NAMESPACE}.servicebus.windows.net:9093",
    "subscribe": spark.conf.get("lima.eh.topico"),
    "kafka.group.id": spark.conf.get("lima.eh.grupo"),
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.sasl.jaas.config": (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="$ConnectionString" password="{CONEXION}";'
    ),
    "kafka.request.timeout.ms": "60000",
    "kafka.session.timeout.ms": "30000",
    "startingOffsets": spark.conf.get("lima.kafka.offsets_iniciales"),
    "failOnDataLoss": "false",
    "maxOffsetsPerTrigger": "50000",
}


@dp.table(
    name=f"{CATALOGO}.bronze.eventos_crudos",
    comment="Eventos tal como llegan de Event Hubs por el endpoint Kafka, con su partición, offset y hora de ingesta",
    table_properties={"pipelines.reset.allowed": "false"},
)
@dp.expect("valor_presente", "valor IS NOT NULL")
def eventos_crudos():
    return (
        spark.readStream.format("kafka")
        .options(**OPCIONES_KAFKA)
        .load()
        .select(
            F.col("key").cast("string").alias("clave"),
            F.col("value").cast("string").alias("valor"),
            F.col("topic").alias("topico"),
            F.col("partition").alias("particion"),
            F.col("offset").alias("desplazamiento"),
            F.col("timestamp").alias("ts_ingesta"),
            F.current_timestamp().alias("ts_procesamiento"),
        )
    )
