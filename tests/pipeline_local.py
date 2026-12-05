import sys
import types
from pathlib import Path

TRANSFORMACIONES = Path(__file__).resolve().parent.parent / "databricks" / "src" / "transformations"
CONFIGURACION = {"lima.catalogo": "lima_transit"}


def _registrar(registro, funcion, clave, valor):
    registro.setdefault(funcion.__name__, {})[clave] = valor
    return funcion


def _modulo_pipelines(registro):
    modulo = types.ModuleType("pyspark.pipelines")

    def dataset(**opciones):
        return lambda funcion: _registrar(registro, funcion, "opciones", opciones)

    def expect_all_or_drop(reglas):
        return lambda funcion: _registrar(registro, funcion, "descartar_si_falla", dict(reglas))

    def expect(nombre, condicion):
        return lambda funcion: _registrar(registro, funcion, "advertir_si_falla", {nombre: condicion})

    modulo.table = dataset
    modulo.materialized_view = dataset
    modulo.expect_all_or_drop = expect_all_or_drop
    modulo.expect = expect
    return modulo


class _Lector:
    def __init__(self, tablas):
        self._tablas = tablas

    def table(self, nombre):
        return self._tablas[nombre]


class _Configuracion:
    def get(self, clave):
        return CONFIGURACION[clave]


class SparkDePrueba:
    def __init__(self, spark, tablas):
        self.read = _Lector(tablas)
        self.readStream = _Lector(tablas)
        self.conf = _Configuracion()
        self._spark = spark


def cargar(nombre_archivo, spark, tablas):
    import pyspark

    registro = {}
    modulo = _modulo_pipelines(registro)
    anterior_modulo = sys.modules.get("pyspark.pipelines")
    anterior_atributo = getattr(pyspark, "pipelines", None)
    sys.modules["pyspark.pipelines"] = modulo
    pyspark.pipelines = modulo
    try:
        espacio = {"__name__": nombre_archivo, "spark": SparkDePrueba(spark, tablas)}
        ruta = TRANSFORMACIONES / nombre_archivo
        exec(compile(ruta.read_text(encoding="utf-8"), str(ruta), "exec"), espacio)
    finally:
        if anterior_modulo is None:
            sys.modules.pop("pyspark.pipelines", None)
        else:
            sys.modules["pyspark.pipelines"] = anterior_modulo
        if anterior_atributo is None:
            delattr(pyspark, "pipelines")
        else:
            pyspark.pipelines = anterior_atributo
    espacio["_registro"] = registro
    return espacio


def aplicar_expectativas(df, reglas):
    from pyspark.sql import functions as F

    condicion = None
    for expresion in reglas.values():
        cumple = F.coalesce(F.expr(expresion), F.lit(False))
        condicion = cumple if condicion is None else condicion & cumple
    return df.where(condicion)


def a_utc(valor):
    from datetime import timezone

    return valor.astimezone(timezone.utc)


def _texto_json(valor):
    from datetime import timezone

    return valor.astimezone(timezone.utc).isoformat(timespec="milliseconds")


def flujo(spark, filas, esquema, carpeta):
    import json

    carpeta.mkdir(parents=True, exist_ok=True)
    columnas = [parte.strip().split(" ", 1)[0] for parte in esquema.split(",")]
    lineas = [json.dumps(dict(zip(columnas, fila, strict=True)), default=_texto_json) for fila in filas]
    (carpeta / "datos.json").write_text("\n".join(lineas) + "\n", encoding="utf-8")
    return spark.readStream.schema(esquema).json(str(carpeta))


def ejecutar(spark, df, nombre, checkpoint):
    consulta = (
        df.writeStream.format("memory")
        .queryName(nombre)
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start()
    )
    consulta.awaitTermination()
    return spark.table(nombre)
