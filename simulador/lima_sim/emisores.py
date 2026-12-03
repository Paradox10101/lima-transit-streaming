import json
import sys


def parametros_kafka(cadena_conexion):
    partes = {}
    for segmento in cadena_conexion.strip().split(";"):
        if "=" in segmento:
            clave, valor = segmento.split("=", 1)
            partes[clave.strip()] = valor.strip()
    if "Endpoint" not in partes:
        raise ValueError("La cadena de conexión de Event Hubs no tiene Endpoint")
    host = partes["Endpoint"].split("//", 1)[-1].strip("/")
    return {
        "bootstrap.servers": f"{host}:9093",
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "$ConnectionString",
        "sasl.password": cadena_conexion.strip(),
        "client.id": "lima-transit-simulador",
    }, partes.get("EntityPath")


class EmisorConsola:
    def __init__(self, flujo=None):
        self.flujo = flujo or sys.stdout

    def enviar(self, clave, evento):
        self.flujo.write(json.dumps(evento, ensure_ascii=False) + "\n")

    def cerrar(self):
        self.flujo.flush()


class EmisorArchivo(EmisorConsola):
    def __init__(self, ruta):
        super().__init__(open(ruta, "w", encoding="utf-8"))

    def cerrar(self):
        self.flujo.close()


class EmisorKafka:
    def __init__(self, cadena_conexion, topico=None):
        import certifi
        from confluent_kafka import Producer

        configuracion, entidad = parametros_kafka(cadena_conexion)
        configuracion["ssl.ca.location"] = certifi.where()
        self.topico = topico or entidad
        if not self.topico:
            raise ValueError("Falta el nombre del event hub (EVENTHUB_TOPICO o EntityPath)")
        self.productor = Producer(configuracion)
        self.fallidos = 0

    def _resultado(self, error, mensaje):
        if error is not None:
            self.fallidos += 1

    def enviar(self, clave, evento):
        valor = json.dumps(evento, ensure_ascii=False).encode("utf-8")
        while True:
            try:
                self.productor.produce(self.topico, key=clave.encode("utf-8"), value=valor, callback=self._resultado)
                break
            except BufferError:
                self.productor.poll(1)
        self.productor.poll(0)

    def cerrar(self):
        pendientes = self.productor.flush(60)
        if pendientes or self.fallidos:
            raise RuntimeError(f"Mensajes sin confirmar: {pendientes}; fallidos: {self.fallidos}")
