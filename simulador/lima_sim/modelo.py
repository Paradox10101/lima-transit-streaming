import random
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

VELOCIDADES_KMH = {
    "javier_prado": (15.0, 32.0),
    "via_expresa": (25.0, 55.0),
    "panamericana_sur": (40.0, 80.0),
}
VELOCIDAD_POR_DEFECTO_KMH = (20.0, 40.0)
VELOCIDAD_CONGESTION_KMH = (1.5, 4.5)
CAPACIDAD = 90
VERSION_ESQUEMA = 1


@dataclass
class Configuracion:
    buses_por_corredor: int = 7
    intervalo_s: float = 5.0
    prob_duplicado: float = 0.02
    prob_atrasado: float = 0.01
    atraso_s: tuple = (120, 900)
    prob_gps_invalido: float = 0.005
    prob_campo_nulo: float = 0.005
    prob_inicio_congestion: float = 0.003
    duracion_congestion_s: tuple = (1200, 1800)
    largo_congestion_m: tuple = (1000, 2500)


@dataclass
class Bus:
    bus_id: str
    corredor: str
    recorrido_m: float
    sentido: int
    pasajeros: int
    velocidad_kmh: float


@dataclass
class Congestion:
    corredor: str
    desde_m: float
    hasta_m: float
    termina: datetime


def formatear_ts(momento):
    return momento.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Simulador:
    def __init__(self, corredores, config=None, semilla=None, inicio=None):
        self.rng = random.Random(semilla)
        self.corredores = corredores
        self.config = config or Configuracion()
        self.reloj = inicio or datetime.now(timezone.utc)
        self.congestiones = []
        self.atrasados = []
        self.estadisticas = Counter()
        self.buses = self._crear_buses()

    def _crear_buses(self):
        buses = []
        for codigo, corredor in self.corredores.items():
            prefijo = "".join(parte[0] for parte in codigo.split("_")).upper()
            minimo, maximo = VELOCIDADES_KMH.get(codigo, VELOCIDAD_POR_DEFECTO_KMH)
            for numero in range(1, self.config.buses_por_corredor + 1):
                buses.append(
                    Bus(
                        bus_id=f"{prefijo}-{numero:02d}",
                        corredor=codigo,
                        recorrido_m=self.rng.uniform(0, corredor.longitud_m),
                        sentido=self.rng.choice((1, -1)),
                        pasajeros=self.rng.randint(0, CAPACIDAD),
                        velocidad_kmh=self.rng.uniform(minimo, maximo),
                    )
                )
        return buses

    def _nuevo_id(self):
        return str(uuid.UUID(int=self.rng.getrandbits(128), version=4))

    def _actualizar_congestiones(self):
        self.congestiones = [c for c in self.congestiones if c.termina > self.reloj]
        for codigo, corredor in self.corredores.items():
            activa = any(c.corredor == codigo for c in self.congestiones)
            if not activa and self.rng.random() < self.config.prob_inicio_congestion:
                largo = self.rng.uniform(*self.config.largo_congestion_m)
                desde = self.rng.uniform(0, max(corredor.longitud_m - largo, 0))
                duracion = self.rng.uniform(*self.config.duracion_congestion_s)
                self.congestiones.append(
                    Congestion(codigo, desde, desde + largo, self.reloj + timedelta(seconds=duracion))
                )
                self.estadisticas["congestiones_iniciadas"] += 1

    def _en_congestion(self, bus):
        return any(
            c.corredor == bus.corredor and c.desde_m <= bus.recorrido_m <= c.hasta_m for c in self.congestiones
        )

    def _mover(self, bus):
        corredor = self.corredores[bus.corredor]
        if self._en_congestion(bus):
            bus.velocidad_kmh = self.rng.uniform(*VELOCIDAD_CONGESTION_KMH)
        else:
            objetivo = self.rng.uniform(*VELOCIDADES_KMH.get(bus.corredor, VELOCIDAD_POR_DEFECTO_KMH))
            bus.velocidad_kmh = 0.7 * bus.velocidad_kmh + 0.3 * objetivo
        bus.recorrido_m += bus.sentido * bus.velocidad_kmh / 3.6 * self.config.intervalo_s
        if bus.recorrido_m >= corredor.longitud_m:
            bus.recorrido_m = 2 * corredor.longitud_m - bus.recorrido_m
            bus.sentido = -1
        elif bus.recorrido_m <= 0:
            bus.recorrido_m = -bus.recorrido_m
            bus.sentido = 1
        bus.pasajeros = min(max(bus.pasajeros + self.rng.randint(-4, 4), 0), CAPACIDAD)

    def _evento(self, bus):
        lat, lon = self.corredores[bus.corredor].posicion(bus.recorrido_m)
        return {
            "evento_id": self._nuevo_id(),
            "bus_id": bus.bus_id,
            "corredor": bus.corredor,
            "sentido": "ida" if bus.sentido == 1 else "vuelta",
            "ts_evento": formatear_ts(self.reloj),
            "lat": round(lat, 6),
            "lon": round(lon, 6),
            "km_ruta": round(bus.recorrido_m / 1000, 3),
            "velocidad_kmh": round(bus.velocidad_kmh, 1),
            "pasajeros": bus.pasajeros,
            "capacidad": CAPACIDAD,
            "version_esquema": VERSION_ESQUEMA,
        }

    def _alterar(self, evento):
        if self.rng.random() < self.config.prob_gps_invalido:
            evento["lat"], evento["lon"] = 0.0, 0.0
            self.estadisticas["gps_invalidos"] += 1
        if self.rng.random() < self.config.prob_campo_nulo:
            evento[self.rng.choice(("velocidad_kmh", "pasajeros"))] = None
            self.estadisticas["campos_nulos"] += 1
        return evento

    def paso(self):
        self.reloj += timedelta(seconds=self.config.intervalo_s)
        self._actualizar_congestiones()
        salida = []
        for bus in self.buses:
            self._mover(bus)
            evento = self._alterar(self._evento(bus))
            self.estadisticas["eventos_generados"] += 1
            if self.rng.random() < self.config.prob_atrasado:
                envio = self.reloj + timedelta(seconds=self.rng.uniform(*self.config.atraso_s))
                self.atrasados.append((envio, bus.bus_id, evento))
                self.estadisticas["atrasados"] += 1
                continue
            salida.append((bus.bus_id, evento))
            if self.rng.random() < self.config.prob_duplicado:
                salida.append((bus.bus_id, dict(evento)))
                self.estadisticas["duplicados"] += 1
        vencidos = [a for a in self.atrasados if a[0] <= self.reloj]
        self.atrasados = [a for a in self.atrasados if a[0] > self.reloj]
        salida.extend((bus_id, evento) for _, bus_id, evento in vencidos)
        self.estadisticas["eventos_emitidos"] += len(salida)
        return salida

    def vaciar_atrasados(self):
        salida = [(bus_id, evento) for _, bus_id, evento in self.atrasados]
        self.atrasados = []
        self.estadisticas["eventos_emitidos"] += len(salida)
        return salida
