import bisect
import json
import math
from dataclasses import dataclass
from pathlib import Path

RUTA_POR_DEFECTO = Path(__file__).resolve().parent.parent / "datos" / "rutas_lima.geojson"
RADIO_TIERRA_M = 6371000.0


def distancia_m(a, b):
    lat1, lon1 = math.radians(a[0]), math.radians(a[1])
    lat2, lon2 = math.radians(b[0]), math.radians(b[1])
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * RADIO_TIERRA_M * math.asin(math.sqrt(h))


@dataclass(frozen=True)
class Corredor:
    codigo: str
    nombre: str
    puntos: tuple
    acumulado_m: tuple

    @property
    def longitud_m(self):
        return self.acumulado_m[-1]

    def posicion(self, recorrido_m):
        s = min(max(recorrido_m, 0.0), self.longitud_m)
        i = min(bisect.bisect_right(self.acumulado_m, s) - 1, len(self.puntos) - 2)
        largo = self.acumulado_m[i + 1] - self.acumulado_m[i]
        f = 0.0 if largo == 0 else (s - self.acumulado_m[i]) / largo
        (lat0, lon0), (lat1, lon1) = self.puntos[i], self.puntos[i + 1]
        return lat0 + f * (lat1 - lat0), lon0 + f * (lon1 - lon0)


def cargar_corredores(ruta=RUTA_POR_DEFECTO):
    datos = json.loads(Path(ruta).read_text(encoding="utf-8"))
    corredores = {}
    for feature in datos["features"]:
        puntos = tuple((lat, lon) for lon, lat in feature["geometry"]["coordinates"])
        acumulado = [0.0]
        for a, b in zip(puntos, puntos[1:]):
            acumulado.append(acumulado[-1] + distancia_m(a, b))
        propiedades = feature["properties"]
        corredores[propiedades["codigo"]] = Corredor(
            codigo=propiedades["codigo"],
            nombre=propiedades["nombre"],
            puntos=puntos,
            acumulado_m=tuple(acumulado),
        )
    return corredores
