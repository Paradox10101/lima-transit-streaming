import argparse
import json
import math
import time
import urllib.parse
import urllib.request
from pathlib import Path

SERVIDORES = (
    "https://overpass-api.de/api/interpreter",
    "https://maps.mail.ru/osm/tools/overpass/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
)
CONSULTA = """
[out:json][timeout:120][bbox:-12.30,-77.20,-11.85,-76.80];
(
  way["highway"]["name"~"^Avenida Javier Prado"];
  way["highway"]["name"~"Panamericana Sur"];
  way["highway"]["name"="Vía Expresa Luis Fernán Bedoya Reyes"];
);
out tags geom;
"""
CORREDORES = {
    "javier_prado": {
        "nombre": "Av. Javier Prado",
        "vias": {"Avenida Javier Prado Este", "Avenida Javier Prado Oeste"},
        "tipos": {"primary", "motorway", "secondary"},
    },
    "via_expresa": {
        "nombre": "Vía Expresa Luis Fernán Bedoya Reyes",
        "vias": {"Vía Expresa Luis Fernán Bedoya Reyes"},
        "tipos": {"motorway"},
    },
    "panamericana_sur": {
        "nombre": "Panamericana Sur",
        "vias": {"Carretera Panamericana Sur", "Avenida Panamericana Sur"},
        "tipos": {"motorway", "primary"},
    },
}
SEPARACION_MINIMA_M = 40.0
TOLERANCIA_UNION_M = 25.0
GIRO_MAXIMO = 45.0


def descargar():
    datos = urllib.parse.urlencode({"data": CONSULTA}).encode()
    for servidor in SERVIDORES:
        try:
            pedido = urllib.request.Request(servidor, data=datos, headers={"User-Agent": "lima-transit-streaming"})
            return json.load(urllib.request.urlopen(pedido, timeout=200))
        except OSError as error:
            print(f"Sin respuesta de {servidor}: {error}")
            time.sleep(10)
    raise SystemExit("Ningún servidor Overpass respondió")


def distancia_m(a, b):
    lat1, lon1, lat2, lon2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371000.0 * math.asin(math.sqrt(h))


def longitud(puntos):
    return sum(distancia_m(a, b) for a, b in zip(puntos, puntos[1:]))


def rumbo(a, b):
    lat1, lat2 = math.radians(a[0]), math.radians(b[0])
    dlon = math.radians(b[1] - a[1])
    x = math.sin(dlon) * math.cos(lat2)
    y = math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(dlon)
    return math.degrees(math.atan2(x, y)) % 360


def giro(r1, r2):
    d = abs(r1 - r2) % 360
    return min(d, 360 - d)


def cadena_mas_larga(vias):
    mejor = []
    for inicio in vias:
        actual = list(inicio)
        usadas = {id(inicio)}
        while True:
            direccion = rumbo(actual[-2], actual[-1]) if len(actual) > 1 else None

            def sigue_el_sentido(via):
                return len(via) < 2 or direccion is None or giro(direccion, rumbo(via[0], via[1])) <= GIRO_MAXIMO

            libres = [v for v in vias if id(v) not in usadas and sigue_el_sentido(v)]
            exactas = [v for v in libres if v[0] == actual[-1]]
            cercanas = [v for v in libres if distancia_m(actual[-1], v[0]) <= TOLERANCIA_UNION_M]
            siguientes = exactas or cercanas
            if not siguientes:
                break
            elegida = max(siguientes, key=longitud)
            usadas.add(id(elegida))
            actual.extend(elegida[1:] if elegida[0] == actual[-1] else elegida)
        if longitud(actual) > longitud(mejor):
            mejor = actual
    return mejor


def armar(crudo):
    salida = {
        "type": "FeatureCollection",
        "fuente": "OpenStreetMap",
        "licencia": "ODbL 1.0",
        "fecha_osm": crudo.get("osm3s", {}).get("timestamp_osm_base"),
        "features": [],
    }
    for codigo, corredor in CORREDORES.items():
        vias = [
            [(round(p["lat"], 7), round(p["lon"], 7)) for p in e["geometry"]]
            for e in crudo["elements"]
            if e.get("tags", {}).get("name") in corredor["vias"]
            and e["tags"].get("highway") in corredor["tipos"]
            and e["tags"].get("oneway") == "yes"
        ]
        cadena = cadena_mas_larga(vias)
        puntos = [cadena[0]]
        for p in cadena[1:]:
            if distancia_m(puntos[-1], p) >= SEPARACION_MINIMA_M:
                puntos.append(p)
        if puntos[-1] != cadena[-1]:
            puntos.append(cadena[-1])
        km = longitud(puntos) / 1000
        print(f"{codigo}: {len(vias)} tramos, {km:.1f} km, {len(puntos)} puntos")
        salida["features"].append({
            "type": "Feature",
            "properties": {"codigo": codigo, "nombre": corredor["nombre"], "longitud_km": round(km, 2)},
            "geometry": {"type": "LineString", "coordinates": [[lon, lat] for lat, lon in puntos]},
        })
    return salida


def main():
    parser = argparse.ArgumentParser(description="Arma los corredores del simulador desde OpenStreetMap")
    parser.add_argument("--salida", default=str(Path(__file__).resolve().parent.parent / "datos" / "rutas_lima.geojson"))
    parser.add_argument("--crudo", help="Respuesta de Overpass guardada antes, en vez de descargarla")
    args = parser.parse_args()
    crudo = json.loads(Path(args.crudo).read_text(encoding="utf-8")) if args.crudo else descargar()
    Path(args.salida).write_text(json.dumps(armar(crudo), ensure_ascii=False), encoding="utf-8")


if __name__ == "__main__":
    main()
