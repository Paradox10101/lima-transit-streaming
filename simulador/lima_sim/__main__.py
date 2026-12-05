import argparse
import json
import os
import sys
import time
from datetime import timedelta

from lima_sim.emisores import EmisorArchivo, EmisorConsola, EmisorKafka
from lima_sim.modelo import Configuracion, Simulador
from lima_sim.rutas import cargar_corredores


def argumentos(entrada=None):
    parser = argparse.ArgumentParser(prog="lima_sim", description="Simulador de buses en corredores reales de Lima")
    parser.add_argument("--destino", choices=("consola", "archivo", "kafka"), default=os.getenv("DESTINO", "consola"))
    parser.add_argument("--archivo", default=os.getenv("ARCHIVO", "eventos.jsonl"))
    parser.add_argument("--duracion-min", type=float, default=float(os.getenv("DURACION_MIN", "30")))
    parser.add_argument("--buses-por-corredor", type=int, default=int(os.getenv("BUSES_POR_CORREDOR", "7")))
    parser.add_argument("--intervalo-s", type=float, default=float(os.getenv("INTERVALO_S", "5")))
    parser.add_argument("--semilla", type=int, default=int(os.environ["SEMILLA"]) if os.getenv("SEMILLA") else None)
    parser.add_argument("--sin-espera", action="store_true", help="Genera todo de inmediato, sin esperar el intervalo real")
    return parser.parse_args(entrada)


def crear_emisor(args):
    if args.destino == "kafka":
        cadena = os.getenv("EVENTHUB_CONNECTION_STRING")
        if not cadena:
            raise SystemExit("Falta la variable EVENTHUB_CONNECTION_STRING")
        return EmisorKafka(cadena, os.getenv("EVENTHUB_TOPICO"))
    if args.destino == "archivo":
        return EmisorArchivo(args.archivo)
    return EmisorConsola()


def main(entrada=None):
    args = argumentos(entrada)
    if args.duracion_min <= 0 or args.intervalo_s <= 0 or args.buses_por_corredor <= 0:
        raise SystemExit("La duración, el intervalo y los buses tienen que ser mayores que cero")
    config = Configuracion(buses_por_corredor=args.buses_por_corredor, intervalo_s=args.intervalo_s)
    simulador = Simulador(cargar_corredores(), config, semilla=args.semilla)
    emisor = crear_emisor(args)
    fin = simulador.reloj + timedelta(minutes=args.duracion_min)
    siguiente = time.monotonic()
    try:
        while simulador.reloj < fin:
            if not args.sin_espera:
                siguiente += args.intervalo_s
                time.sleep(max(0.0, siguiente - time.monotonic()))
            for clave, evento in simulador.paso():
                emisor.enviar(clave, evento)
        for clave, evento in simulador.vaciar_atrasados():
            emisor.enviar(clave, evento)
    finally:
        emisor.cerrar()
    sys.stderr.write(json.dumps({"resumen": dict(simulador.estadisticas)}, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
