import json
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
CONSULTAS = RAIZ / "databricks" / "consultas"
ESTADOS_FINALES = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
METRICAS_EVENT_HUBS = ("IncomingMessages", "OutgoingMessages", "IncomingBytes")
HORAS_METRICAS = 12
FORMATO_UTC = "%Y-%m-%dT%H:%M:%SZ"


def correr(comando):
    resultado = subprocess.run(comando, capture_output=True, text=True)
    if resultado.returncode != 0:
        raise RuntimeError(resultado.stderr.strip() or resultado.stdout.strip())
    return resultado.stdout


def correr_json(comando):
    return json.loads(correr(comando) or "null")


def tabla_markdown(columnas, filas):
    if not filas:
        return "_Sin filas._\n"
    lineas = ["| " + " | ".join(columnas) + " |", "|" + "---|" * len(columnas)]
    for fila in filas:
        lineas.append("| " + " | ".join("" if v is None else str(v) for v in fila) + " |")
    return "\n".join(lineas) + "\n"


def id_warehouse():
    for warehouse in correr_json(["databricks", "warehouses", "list", "--output", "json"]) or []:
        if warehouse.get("name") == "lima-transit-wh":
            return warehouse["id"]
    raise RuntimeError("No existe el warehouse lima-transit-wh; falta desplegar el bundle")


def ejecutar_sql(warehouse, sentencia):
    pedido = Path("/tmp/lima_transit_sentencia.json")
    pedido.write_text(json.dumps({
        "warehouse_id": warehouse,
        "statement": sentencia,
        "wait_timeout": "30s",
        "on_wait_timeout": "CONTINUE",
        "format": "JSON_ARRAY",
        "disposition": "INLINE",
    }), encoding="utf-8")
    respuesta = correr_json(["databricks", "api", "post", "/api/2.0/sql/statements", "--json", f"@{pedido}"])
    while respuesta["status"]["state"] not in ESTADOS_FINALES:
        time.sleep(3)
        respuesta = correr_json(["databricks", "api", "get", f"/api/2.0/sql/statements/{respuesta['statement_id']}"])
    if respuesta["status"]["state"] != "SUCCEEDED":
        raise RuntimeError(respuesta["status"].get("error", {}).get("message", respuesta["status"]["state"]))
    columnas = [c["name"] for c in respuesta["manifest"]["schema"]["columns"]]
    return columnas, respuesta.get("result", {}).get("data_array", [])


def seccion_consultas(salida):
    warehouse = id_warehouse()
    for archivo in sorted(CONSULTAS.glob("*.sql")):
        titulo = archivo.stem.split("_", 1)[1].replace("_", " ").capitalize()
        salida.append(f"## {titulo}\n\nConsulta: `databricks/consultas/{archivo.name}`\n")
        try:
            columnas, filas = ejecutar_sql(warehouse, archivo.read_text(encoding="utf-8"))
            salida.append(tabla_markdown(columnas, filas))
        except RuntimeError as error:
            salida.append(f"_No se pudo ejecutar: {error}_\n")


def totales_por_hora(datos):
    por_hora = {}
    for metrica in (datos or {}).get("value", []):
        nombre = metrica["name"]["value"]
        for serie in metrica.get("timeseries", []):
            for punto in serie.get("data", []):
                if punto.get("total"):
                    hora = por_hora.setdefault(punto["timeStamp"][:16].replace("T", " "), {})
                    hora[nombre] = hora.get(nombre, 0) + punto["total"]
    return por_hora


def seccion_event_hubs(salida, grupo, namespace):
    salida.append(f"## Event Hubs: mensajes por hora, últimas {HORAS_METRICAS} horas\n")
    try:
        recurso = correr(["az", "eventhubs", "namespace", "show", "--resource-group", grupo, "--name", namespace,
                          "--query", "id", "--output", "tsv"]).strip()
        fin = datetime.now(timezone.utc)
        inicio = fin - timedelta(hours=HORAS_METRICAS)
        datos = correr_json(["az", "monitor", "metrics", "list", "--resource", recurso,
                             "--metrics", *METRICAS_EVENT_HUBS, "--interval", "PT1H", "--aggregation", "Total",
                             "--start-time", inicio.strftime(FORMATO_UTC), "--end-time", fin.strftime(FORMATO_UTC),
                             "--output", "json"])
        por_hora = totales_por_hora(datos)
        if not por_hora:
            salida.append("_Sin mensajes en la ventana consultada._\n")
            return
        filas = [[hora] + [int(valores.get(m, 0)) for m in METRICAS_EVENT_HUBS] for hora, valores in sorted(por_hora.items())]
        filas.append(["total"] + [int(sum(v.get(m, 0) for v in por_hora.values())) for m in METRICAS_EVENT_HUBS])
        salida.append(tabla_markdown(["hora (UTC)", *METRICAS_EVENT_HUBS], filas))
    except (RuntimeError, KeyError) as error:
        salida.append(f"_No se pudieron leer las métricas: {error}_\n")


def seccion_simulador(salida, grupo, job):
    salida.append("## Ejecuciones del simulador en Container Apps\n")
    if not job:
        salida.append("_No se desplegó el job del simulador._\n")
        return
    try:
        ejecuciones = correr_json(["az", "containerapp", "job", "execution", "list", "--resource-group", grupo,
                                   "--name", job, "--output", "json"]) or []
        filas = [[e.get("name"), e.get("properties", {}).get("status"), e.get("properties", {}).get("startTime"),
                  e.get("properties", {}).get("endTime")] for e in ejecuciones]
        salida.append(tabla_markdown(["ejecución", "estado", "inicio", "fin"], filas))
    except RuntimeError as error:
        salida.append(f"_No se pudieron listar: {error}_\n")


def seccion_pipeline(salida):
    salida.append("## Actualizaciones del pipeline\n")
    try:
        resumen = correr_json(["databricks", "bundle", "summary", "-t", "dev", "--output", "json"])
        pipeline = resumen["resources"]["pipelines"]["lima_streaming"]["id"]
        actualizaciones = correr_json(["databricks", "pipelines", "list-updates", pipeline, "--output", "json"])
        lista = actualizaciones.get("updates", []) if isinstance(actualizaciones, dict) else actualizaciones or []
        filas = [[u.get("update_id"), u.get("state"), u.get("cause"),
                  datetime.fromtimestamp(u["creation_time"] / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                  if u.get("creation_time") else ""] for u in lista]
        salida.append(tabla_markdown(["actualización", "estado", "causa", "creada (UTC)"], filas))
        salida.append("## Corridas del job de la ventana de demostración\n")
        job = resumen["resources"]["jobs"]["lima_ventana"]["id"]
        corridas = correr_json(["databricks", "jobs", "list-runs", "--job-id", str(job), "--output", "json"]) or []
        corridas = corridas.get("runs", []) if isinstance(corridas, dict) else corridas
        filas = [[c.get("run_id"), (c.get("state") or {}).get("result_state") or (c.get("status") or {}).get("state"),
                  datetime.fromtimestamp(c["start_time"] / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if c.get("start_time") else "",
                  round((c.get("run_duration") or 0) / 60000, 1)] for c in corridas]
        salida.append(tabla_markdown(["corrida", "resultado", "inicio (UTC)", "minutos"], filas))
    except (RuntimeError, KeyError) as error:
        salida.append(f"_No se pudieron listar: {error}_\n")


def main():
    grupo, namespace, job, destino = sys.argv[1:5]
    ahora = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    salida = [f"# Evidencia de ejecución, {ahora}\n"]
    seccion_consultas(salida)
    seccion_event_hubs(salida, grupo, namespace)
    seccion_simulador(salida, grupo, job)
    seccion_pipeline(salida)
    Path(destino).write_text("\n".join(salida), encoding="utf-8")
    print("\n".join(salida))
    print(f"\nGuardado en {destino}")


if __name__ == "__main__":
    main()
