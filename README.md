# Lima Transit Streaming

![Azure Event Hubs](https://img.shields.io/badge/Azure_Event_Hubs-Kafka-0078D4)
![Azure Databricks](https://img.shields.io/badge/Azure_Databricks-serverless-FF3621?logo=databricks&logoColor=white)
![Lakeflow](https://img.shields.io/badge/Lakeflow-Structured_Streaming-1B3139)
![Container Apps](https://img.shields.io/badge/Azure_Container_Apps-jobs-0078D4)
![Bicep](https://img.shields.io/badge/IaC-Bicep-2E7D32)
![GitHub Actions](https://img.shields.io/badge/CI-GitHub_Actions-2088FF?logo=githubactions&logoColor=white)
[![Simulador](https://github.com/Paradox10101/lima-transit-streaming/actions/workflows/simulador.yml/badge.svg)](https://github.com/Paradox10101/lima-transit-streaming/actions/workflows/simulador.yml)
[![Calidad](https://github.com/Paradox10101/lima-transit-streaming/actions/workflows/calidad.yml/badge.svg)](https://github.com/Paradox10101/lima-transit-streaming/actions/workflows/calidad.yml)
![Licencia MIT](https://img.shields.io/badge/licencia-MIT-lightgrey)

Monitor en tiempo real de buses en tres corredores reales de Lima:
- **Fuente:** un simulador genera la posición GPS, la velocidad y los pasajeros de cada bus cada 5 segundos.
- **Ingesta:** Azure Event Hubs recibe los eventos por su protocolo Kafka.
- **Procesamiento:** un pipeline de streaming de Lakeflow en Databricks los limpia, descarta duplicados y eventos atrasados, y calcula la velocidad por tramo.
- **Salida:** detecta congestiones y avisa por correo.

<table>
<tr>
<td width="50%"><a href="docs/img/06_mapa.png"><img src="docs/img/06_mapa.png" alt="Mapa con la última posición de cada bus"></a></td>
<td width="50%"><a href="docs/img/04_pipeline.png"><img src="docs/img/04_pipeline.png" alt="Grafo del pipeline de Bronze a Gold"></a></td>
</tr>
<tr>
<td>La última posición de cada bus, en un dashboard de Databricks</td>
<td>El pipeline de streaming, de Bronze a Gold, con su cuarentena</td>
</tr>
</table>

**Resultados en Azure** (desplegado y probado el 4 y 5 de diciembre de 2026, en dos corridas; detalle en la [sección 10](#10-evidencia-de-ejecución)):

| Indicador | Resultado |
|---|---|
| Volumen | Unos 15.000 eventos por hora, de 21 buses en 3 corredores |
| Calidad de datos | El 100% de las fallas inyectadas se detectó: 325 duplicados, 70 GPS inválidos y 68 campos vacíos, sin perder ningún mensaje (15.445 de 15.445) |
| Latencia | 0,11 s en la mediana y 0,12 s en el percentil 95, después de corregir un error del reloj del simulador que la propia evidencia destapó |
| Congestiones | 5 episodios detectados en las dos corridas y avisados por correo con una alerta SQL |
| Costo de Databricks | Unos USD 12 a precio de lista para todo el proyecto, medidos con las tablas `system.billing` (sección 12) |
| Operación | Toda la infraestructura se levanta y se borra con comandos: Bicep, bundles de Databricks y GitHub Actions |
| Calidad del código | CI con Ruff, compilación de Bicep y 29 pruebas: el simulador, el contrato de datos y la lógica de Silver y Gold con Spark |

Es un proyecto propio, hecho por iniciativa personal para practicar streaming de punta a punta en Azure. Las rutas salen de OpenStreetMap; los buses y sus eventos son simulados.

> **English summary.**
> - **What:** a real-time transit monitor for three real corridors in Lima, Peru.
> - **Source:** a Python simulator, running as an Azure Container Apps job, streams bus GPS events into Azure Event Hubs through its Kafka endpoint.
> - **Pipeline:** a Lakeflow Spark Declarative Pipeline on serverless Azure Databricks lands raw events in Bronze. Silver handles data quality, quarantine and watermark-based deduplication of late and duplicate events. Gold computes 5-minute windowed speed per road segment and detects congestion episodes.
> - **Serving:** a SQL alert notifies congestion by email.
> - **Infrastructure:** Bicep for the Azure resources, a Declarative Automation Bundle for the Databricks resources, and GitHub Actions for tests and the container image.
> - **Quality:** a JSON Schema data contract for the event, and a CI that runs Ruff, compiles the Bicep template and executes 29 tests, including Spark tests of the actual Silver and Gold code (Silver as a real streaming query).
> - **Status:** deployed and tested on Azure on December 4 and 5, 2026, in two runs.
> - **Results:**
>   - exact reconciliation between injected and detected anomalies (15,445 messages, 325 duplicates, 70 invalid GPS readings, 68 null fields);
>   - 0.11 s median latency after fixing a simulator clock bug that the evidence itself revealed;
>   - five congestion episodes detected across both runs and notified by email (section 10).

## Contenido

1. [Qué resuelve](#1-qué-resuelve)
2. [Arquitectura](#2-arquitectura)
3. [Estructura del repositorio](#3-estructura-del-repositorio)
4. [Simulador](#4-simulador)
5. [Ingesta con Event Hubs](#5-ingesta-con-event-hubs)
6. [Pipeline de streaming](#6-pipeline-de-streaming)
7. [Alerta de congestión](#7-alerta-de-congestión)
8. [Infraestructura como código y CI](#8-infraestructura-como-código-y-ci)
9. [Despliegue paso a paso](#9-despliegue-paso-a-paso)
10. [Evidencia de ejecución](#10-evidencia-de-ejecución)
11. [Problemas encontrados en la ejecución y cómo se resolvieron](#11-problemas-encontrados-en-la-ejecución-y-cómo-se-resolvieron)
12. [Costos y cómo se controlan](#12-costos-y-cómo-se-controlan)
13. [Decisiones de diseño](#13-decisiones-de-diseño)
14. [Pruebas](#14-pruebas)
15. [Límites conocidos](#15-límites-conocidos)
16. [Licencias](#16-licencias)

## 1. Qué resuelve

Un operador de transporte necesita saber, minuto a minuto:
- dónde está cada bus;
- a qué velocidad avanza cada tramo de su corredor;
- cuándo un tramo lleva demasiado tiempo detenido.

Los datos de GPS llegan como un flujo continuo y vienen con los problemas típicos de los dispositivos en campo:
- mensajes repetidos;
- mensajes que llegan con minutos de atraso;
- coordenadas en (0, 0);
- campos vacíos.

El proyecto responde tres preguntas:

| Pregunta | Tabla |
|---|---|
| ¿Dónde está cada bus ahora? | `gold.estado_actual_buses` |
| ¿A qué velocidad avanza cada kilómetro de cada corredor? | `gold.velocidad_tramo_5min` |
| ¿Qué tramos estuvieron congestionados (menos de 5 km/h por 15 minutos o más)? | `gold.episodios_congestion` |

## 2. Arquitectura

```mermaid
%%{init: {'flowchart': {'curve': 'basis'}}}%%
flowchart LR
    A("Simulador Python<br/>21 buses, cada 5 s<br/>Container Apps job") -->|Kafka, SASL_SSL| B("Azure Event Hubs<br/>posiciones-buses<br/>2 particiones")
    B -->|grupo databricks| C("Bronze<br/>eventos_crudos")
    C --> D("Silver<br/>posiciones<br/>reglas, watermark 10 min,<br/>sin duplicados")
    C --> E("Silver<br/>eventos_rechazados")
    D --> F("Gold<br/>velocidad_tramo_5min<br/>watermark 3 min")
    D --> G("Gold<br/>estado_actual_buses")
    F --> H("Gold<br/>episodios_congestion")
    H --> I("Alerta SQL<br/>correo")
    classDef origen fill:#e3f4e8,stroke:#1f8a4c,color:#000
    classDef capa fill:#dbe9f6,stroke:#1b5e9b,color:#000
    classDef rechazo fill:#fbe0dc,stroke:#c0392b,color:#000
    class A,B origen
    class C,D,F,G,H,I capa
    class E rechazo
```

| Componente | Servicio | Cómo se despliega |
|---|---|---|
| Simulador | Azure Container Apps (job manual, plan de consumo) | Bicep; imagen construida por GitHub Actions en GitHub Container Registry |
| Cola de eventos | Azure Event Hubs Standard, endpoint Kafka | Bicep |
| Procesamiento | Lakeflow Spark Declarative Pipelines, serverless | Declarative Automation Bundle |
| Gobierno | Unity Catalog: catálogo `lima_transit` con schemas `bronze`, `silver` y `gold` | SQL en un job serverless de arranque |
| Secretos | Secret scope de Databricks, con la cadena de conexión de solo escucha | Bundle (scope) y CLI (valor) |
| Alerta | Alerta SQL sobre un SQL warehouse serverless 2X-Small | Bundle |
| Registros del simulador | Log Analytics | Bicep |

## 3. Estructura del repositorio

```
lima-transit-streaming/
├── simulador/
│   ├── lima_sim/                 modelo de buses, rutas y emisores (consola, archivo, Kafka)
│   ├── datos/rutas_lima.geojson  geometría de los corredores, de OpenStreetMap
│   ├── herramientas/rutas_osm.py  descarga de OpenStreetMap y armado de los corredores
│   ├── Dockerfile
│   └── requirements.txt
├── contratos/
│   └── evento_posicion.schema.json  contrato de datos del evento (JSON Schema 2020-12)
├── tests/
│   ├── test_simulador.py         el simulador
│   ├── test_contrato.py          el contrato contra los eventos del simulador y el esquema de Silver
│   ├── test_pipeline_silver.py   reglas, cuarentena y deduplicación de Silver, en streaming
│   ├── test_pipeline_gold.py     ventanas, estado actual y episodios de Gold
│   └── pipeline_local.py         carga silver.py y gold.py fuera de Databricks
├── infra/main.bicep              Event Hubs, workspace serverless, Container Apps y Log Analytics
├── databricks/
│   ├── databricks.yml            bundle principal con el target dev
│   ├── resources/                pipeline, job de la ventana, secret scope y SQL warehouse
│   ├── alerta/databricks.yml     bundle aparte con la alerta de congestión
│   ├── src/transformations/      bronze.py, silver.py y gold.py
│   ├── src/ventana/ventana.ipynb job que corre el pipeline durante la ventana de demostración
│   ├── bootstrap/                SQL para crear y borrar el catálogo
│   └── consultas/                9 consultas de conciliación y calidad, una por archivo
├── scripts/                      desplegar, simular, ventana de demostración, evidencia y borrar
├── docs/
│   ├── img/                      capturas de la ejecución en Azure
│   └── evidencia/                salida de evidencia.sh de cada corrida
└── .github/workflows/            simulador (pruebas e imagen) y calidad (Ruff, Bicep y pruebas con Spark)
```

## 4. Simulador

**Rutas reales:** la geometría sale de OpenStreetMap, consultada con la API Overpass sobre los datos del 3 de diciembre de 2026 (hora UTC). Para cada corredor se unieron los tramos de un mismo sentido de la vía en un recorrido continuo, y se dejó un punto cada 40 m como mínimo. `simulador/herramientas/rutas_osm.py` repite la descarga y el armado.

| Corredor | Vía en OpenStreetMap | Longitud | Velocidad normal |
|---|---|---|---|
| `javier_prado` | Avenida Javier Prado Este y Oeste | 10,7 km | 15 a 32 km/h |
| `via_expresa` | Vía Expresa Luis Fernán Bedoya Reyes | 9,0 km | 25 a 55 km/h |
| `panamericana_sur` | Carretera Panamericana Sur | 32,1 km | 40 a 80 km/h |

**Modelo:**
- **Buses:** 7 por corredor, 21 en total. Cada uno recorre su corredor de ida y de vuelta.
- **Velocidad:** se suaviza entre un paso y el siguiente.
- **Pasajeros:** cambian poco a poco, entre 0 y la capacidad de 90.
- **Congestiones:** aparecen al azar en tramos de 1 a 2,5 km, duran de 20 a 30 minutos y bajan la velocidad a menos de 5 km/h.

**Fallas inyectadas a propósito,** para que el pipeline tenga algo real que resolver:

| Falla | Probabilidad por evento | Qué debe hacer el pipeline |
|---|---|---|
| Mensaje duplicado (mismo `evento_id`) | 2% | Dejar una sola copia |
| Mensaje atrasado (de 2 a 15 minutos, con su hora original) | 1% | Aceptarlo si llega dentro del watermark; si no, descartarlo |
| GPS en (0, 0) | 0,5% | Mandarlo a cuarentena |
| `velocidad_kmh` o `pasajeros` vacíos | 0,5% | Mandarlo a cuarentena |

**Volumen medido:** una hora simulada genera 15.120 eventos, emite 15.421 (por los duplicados) y pesa 4,6 MB en JSON. En esa corrida, con semilla 11, hubo:
- 301 duplicados;
- 143 atrasados;
- 87 GPS inválidos;
- 67 campos vacíos;
- 5 congestiones.

**Evento:**

```json
{"evento_id": "35f11af2-0506-44bf-a286-852cff769e37", "bus_id": "JP-01", "corredor": "javier_prado", "sentido": "vuelta",
 "ts_evento": "2026-12-03T04:38:38.977Z", "lat": -12.090986, "lon": -77.023817, "km_ruta": 4.812,
 "velocidad_kmh": 22.4, "pasajeros": 57, "capacidad": 90, "version_esquema": 1}
```

`km_ruta` representa la progresiva que reporta un equipo de a bordo que ya conoce su ruta.

**Destinos:**
- `consola` y `archivo`, para probar sin nube;
- `kafka`, hacia Event Hubs.

```bash
cd simulador
python -m lima_sim --destino archivo --archivo eventos.jsonl --duracion-min 60 --sin-espera --semilla 11
```

## 5. Ingesta con Event Hubs

- **Nivel Standard:** el endpoint Kafka solo existe desde ese nivel ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/event-hubs/azure-event-hubs-apache-kafka-overview): *"supported only in the standard, premium, and dedicated tiers"*).
- **Clave de partición:** es el `bus_id`, así los eventos de un mismo bus quedan en orden dentro de su partición.
- **Particiones y retención:** 2 particiones y 1 día de retención alcanzan para unos 4 eventos por segundo.
- **Dos reglas de acceso, con el mínimo privilegio:**
  - `simulador-envio`: solo puede enviar. Su cadena de conexión pasa del Bicep al secreto del job sin salir de Azure (`listKeys()`).
  - `databricks-escucha`: solo puede leer. El script la guarda en el secret scope `lima-transit` y el pipeline la lee con `dbutils.secrets.get`. Nunca aparece en el código ni en el repositorio.
- **Grupo de consumidores:** `databricks`, propio del pipeline.
- **Contrato de datos:** [`contratos/evento_posicion.schema.json`](contratos/evento_posicion.schema.json) define el evento válido: campos, tipos, rangos y valores permitidos. Las pruebas comprueban tres cosas:
  - que los eventos del simulador lo cumplen;
  - que las fallas inyectadas lo rompen;
  - que coincide, campo por campo, con el esquema con el que Silver lee el JSON.

## 6. Pipeline de streaming

Un solo pipeline serverless, `lima_transit_streaming`, con el catálogo `lima_transit`. Lee Event Hubs con el conector Kafka de Structured Streaming, que es la forma documentada para pipelines ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/ldp/event-hubs)).

| Capa | Tabla | Tipo | Qué hace |
|---|---|---|---|
| Bronze | `eventos_crudos` | Streaming table | Guarda el mensaje tal como llega, con partición, offset y hora de ingesta. `pipelines.reset.allowed = false`, para que un full refresh no borre lo que Event Hubs ya no retiene |
| Silver | `posiciones` | Streaming table | Interpreta el JSON con un schema explícito y aplica 8 reglas con `expect_all_or_drop`. Descarta duplicados con `dropDuplicatesWithinWatermark` sobre `evento_id`, con watermark de 10 minutos. Agrega `tramo_km`, `ocupacion` y `latencia_s` |
| Silver | `eventos_rechazados` | Streaming table | Cuarentena: cada evento que falla una regla, con la lista de reglas, el mensaje original y su offset |
| Gold | `velocidad_tramo_5min` | Streaming table | Ventanas de 5 minutos por corredor, sentido y kilómetro, con watermark de 3 minutos: velocidad, eventos, buses, ocupación y latencia |
| Gold | `estado_actual_buses` | Materialized view | Última posición de cada bus (`max_by`) |
| Gold | `episodios_congestion` | Materialized view | Ventanas seguidas con menos de 5 km/h que suman 15 minutos o más |

**Reglas de Silver:**

| Regla | Condición |
|---|---|
| `evento_id_presente` | `evento_id IS NOT NULL` |
| `bus_presente` | `bus_id IS NOT NULL` |
| `ts_evento_presente` | `ts_evento IS NOT NULL` |
| `corredor_conocido` | uno de los tres corredores |
| `sentido_conocido` | `ida` o `vuelta` |
| `gps_en_lima` | latitud entre -12,35 y -11,70, y longitud entre -77,25 y -76,70 |
| `velocidad_valida` | no nula, entre 0 y 120 km/h |
| `pasajeros_validos` | no nulos, entre 0 y la capacidad |

**Dos watermarks a propósito:**
- **Silver tolera 10 minutos:** así guarda la mayoría de los eventos atrasados.
- **Gold usa 3 minutos:** así una ventana se cierra y se publica unos 8 minutos después de empezar, en vez de 15. Un evento atrasado más de 3 minutos queda en Silver, pero ya no cambia una ventana de Gold que se publicó.
- **Es un intercambio explícito** entre completitud y frescura.

**Disparo:** el pipeline es *triggered*: cada corrida procesa lo que llegó y se detiene. Fuera de la ventana no consume nada.

**Durante la ventana de demostración** lo dispara el job `lima_transit_ventana` (`src/ventana/ventana.ipynb`):
- corre el pipeline cada 3 minutos durante 60 minutos;
- espera 8 minutos;
- hace una corrida final, que cierra las últimas ventanas de Gold.

Es un job y no un bucle en la terminal porque Azure Cloud Shell *"time out after 20 minutes without interactive activity"* (corta las sesiones con 20 minutos sin actividad del usuario) ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/cloud-shell/faq-troubleshooting)).

## 7. Alerta de congestión

- **Qué hace:** la alerta SQL `Congestión en corredores de Lima` cuenta los episodios que terminaron en los últimos 30 minutos y manda un correo si hay al menos uno.
- **Dónde corre:** en un SQL warehouse serverless 2X-Small, que se apaga a los 5 minutos sin uso.
- **Cuándo se activa:** `ventana_demo.sh` la despliega activa después de la primera corrida del pipeline. `borrar.sh` la elimina; si el entorno se deja para otro día, `pausar_alerta.sh` la pausa.
- **Por qué es un bundle aparte (`databricks/alerta/`):**
  - su consulta lee `gold.episodios_congestion`, que recién existe después de la primera corrida del pipeline;
  - así el bundle principal se despliega sin depender de esa tabla;
  - el bundle de la alerta encuentra el warehouse por su nombre (`lookup`).

## 8. Infraestructura como código y CI

- **Bicep (`infra/main.bicep`):**
  - Event Hubs con su event hub, el grupo de consumidores y las dos reglas;
  - el workspace de Databricks en modo `Serverless`;
  - y, cuando se pasa una imagen, el entorno de Container Apps con su job y Log Analytics.
  - Se eligió Bicep porque el estado vive en Azure Resource Manager: no hay archivo de estado que guardar entre sesiones de Cloud Shell.
- **Bundles (`databricks/`):**
  - el principal declara el pipeline, el secret scope y el warehouse;
  - el de `alerta/` declara la alerta;
  - los dos sin modo `development`, para que los recursos lleven su nombre tal cual.
- **Catálogo:** se crea con `CREATE CATALOG` en SQL, desde un job serverless de una sola corrida. En un workspace serverless, SQL es una de las vías documentadas para crear catálogos en el almacenamiento por defecto ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/storage/default-storage)).
- **GitHub Actions (`.github/workflows/simulador.yml`):**
  - corre las pruebas del simulador en cada cambio;
  - en `main`, construye la imagen y la publica en `ghcr.io/paradox10101/lima-transit-simulador`.
  - La imagen se construye en GitHub porque las tareas de Azure Container Registry están pausadas para los créditos gratuitos de Azure ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/container-registry/container-registry-tasks-overview)).
- **Calidad (`.github/workflows/calidad.yml`), en cada push y cada pull request:**
  - Ruff revisa el código Python (`ruff.toml`);
  - Bicep compila la plantilla de `infra/`;
  - corren las 29 pruebas, con Java 21 y Spark 4.3.0 (sección 14).

## 9. Despliegue paso a paso

Todo corre en Azure Cloud Shell (Bash), que ya trae Azure CLI, Bicep y Python. El CLI de Databricks (v1.27.0) lo instala el script si falta.

Cloud Shell sin cuenta de almacenamiento es efímero: si la sesión se reinicia, se pierde lo que había en ella ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/cloud-shell/get-started/ephemeral)). Basta con clonar el repositorio de nuevo: los scripts se pueden volver a correr.

```bash
git clone https://github.com/Paradox10101/lima-transit-streaming.git
cd lima-transit-streaming
export IMAGEN_SIMULADOR="ghcr.io/paradox10101/lima-transit-simulador:latest"
bash scripts/desplegar.sh
```

`desplegar.sh` hace, en orden:
1. registra los proveedores de recursos de la suscripción (Event Hubs, Databricks, Container Apps, Log Analytics y Azure Monitor, que hace falta para ver las métricas);
2. crea el grupo de recursos `rg-lima-transit` en West US 2;
3. valida y despliega el Bicep;
4. crea el catálogo y los schemas;
5. despliega el bundle principal;
6. guarda la cadena de conexión de solo escucha en el secret scope.

Sin `IMAGEN_SIMULADOR`, despliega todo menos el job del simulador. El simulador se puede correr entonces desde la misma sesión de Cloud Shell:

```bash
MINUTOS=15 bash scripts/simular_cloudshell.sh
```

**Ventana de demostración:** `ventana_demo.sh` hace lo siguiente y termina en unos 6 minutos:
1. arranca el simulador en Container Apps, que corre 60 minutos;
2. hace la primera corrida del pipeline;
3. activa la alerta;
4. lanza el job `lima_transit_ventana`, que sigue solo en Azure durante unos 70 minutos. La sesión de Cloud Shell se puede cerrar.

```bash
bash scripts/ventana_demo.sh
```

**Evidencia:** ejecuta las consultas de `databricks/consultas/` en el warehouse. Agrega las métricas de Event Hubs, las ejecuciones del simulador y las actualizaciones del pipeline. Deja todo en `~/evidencia_lima_transit_<fecha>.md`:

```bash
bash scripts/evidencia.sh
```

**Borrar todo:** la alerta, el bundle principal, el catálogo y el grupo de recursos. El grupo se borra del lado de Azure (`--no-wait`) y el script solo espera a confirmarlo:

```bash
bash scripts/borrar.sh
```

Las variables `GRUPO`, `UBICACION`, `MINUTOS`, `CADA_MIN` y `SIMULADOR` (`azure` o `ninguno`) cambian los valores por defecto.

## 10. Evidencia de ejecución

Se desplegó y se probó en una suscripción de Azure (West US 2) el 4 y 5 de diciembre de 2026, hora de Lima (UTC-5), en dos corridas:
- **Corrida 1:** simulador de 60 minutos (22:46 a 23:46) y ventana de demostración de 71,8 minutos, con 12 corridas del pipeline, todas en `COMPLETED`.
- **Corrida 2:** simulador con la corrección del reloj (sección 11) y ventana de 31 minutos, para medir la latencia real y repetir la prueba de congestión.

La salida completa de `evidencia.sh` de cada corrida está en [docs/evidencia/](docs/evidencia/).

### 10.1 Cuadre entre lo inyectado y lo detectado

Al terminar, el simulador imprime cuántas fallas inyectó:

```json
{"resumen": {"eventos_generados": 15120, "atrasados": 128, "eventos_emitidos": 15445, "duplicados": 325, "gps_invalidos": 70, "campos_nulos": 68, "congestiones_iniciadas": 3}}
```

El pipeline las detectó todas (corrida 1):

| Prueba | Simulador | Pipeline | Resultado |
|---|---|---|---|
| Mensajes | 15.445 emitidos | 15.445 filas en `bronze.eventos_crudos` | Exacto, sin pérdida |
| Eventos distintos | 15.120 generados | 15.120 valores de `evento_id` | Exacto |
| Duplicados | 325 | 325 | Exacto |
| GPS en (0, 0) | 70 | 70 fallas de `gps_en_lima` en el event log | Exacto |
| Campos vacíos | 68 | 36 fallas de `velocidad_valida` y 32 de `pasajeros_validos` | Exacto |
| Atrasados | 128 | 112 aceptados dentro del watermark y 16 descartados | Coherente |

**Silver cuadra al evento:**
- de los 15.120 eventos distintos, el watermark descartó 16;
- las expectativas evaluaron los 15.104 restantes;
- 137 fallaron alguna regla (uno falló dos);
- quedan 14.967 filas en `silver.posiciones`.

### 10.2 Latencia

La latencia es la hora del mensaje en Event Hubs (`timestamp` de Kafka) menos la hora del evento (`ts_evento`):

| Hora de ingesta (UTC) | Corrida | Eventos | p50 | p95 | p99 |
|---|---|---|---|---|---|
| 03:00 | 1 | 3.295 | -4,88 s | -4,87 s | -4,82 s |
| 04:00 | 1 | 11.672 | -4,88 s | -4,87 s | -4,84 s |
| 05:00 | 2 | 7.109 | **0,11 s** | **0,12 s** | **0,13 s** |

- **La latencia negativa de la corrida 1 destapó un error del simulador:** generaba cada paso antes de esperar el intervalo, así que cada evento salía con una hora 5 segundos en el futuro.
- **El arreglo:** se corrigió con una prueba nueva (sección 11).
- **Resultado en la corrida 2:** 0,11 segundos en la mediana.
- **El máximo (de 725 a 870 segundos)** corresponde a los eventos atrasados a propósito, que son menos del 1%.

### 10.3 Congestiones y alerta

| Corrida | Corredor | Sentido | Tramo | Inicio y fin (UTC) | Duración | Velocidad promedio | Eventos |
|---|---|---|---|---|---|---|---|
| 1 | Vía Expresa | ida | km 5 | 03:55 a 04:15 | 20 min | 2,9 km/h | 574 |
| 1 | Vía Expresa | vuelta | km 5 | 04:00 a 04:15 | 15 min | 3,0 km/h | 440 |
| 2 | Panamericana Sur | ida | km 19 | 05:20 a 05:40 | 20 min | 3,3 km/h | 666 |
| 2 | Vía Expresa | vuelta | km 5 | 05:30 a 05:50 | 20 min | 3,1 km/h | 742 |
| 2 | Vía Expresa | ida | km 4 | 05:35 a 05:55 | 20 min | 3,8 km/h | 571 |

Son los valores finales, después del reproceso de la sección 10.4. Por eso los dos primeros episodios tienen unos eventos más que en la evidencia de la corrida 1 (574 en vez de 573 y 440 en vez de 438): el reproceso sumó los eventos atrasados que antes se habían descartado.

- **Correos:** la alerta envió un correo a las 23:20 (corrida 1) y otros a las 00:50 y 01:20 (corrida 2).
  - Su frecuencia de notificación es "una vez": no repite el correo mientras la condición siga activa.
  - Vuelve a avisar recién después de un estado "De acuerdo".
- **En la corrida 1 el simulador inició 3 congestiones:**
  - la de la Vía Expresa se detectó en los dos sentidos;
  - las 2 de la Panamericana Sur no llegaron a 15 minutos seguidos bajo 5 km/h en un mismo kilómetro, porque 7 buses en 32 km dejan tramos sin datos;
  - la velocidad mínima de una ventana de ese corredor (2,9 km/h) muestra que sí ocurrieron (sección 15).

### 10.4 Pruebas adicionales

**Un evento de prueba enviado a mano:**
- **Cómo se envió:** desde el Explorador de datos de Event Hubs ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/event-hubs/event-hubs-data-explorer)), con el rol de datos Azure Event Hubs Data Owner asignado por CLI.
- **Qué llevaba:** el evento `prueba-manual-001`, con GPS en (0, 0).
- **Resultado:** después de una corrida del pipeline quedó en `silver.eventos_rechazados` con la regla `gps_en_lima`, en la partición 1 con el offset 14697.

**Reproceso desde Bronze** (actualización completa del pipeline, después de las dos corridas):

| Momento | Bronze | Silver | Cuarentena | Ventanas de Gold | Episodios | Descartados por watermark |
|---|---|---|---|---|---|---|
| Antes | 30.888 | 29.935 | 288 | 1.133 | 5 | 21 |
| Después | 30.888 | **29.956** | 288 | 1.133 | 5 | **0** |

- **Bronze no se reinicia** (`pipelines.reset.allowed = false`): el reproceso no depende de lo que Event Hubs todavía retenga.
- **Silver ganó los 21 eventos que antes había descartado por llegar tarde.** Al reprocesar todo en un solo lote, el watermark todavía no había avanzado.
- **Conclusión:** lo que descarta un watermark depende del orden y del agrupamiento en que llegan los datos, no solo de los datos.

### 10.5 Capturas

<table>
<tr>
<td width="50%"><a href="docs/img/01_grupo_de_recursos.png"><img src="docs/img/01_grupo_de_recursos.png" alt="Grupo de recursos"></a><br>Los 5 recursos creados por Bicep y el final de <code>desplegar.sh</code> en Cloud Shell</td>
<td width="50%"><a href="docs/img/13_bicep.png"><img src="docs/img/13_bicep.png" alt="Despliegue de Bicep"></a><br>El despliegue de Bicep <code>lima-transit</code>, correcto en 1 minuto y 25 segundos</td>
</tr>
<tr>
<td><a href="docs/img/03_simulador_terminado.png"><img src="docs/img/03_simulador_terminado.png" alt="Simulador en Container Apps"></a><br>El simulador como job de Container Apps: una ejecución de 1 hora, terminada con éxito</td>
<td><a href="docs/img/03_resumen_del_simulador.png"><img src="docs/img/03_resumen_del_simulador.png" alt="Resumen del simulador"></a><br>El resumen de fallas inyectadas, leído del registro del contenedor</td>
</tr>
<tr>
<td><a href="docs/img/02_event_hubs_mensajes.png"><img src="docs/img/02_event_hubs_mensajes.png" alt="Métricas de Event Hubs"></a><br>Event Hubs en 6 horas: mensajes entrantes (azul) y lecturas del pipeline por lotes (rosado)</td>
<td><a href="docs/img/15_evento_crudo.png"><img src="docs/img/15_evento_crudo.png" alt="Evento en el Explorador de datos"></a><br>Un evento tal como llegó a Event Hubs, en el Explorador de datos</td>
</tr>
<tr>
<td><a href="docs/img/04_pipeline.png"><img src="docs/img/04_pipeline.png" alt="Grafo del pipeline"></a><br>El pipeline: Bronze, Silver con cuarentena y Gold</td>
<td><a href="docs/img/05_expectativas.png"><img src="docs/img/05_expectativas.png" alt="Expectativas de Silver"></a><br>Las reglas de calidad de Silver y lo que descartó cada una</td>
</tr>
<tr>
<td><a href="docs/img/10_linaje.png"><img src="docs/img/10_linaje.png" alt="Linaje en Unity Catalog"></a><br>El linaje en Unity Catalog, de Bronze a <code>episodios_congestion</code></td>
<td><a href="docs/img/09_ventanas.png"><img src="docs/img/09_ventanas.png" alt="Ventanas de demostración"></a><br>Las dos ventanas de demostración, orquestadas por el job <code>lima_transit_ventana</code></td>
</tr>
<tr>
<td><a href="docs/img/06_mapa.png"><img src="docs/img/06_mapa.png" alt="Mapa de buses"></a><br>Dashboard: la última posición de cada bus en los tres corredores</td>
<td><a href="docs/img/11_genie.png"><img src="docs/img/11_genie.png" alt="Agente de Genie"></a><br>Un agente de Genie responde en español con las mismas cifras de la evidencia</td>
</tr>
<tr>
<td><a href="docs/img/07_correo_alerta.png"><img src="docs/img/07_correo_alerta.png" alt="Correo de la alerta"></a><br>El correo de la alerta de congestión</td>
<td><a href="docs/img/07_alerta_historial.png"><img src="docs/img/07_alerta_historial.png" alt="Historial de la alerta"></a><br>El historial de la alerta en la corrida 2: tres disparos y dos correos</td>
</tr>
<tr>
<td><a href="docs/img/12_latencia.png"><img src="docs/img/12_latencia.png" alt="Latencia de la corrida 2"></a><br>La latencia de la corrida 2: 0,11 segundos en la mediana</td>
<td><a href="docs/img/16_evento_enviado.png"><img src="docs/img/16_evento_enviado.png" alt="Evento de prueba enviado"></a><br>El evento de prueba enviado desde el Explorador de datos</td>
</tr>
<tr>
<td><a href="docs/img/17_cuarentena.png"><img src="docs/img/17_cuarentena.png" alt="Evento de prueba en la cuarentena"></a><br>El evento de prueba en la cuarentena, con la regla que falló</td>
<td><a href="docs/img/08_github_actions.png"><img src="docs/img/08_github_actions.png" alt="GitHub Actions"></a><br>GitHub Actions: pruebas e imagen del simulador</td>
</tr>
<tr>
<td><a href="docs/img/19_costo_por_componente.png"><img src="docs/img/19_costo_por_componente.png" alt="Costo por componente"></a><br>El costo de Databricks por componente, consultado en <code>system.billing</code></td>
<td><a href="docs/img/20_episodios.png"><img src="docs/img/20_episodios.png" alt="Episodios de congestión"></a><br>Los 5 episodios de congestión de las dos corridas</td>
</tr>
<tr>
<td><a href="docs/img/21_encendidos_del_warehouse.png"><img src="docs/img/21_encendidos_del_warehouse.png" alt="Encendidos del warehouse"></a><br>Encendidos y apagados del warehouse por hora, de <code>system.compute.warehouse_events</code></td>
<td><a href="docs/img/22_dbu_por_hora.png"><img src="docs/img/22_dbu_por_hora.png" alt="DBU por hora y producto"></a><br>DBU por hora y por producto: el pipeline y el warehouse gastaron parecido</td>
</tr>
<tr>
<td><a href="docs/img/18_reproceso_antes.png"><img src="docs/img/18_reproceso_antes.png" alt="Conteos antes del reproceso"></a><br>Conteos antes del reproceso</td>
<td><a href="docs/img/18_reproceso_despues.png"><img src="docs/img/18_reproceso_despues.png" alt="Conteos después del reproceso"></a><br>Conteos después del reproceso</td>
</tr>
</table>

## 11. Problemas encontrados en la ejecución y cómo se resolvieron

| Síntoma | Causa | Solución |
|---|---|---|
| El despliegue del bundle falló: *"multiple resources or scripts have been defined with the same key: lima_transit"* | El secret scope y el SQL warehouse usaban la misma clave dentro del bundle | Claves distintas ([`50c408b`](https://github.com/Paradox10101/lima-transit-streaming/commit/50c408b)) |
| Las métricas de Event Hubs decían "No se encuentra el recurso" ([captura](docs/img/problema_metricas_sin_insights.png)) | La suscripción no tenía registrado `Microsoft.Insights`, que los gráficos de métricas necesitan ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/azure-monitor/metrics/metrics-troubleshoot)) | `desplegar.sh` lo registra ([`e3926c3`](https://github.com/Paradox10101/lima-transit-streaming/commit/e3926c3)) |
| Latencia negativa (-4,88 s) | El simulador generaba cada paso antes de esperar el intervalo | Espera antes de generar, con una prueba nueva ([`d5a0ad9`](https://github.com/Paradox10101/lima-transit-streaming/commit/d5a0ad9)) |
| `evidencia.sh` mostraba 0 mensajes en Event Hubs | `az monitor metrics list` con solo `--start-time` calcula el fin sumando el desfase por defecto de 1 hora ([Microsoft Learn](https://learn.microsoft.com/en-us/cli/azure/monitor/metrics?view=azure-cli-latest#az-monitor-metrics-list)) | Se pasan el inicio y el fin, y se muestra hora por hora ([`e4f101e`](https://github.com/Paradox10101/lima-transit-streaming/commit/e4f101e)) |
| La cuarentena contaba 72 GPS inválidos y el event log 70 | La cuarentena lee Bronze antes de deduplicar | La consulta 04 muestra filas y eventos distintos por separado ([`e4f101e`](https://github.com/Paradox10101/lima-transit-streaming/commit/e4f101e)) |
| GitHub Actions avisaba que Node 20 está en desuso | Las acciones usaban versiones con Node 20, que GitHub retiró de sus runners ([GitHub Changelog](https://github.blog/changelog/2025-09-19-deprecation-of-node-20-on-github-actions-runners/)) | Versiones con Node 24 ([`b90267f`](https://github.com/Paradox10101/lima-transit-streaming/commit/b90267f)) |
| Cloud Shell se reinició y se perdió el repositorio clonado | Sin cuenta de almacenamiento, Cloud Shell es efímero ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/cloud-shell/get-started/ephemeral)) | Se clona de nuevo; los scripts se pueden volver a correr sin romper nada |

## 12. Costos y cómo se controlan

Precios de lista en West US 2, de la [API de precios de Azure](https://prices.azure.com/api/retail/prices), consultados el 2 de diciembre de 2026:

| Recurso | Precio | Uso en el proyecto |
|---|---|---|
| Event Hubs Standard | USD 0,03 por hora por unidad de capacidad y USD 0,028 por millón de eventos | 1 unidad; unos 15.000 eventos por hora de simulación |
| Databricks serverless, jobs y pipelines | USD 0,45 por DBU-hora | Solo durante las corridas del pipeline |
| Databricks SQL serverless | USD 0,70 por DBU-hora; el 2X-Small consume 4 DBU por hora | Solo mientras la alerta o un dashboard lo usan |
| Container Apps, plan de consumo | 180.000 vCPU-segundos gratis al mes por suscripción ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/container-apps/billing)) | 0,25 vCPU durante cada ventana |

**Consumo real de Databricks en las dos corridas,** medido con la tabla `system.billing.usage` unida a `system.billing.list_prices`, a precio de lista:

| Producto | DBU | Costo de lista (USD) |
|---|---|---|
| Pipeline (`DLT`) | 11,96 | 5,38 |
| SQL warehouse | 8,80 | 6,16 |
| Genie | 2,30 | 0,00: su uso es gratuito hasta el 31 de enero de 2027 ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/genie/monitor-cost)) |
| Optimización predictiva | 0,87 | 0,39 |
| Almacenamiento por defecto | 0,29 | 0,01 |
| Red y jobs | 0,02 | 0,00 |
| **Total** | **24,24** | **11,94** |

**Cuándo y por qué se gastó** (DBU por hora, hora de Lima; capturas 21 y 22):

| Hora | Pipeline (DLT) | SQL warehouse | Genie | Encendidos del warehouse |
|---|---|---|---|---|
| 22:00 | 1,48 | 0,38 | 0,00 | sin registro |
| 23:00 | 5,33 | 2,84 | 0,24 | 2 |
| 00:00 | 2,85 | 3,28 | 2,05 | 5 |
| 01:00 | 2,30 | 2,31 | 0,00 | 4 |

- **El warehouse costó tanto como el pipeline.**
  - Un 2X-Small consume 4 DBU por hora: los 2,84, 3,28 y 2,31 DBU equivalen a estar encendido de 35 a 49 minutos de cada hora.
  - En esas tres horas se encendió 11 veces (`system.compute.warehouse_events`).
- **Quién lo encendía:**
  - la alerta, cada 10 minutos;
  - el dashboard, Genie y las consultas de la evidencia.
  - Cada encendido dura al menos los 5 minutos de autoapagado.
- **Lección:** con poco volumen, la capa de consulta puede costar tanto como el procesamiento. La frecuencia de la alerta y el autoapagado del warehouse pesan en la factura tanto como el pipeline. Por eso la alerta se pausa fuera de las ventanas.

- **Cómo se consulta:** estas tablas piden ser administrador de la cuenta y del metastore ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/#grant-access-to-system-tables)).
- **Por qué hubo que crear otra cuenta:** la consola de cuentas no acepta cuentas personales de Microsoft. Se entró con una cuenta organizacional del directorio y desde ahí se asignaron los dos roles.

```sql
SELECT u.billing_origin_product AS producto,
       round(sum(u.usage_quantity), 2) AS dbu,
       round(sum(u.usage_quantity * p.pricing.effective_list.default), 2) AS costo_lista
FROM system.billing.usage u
LEFT JOIN system.billing.list_prices p
  ON u.sku_name = p.sku_name
 AND u.usage_end_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
WHERE u.usage_date >= DATE'2026-12-04'
  AND u.workspace_id = '<id del workspace>'
GROUP BY u.billing_origin_product
ORDER BY dbu DESC
```

**Guardas:**
- el pipeline no es continuo;
- la alerta queda pausada fuera de las ventanas;
- el warehouse se apaga solo a los 5 minutos;
- el simulador corre una sola vez por ventana y termina;
- `borrar.sh` deja la suscripción vacía.

## 13. Decisiones de diseño

| Decisión | Motivo |
|---|---|
| Event Hubs con protocolo Kafka y no el conector nativo de Event Hubs | Los pipelines no permiten bibliotecas JVM de terceros, y el conector de Kafka ya viene en Databricks Runtime ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/ldp/event-hubs)) |
| `bus_id` como clave del mensaje | Mantiene en orden los eventos de cada bus dentro de su partición |
| Deduplicación por `evento_id` dentro del watermark | Event Hubs entrega *at least once* (al menos una vez); el consumidor tiene que ser idempotente |
| Watermark de 10 minutos en Silver y de 3 en Gold | Silver prioriza la completitud y Gold la frescura (sección 6) |
| Cuarentena como tabla aparte | Cada evento rechazado queda consultable, con la regla que falló y su offset en Event Hubs |
| Congestión como materialized view sobre las ventanas | Unir ventanas seguidas (*gaps and islands*) es una consulta sobre poco volumen; no necesita estado de streaming |
| Pipeline triggered y no continuo | Los datos llegan en ventanas de demostración; un pipeline continuo cobraría todo el día |
| Simulador como job de Container Apps | Corre una ventana y termina; no queda nada encendido |
| Ventana orquestada por un job de Databricks | No depende de que la sesión de Cloud Shell siga abierta |
| Bicep para Azure y bundle para Databricks | Cada herramienta administra lo suyo; Bicep no necesita archivo de estado |
| Imagen en GitHub Container Registry | Las tareas de Azure Container Registry están pausadas en créditos gratuitos |

## 14. Pruebas

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements-dev.txt -r requirements-pipeline.txt
.venv/Scripts/python -m pytest
```

Son 29 pruebas, y GitHub Actions las corre en cada cambio:

| Archivo | Pruebas | Qué comprueba |
|---|---|---|
| `test_simulador.py` | 12 | Las longitudes reales de los corredores, que las posiciones caigan en Lima, el determinismo con semilla, el esquema y los rangos del evento, cada falla inyectada, la cadena de conexión de Event Hubs, que en tiempo real espere el intervalo antes de emitir y la ejecución completa a un archivo |
| `test_contrato.py` | 5 | Que el contrato sea un JSON Schema válido, que los eventos sanos lo cumplan, que las fallas inyectadas lo rompan y que coincida con el esquema de Silver |
| `test_pipeline_silver.py` | 6 | Con Spark en streaming: que cada falla inyectada dispare su regla y solo esa, que la cuarentena guarde el mensaje y su offset, que los duplicados queden en una sola copia y que `tramo_km`, `ocupacion` y `latencia_s` salgan bien |
| `test_pipeline_gold.py` | 6 | Las ventanas de 5 minutos, la última posición de cada bus y los episodios de congestión: ventanas seguidas, mínimo de 15 minutos, cortes por una ventana rápida o por un hueco, y sentidos y corredores por separado |

**Cómo se prueba el pipeline sin Databricks:**
- `tests/pipeline_local.py` ejecuta `silver.py` y `gold.py` **sin modificarlos**.
- Solo reemplaza lo que da Databricks: los decoradores de `pyspark.pipelines`, la configuración del pipeline y la lectura de tablas.
- Las expectativas de Silver se aplican igual que en el pipeline: se descarta la fila si alguna regla no se cumple.
- Silver corre como consulta de streaming real (fuente de archivos, `trigger(availableNow=True)` y destino en memoria), porque `dropDuplicatesWithinWatermark` solo existe en streaming.
- Gold se prueba con DataFrames estáticos.
- Se usa Spark de código abierto 4.3.0, no el runtime de Databricks.

**En Windows** las pruebas de Silver se saltan: leer archivos en streaming necesita las bibliotecas nativas de Hadoop (`winutils`). Corren en Linux y en GitHub Actions. Las de Gold, el contrato y el simulador corren en cualquier sistema con Java instalado.

## 15. Límites conocidos

- **Datos simulados:** los buses y sus eventos no son reales. Lo real es la geometría de las vías.
- **Watermark de Gold:** un evento atrasado más de 3 minutos ya no cambia las ventanas de Gold que se publicaron, aunque sí llega a Silver.
- **Un solo target:** el bundle tiene un target, `dev`. Un entorno de producción sería otro target, con su propio catálogo.
- **Cobertura:** con 7 buses en 32 km, la Panamericana Sur deja tramos sin datos. Una congestión puede no sumar 15 minutos seguidos en un mismo kilómetro y no detectarse (sección 10.3).
- **Qué mide la latencia:** el tramo del simulador a Event Hubs. Con el pipeline triggered, un evento llega a Gold en la corrida siguiente, cada 3 a 6 minutos durante la ventana.
- **Watermark y reproceso:** al reprocesar desde Bronze en un solo lote, el watermark puede descartar menos eventos que en la ejecución original (sección 10.4).

## 16. Licencias

- **Código:** licencia MIT (archivo [LICENSE](LICENSE)).
- **Rutas** (`simulador/datos/rutas_lima.geojson`): datos derivados de OpenStreetMap, © colaboradores de OpenStreetMap, disponibles bajo la Open Database License (ODbL) 1.0: https://www.openstreetmap.org/copyright
