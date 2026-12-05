# Lima Transit Streaming

![Azure Event Hubs](https://img.shields.io/badge/Azure_Event_Hubs-Kafka-0078D4)
![Azure Databricks](https://img.shields.io/badge/Azure_Databricks-serverless-FF3621?logo=databricks&logoColor=white)
![Lakeflow](https://img.shields.io/badge/Lakeflow-Structured_Streaming-1B3139)
![Container Apps](https://img.shields.io/badge/Azure_Container_Apps-jobs-0078D4)
![Bicep](https://img.shields.io/badge/IaC-Bicep-2E7D32)
![GitHub Actions](https://img.shields.io/badge/CI-GitHub_Actions-2088FF?logo=githubactions&logoColor=white)
[![Simulador](https://github.com/Paradox10101/lima-transit-streaming/actions/workflows/simulador.yml/badge.svg)](https://github.com/Paradox10101/lima-transit-streaming/actions/workflows/simulador.yml)
![Licencia MIT](https://img.shields.io/badge/licencia-MIT-lightgrey)

Monitor en tiempo real de buses en tres corredores reales de Lima:
- **Fuente:** un simulador genera la posición GPS, la velocidad y los pasajeros de cada bus cada 5 segundos.
- **Ingesta:** Azure Event Hubs recibe los eventos por su protocolo Kafka.
- **Procesamiento:** un pipeline de streaming de Lakeflow en Databricks los limpia, descarta duplicados y eventos atrasados, y calcula la velocidad por tramo.
- **Salida:** detecta congestiones y avisa por correo.

Toda la infraestructura se levanta y se borra con comandos.

Es un proyecto propio, hecho por iniciativa personal para practicar streaming de punta a punta en Azure. Las rutas salen de OpenStreetMap; los buses y sus eventos son simulados.

**Estado (diciembre de 2026):**
- **Funcionando:** el simulador, sus pruebas y la integración continua.
- **Listo para correr:** el despliegue en Azure.
- **Pendiente:** su evidencia (conteos, latencias y capturas) se agrega a este README después de la primera ejecución.

> **English summary.**
> - **What:** a real-time transit monitor for three real corridors in Lima, Peru.
> - **Source:** a Python simulator, running as an Azure Container Apps job, streams bus GPS events into Azure Event Hubs through its Kafka endpoint.
> - **Pipeline:** a Lakeflow Spark Declarative Pipeline on serverless Azure Databricks lands raw events in Bronze. Silver handles data quality, quarantine and watermark-based deduplication of late and duplicate events. Gold computes 5-minute windowed speed per road segment and detects congestion episodes.
> - **Serving:** a SQL alert notifies congestion by email.
> - **Infrastructure:** Bicep for the Azure resources, a Declarative Automation Bundle for the Databricks resources, and GitHub Actions for tests and the container image.
> - **Status:** the simulator, its tests and CI run today; execution evidence from Azure will be added after the first deployment.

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
10. [Costos y cómo se controlan](#10-costos-y-cómo-se-controlan)
11. [Decisiones de diseño](#11-decisiones-de-diseño)
12. [Pruebas](#12-pruebas)
13. [Límites conocidos](#13-límites-conocidos)
14. [Licencias](#14-licencias)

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
├── tests/test_simulador.py       pruebas del simulador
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
└── .github/workflows/            pruebas e imagen del simulador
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

## 9. Despliegue paso a paso

Todo corre en Azure Cloud Shell (Bash), que ya trae Azure CLI, Bicep y Python. El CLI de Databricks (v1.27.0) lo instala el script si falta.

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

## 10. Costos y cómo se controlan

Precios de lista en West US 2, de la [API de precios de Azure](https://prices.azure.com/api/retail/prices), consultados el 2 de diciembre de 2026:

| Recurso | Precio | Uso en el proyecto |
|---|---|---|
| Event Hubs Standard | USD 0,03 por hora por unidad de capacidad y USD 0,028 por millón de eventos | 1 unidad; unos 15.000 eventos por hora de simulación |
| Databricks serverless, jobs y pipelines | USD 0,45 por DBU-hora | Solo durante las corridas del pipeline |
| Databricks SQL serverless | USD 0,70 por DBU-hora; el 2X-Small consume 4 DBU por hora | Solo mientras la alerta o un dashboard lo usan |
| Container Apps, plan de consumo | 180.000 vCPU-segundos gratis al mes por suscripción ([Microsoft Learn](https://learn.microsoft.com/en-us/azure/container-apps/billing)) | 0,25 vCPU durante cada ventana |

**Guardas:**
- el pipeline no es continuo;
- la alerta queda pausada fuera de las ventanas;
- el warehouse se apaga solo a los 5 minutos;
- el simulador corre una sola vez por ventana y termina;
- `borrar.sh` deja la suscripción vacía.

## 11. Decisiones de diseño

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

## 12. Pruebas

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements-dev.txt
.venv/Scripts/python -m pytest
```

Son 11 pruebas del simulador:
- las longitudes reales de los corredores;
- que las posiciones caigan dentro de Lima;
- el determinismo con semilla;
- el esquema y los rangos del evento;
- los duplicados, los atrasados con su hora original, las congestiones, el GPS inválido y los campos vacíos;
- la lectura de la cadena de conexión de Event Hubs;
- la ejecución completa a un archivo.

GitHub Actions las corre en cada cambio.

## 13. Límites conocidos

- **Datos simulados:** los buses y sus eventos no son reales. Lo real es la geometría de las vías.
- **Watermark de Gold:** un evento atrasado más de 3 minutos ya no cambia las ventanas de Gold que se publicaron, aunque sí llega a Silver.
- **Un solo target:** el bundle tiene un target, `dev`. Un entorno de producción sería otro target, con su propio catálogo.

## 14. Licencias

- **Código:** licencia MIT (archivo [LICENSE](LICENSE)).
- **Rutas** (`simulador/datos/rutas_lima.geojson`): datos derivados de OpenStreetMap, © colaboradores de OpenStreetMap, disponibles bajo la Open Database License (ODbL) 1.0: https://www.openstreetmap.org/copyright
