# AeroRadar

Un radar web de tráfico observado sobre la península, Baleares y su entorno. Java publica posiciones Avro en Kafka; Flink calcula trayectorias y patrones, ClickHouse conserva los resultados y Leaflet muestra el flujo mediante WebSocket.

![Mapa y señales durante una reproducción real](docs/demo.gif)

**[Vídeo real de dos minutos](docs/demo-2min.mp4)** · [Captura del radar](docs/radar.jpg) · [Traza de una aeronave](docs/trajectory.jpg) · [Actividad observada](docs/activity.jpg) · [Datos y alcance](docs/sources.jpg) · [Pruebas y medidas](docs/validation.md)

La demo utiliza **1.386.938 posiciones reales de 2.758 aeronaves**, capturadas por ADSB.lol el 10 de noviembre de 2026. Reproduce el día completo a **10×**, conservando los instantes de observación, y se detiene al terminar. No añade aviones ni interpola posiciones. Las señales son coincidencias de reglas, no incidencias confirmadas.

## Probarlo

```bash
git clone https://github.com/PedroFlores199/AeroRadar.git
cd AeroRadar
docker compose up --build
```

Abre **http://localhost:5103**. Se necesita Docker con unos 8 GB disponibles para su máquina virtual y conexión inicial para descargar las imágenes y la cartografía. El repositorio incluye el día preparado, unos 55 MB comprimidos. No hacen falta cuenta de OpenSky, claves ni recursos de pago para la reproducción.

1. Observa los aviones y las señales de descenso, giro o falta de nuevas posiciones.
2. Filtra por indicativo, dirección ICAO, zona o aeronaves en vuelo.
3. Selecciona una aeronave para ver su traza de los últimos cinco minutos y sus valores observados.
4. En «Actividad», consulta aeronaves distintas por hora y movimientos próximos a los aeropuertos del catálogo.

El primer arranque tarda mientras se preparan Kafka, Schema Registry, ClickHouse y Flink. La hora del lateral es UTC de la fuente, no la hora actual. La reproducción completa dura unas dos horas y veinticuatro minutos. Para empezar directamente por la mañana en un proyecto de Docker separado:

```bash
REPLAY_START=2026-11-10T08:00:00Z docker compose --project-name aeroradar-morning up --build
```

Los proyectos usan los mismos puertos: detén primero el anterior con `docker compose stop`. `docker compose down` conserva los volúmenes. No se borran datos automáticamente para repetir el día; utiliza otro nombre de proyecto si quieres una ejecución independiente.

## Qué hace cada parte

```mermaid
flowchart LR
  A[ADSB.lol · reproducción de un día] --> B[Productor Java 21]
  O[OpenSky · adaptador opcional] --> B
  B --> K[Kafka · posiciones Avro]
  R[Schema Registry] --- B
  R --- F
  K --> F[Flink · estado, tiempo de evento y CEP]
  F --> P[Kafka · trayectorias, señales y ventanas]
  C[Checkpoints en volumen] --- F
  P --> D[Proyección Java]
  D --> H[ClickHouse]
  D --> W[WebSocket y API]
  H --> W
  W --> L[Leaflet y panel de actividad]
```

| Carpeta | Responsabilidad |
|---|---|
| `producer/` | Reproducción acotada, consultas OpenSky, control de cuota y publicación idempotente. |
| `flink-jobs/` | Estado por aeronave, distancia observada, trazas, temporizadores, CEP y agregados de un minuto. |
| `dashboard/` | Consumidor confirmado, proyección en ClickHouse, REST, WebSocket e interfaz. |
| `common/` | Contratos Avro, framing compatible con Schema Registry, geometría y catálogo de aeropuertos. |
| `data/replay/` | Día abierto preparado, procedencia, huella y licencia de la base derivada. |
| `clickhouse/` | Tablas con columnas tipadas, usuario de demostración y límites de recursos. |
| `scripts/` | Preparación de datos, catálogo de aeropuertos y restauración de checkpoints al arrancar Flink. |

Elegí Flink por su combinación de DataStream, estado por clave, temporizadores en tiempo de evento y CEP. Encaja con reglas que dependen de la secuencia de observaciones de cada aeronave y permite probar el estado con el test harness. Kafka separa la captura del cálculo y del almacén; ClickHouse facilita consultas analíticas sobre lo observado.

## Reglas y significado

| Señal o cálculo | Regla de la demo |
|---|---|
| Descenso medido | Dos observaciones consecutivas con velocidad vertical inferior a −15,24 m/s, dentro de 45 segundos; patrón CEP real. Un descenso normal puede cumplirlo y uno prolongado produce varias coincidencias. |
| Giro en círculo | Giro neto de al menos 330°, predominio del mismo sentido, cierre a menos de 4 km y duración entre uno y cinco minutos. La tolerancia recoge el muestreo; no confirma una espera operacional. |
| Código especial | 7500, 7600 o 7700, al cambiar el código observado. Los tests verifican los tres; no se insertan emergencias ficticias en la captura. |
| Sin nuevas posiciones | 180 segundos de tiempo de evento sin observaciones de una aeronave en vuelo. Puede ser pérdida de cobertura, aterrizaje o salida de la zona. No se avisa si la última posición estaba a menos de 15 km de un aeropuerto del catálogo y a menos de 300 m sobre su elevación, porque muchas antenas no cubren la pista. |
| En vuelo | No declarada en tierra, con altitud conocida y a más de 30 m/s, por encima del rodaje. La altitud no se compara con un umbral fijo porque es barométrica, sobre el nivel del mar. |
| Distancia | Suma geográfica del tramo observado. Un hueco prolongado reinicia el tramo; no equivale a distancia total del vuelo. |
| Ventanas de un minuto | Aeronaves distintas en vuelo por zona y transiciones observadas tierra/vuelo a menos de 15 km de un aeropuerto del catálogo. El punto en el aire tiene que ir a más de 30 m/s y a menos de 450 m sobre la elevación de ese aeropuerto: la altitud ADS-B es barométrica, sobre el nivel del mar. Se muestran ventanas cerradas. |

El catálogo contiene 69 aeropuertos grandes y medianos de España y Portugal dentro del área, con su elevación; se genera desde OurAirports con `scripts/build_airports.py`. «Próximo del catálogo» no significa el aeropuerto más próximo de todos los existentes, ni identifica origen o destino. Los datos no incluyen horarios ni itinerarios, por lo que **no se fabrican rutas, desvíos ni retrasos estimados**. El área también incluye zonas vecinas de Francia y Marruecos, y no incluye Canarias.

## Resultados medidos en este ordenador

| Comprobación | Resultado |
|---|---:|
| Posiciones publicadas en el día completo | 1.386.938 |
| Posiciones únicas finales en ClickHouse | 1.386.938 |
| Aeronaves distintas | 2.758 |
| Duración real de la reproducción 10× | 8.639,994 s |
| Media durante todo el día reproducido | 160,53 eventos/s |
| Media en una muestra de tres minutos | 263,78 eventos/s |
| Mayor ritmo de cinco segundos en esa muestra | 327,62 eventos/s |
| p95 al cerrar esa muestra, últimas 10.000 posiciones | 2.008 ms |
| Recuperación al reiniciar TaskManager | 9,06 s, checkpoint restaurado |
| Reinicio de JobManager | Restauración automática y mismo total de posiciones únicas |

Medidas en Mac M2 Max, 32 GB, Docker Desktop con 8 GB, un broker y otros servicios del portfolio compartiendo recursos. La latencia va desde la publicación hasta la proyección e incluye la confirmación de las transacciones de Flink. La muestra no mide la capacidad máxima ni el percentil de todo el día. [Datos completos](docs/performance.json), [día completo](docs/full-day.json), [reinicio de TaskManager](docs/recovery.json) y [reinicio de JobManager](docs/jobmanager-recovery.json).

## Estado, reintentos y límites

Flink usa marcas de agua de cinco segundos, inactividad de treinta, checkpoints cada dos segundos y salidas transaccionales a Kafka. Cada transacción se precompromete en un checkpoint y se confirma al completarlo; caduca a los 15 minutos, el máximo que admite el broker (`KAFKA_TRANSACTION_MAX_TIMEOUT_MS`). Si el job pasa caído más tiempo que eso entre los dos pasos, Kafka aborta la transacción y esas salidas se pierden, así que el margen tiene que cubrir de sobra una recuperación. A cambio, si el job no vuelve, una transacción abierta puede retener a los lectores `read_committed` hasta que caduque. Al arrancar el coordinador, el script restaura el checkpoint retenido más reciente del volumen. Todos los operadores tienen un `uid` fijo, también el CEP, que guarda el autómata de cada avión; un test lo comprueba sobre el grafo del job. Los checkpoints anteriores a ese cambio no se pueden restaurar y las tablas de ClickHouse también han cambiado: si ya habías ejecutado una versión anterior, empieza con volúmenes nuevos (`docker compose down -v`).

La proyección a ClickHouse admite reentregas: confirma offsets después de insertar. Las tablas ([clickhouse/init.sql](clickhouse/init.sql)) guardan cada dato en su columna tipada (`DateTime64`, `LowCardinality`, `Map`), se parten por día del evento y usan `ReplacingMergeTree`, que deduplica posiciones, señales y ventanas por claves estables. Las consultas usan `FINAL` solo donde un duplicado cambiaría el resultado, como un recuento o una suma; la tabla de aeropuertos se suma en SQL y los valores viajan como parámetros de ClickHouse, no dentro del texto de la consulta. **La proyección no se presenta como exactamente una vez de extremo a extremo.** Los datos caducan siete días después de su ingesta. El mapa conserva un estado acotado y muestra tres minutos recientes según el reloj de la fuente; al terminar la reproducción mantiene la última observación.

Es una instalación de demostración, con un broker, sin alta disponibilidad ni TLS. Los puertos se publican solo en el ordenador local. Las contraseñas incluidas son valores de ejemplo para este entorno aislado; no son credenciales de ninguna cuenta ni deben reutilizarse fuera de la demo.

## Pruebas y OpenSky opcional

```bash
mvn --batch-mode verify
python3 -m unittest discover -s scripts/tests -t scripts
```

Java 21 y Maven 3.9: **40 pruebas** de Java, incluyendo serialización Avro y evolución de esquema, geometría, catálogo de aeropuertos con su elevación, límites de reproducción, parser OpenSky, test harness de trayectorias con restauración de estado, un despegue y un aterrizaje reales de El Prat, el día real entero por la regla de despegues y aterrizajes, ejecuciones locales reales de Flink CEP y de las ventanas de un minuto, `uid` de todos los operadores, filas de ClickHouse comparadas con `init.sql` y la proyección contra servicios simulados y el manifiesto del replay. Python: **12 pruebas** de los scripts de datos y de medida. `mvn verify` también comprueba el formato de google-java-format. GitHub Actions valida los tests, el formato y las tres imágenes de servicio. [Detalles de validación](docs/validation.md).

La prueba de extremo a extremo levanta el compose entero en un proyecto aparte, reproduce 20.000 posiciones reales desde las 07:30 a 100× y comprueba, contra el propio fichero del replay, que ClickHouse y la API tienen todas las posiciones, aeronaves y el periodo esperados; también que hay despegues o aterrizajes en aeropuertos a nivel del mar, que el mapa y las trazas responden y que Flink completa checkpoints. Necesita Docker con unos 8 GB libres y borra el proyecto al acabar. También se puede lanzar a mano desde GitHub Actions («End-to-end replay with Docker Compose»).

```bash
python3 scripts/e2e.py
```

Los JSON de `docs/` se pueden regenerar contra el sistema en marcha con `scripts/measure_performance.py`, `scripts/measure_recovery.py taskmanager|jobmanager` y `scripts/measure_full_day.py`, que consultan la API del dashboard, la API REST de Flink y ClickHouse. [Cómo se usa cada uno](docs/validation.md).

El adaptador OpenSky permanece apagado por defecto. Consulta estados dentro del área, conserva los instantes de posición, evita repetir posiciones y respeta respuestas 429 con espera. El modo anónimo tiene una cuota reducida; OAuth se configura solo mediante variables de entorno, nunca con claves en el código. Su autenticación con credenciales de cuenta no forma parte de las pruebas publicadas.

Para usarlo, revisa primero sus condiciones de uso y activa el archivo [compose.live.yaml](compose.live.yaml) en un proyecto de Docker distinto, con las variables de [.env.example](.env.example). Las condiciones de OpenSky difieren de las de ADSB.lol: no se publican sus capturas ni se utilizan en el GIF o el vídeo de este repositorio.

## Regenerar los datos

El día preparado sale de la captura pública de ADSB.lol, partida en dos trozos de un tar de 2,0 y 1,69 GB. `scripts/import_history.py` los lee en streaming, sin descomprimirlos en disco: recorta el área, se queda con el primer punto de cada intervalo de 10 s por aeronave, pasa las unidades al SI, ordena por instante y escribe el replay con su manifiesto y su SHA-256.

```bash
release=https://github.com/adsblol/globe_history_2026/releases/download/v2026.11.10-planes-readsb-prod-0
curl -LO "$release/v2026.11.10-planes-readsb-prod-0.tar.aa"
curl -LO "$release/v2026.11.10-planes-readsb-prod-0.tar.ab"
python3 scripts/import_history.py v2026.11.10-planes-readsb-prod-0.tar.aa \
  v2026.11.10-planes-readsb-prod-0.tar.ab --output data/replay/2026-11-10.jsonl.gz
```

El catálogo de aeropuertos, con la elevación de cada uno, se regenera desde el CSV de OurAirports:

```bash
curl -LO https://davidmegginson.github.io/ourairports-data/airports.csv
python3 scripts/build_airports.py airports.csv
```

## Fuentes y licencias

El código está bajo MIT. La base derivada de posiciones se ofrece bajo **ODbL 1.0** y contiene información de [ADSB.lol](https://adsb.lol/), obtenida de su [captura del 10/11/2026](https://github.com/adsblol/globe_history_2026/releases/tag/v2026.11.10-planes-readsb-prod-0). Se conserva el primer punto observado de cada intervalo de diez segundos, sin interpolación; se excluyen nombres de propietarios y matrículas. [Manifiesto y SHA-256](data/replay/2026-11-10.jsonl.manifest.json).

Aeropuertos: [OurAirports](https://ourairports.com/data/), datos de dominio público. Mapa: © colaboradores de OpenStreetMap, con atribución visible y uso normal de sus teselas, sin precarga masiva. Leaflet y Chart.js se distribuyen con sus licencias. [NOTICE.md](NOTICE.md).
