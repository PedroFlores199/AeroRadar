# Validación de AeroRadar

## Día completo, sin datos ficticios

La reproducción del 10/11/2026 terminó con código cero después de 8.639,994 segundos a 10×. Publicó 1.386.938 posiciones. La consulta final `FINAL` de ClickHouse devuelve 1.386.938 posiciones y 2.758 aeronaves: coinciden con el manifiesto de origen. [Resultado](full-day.json). Se regenera arrancando el día entero con `docker compose up --build` y ejecutando `python3 scripts/measure_full_day.py --output docs/full-day.json`, que espera al productor y a que ClickHouse tenga todas las posiciones.

Se observaron 3.577 coincidencias de descenso, 112 de giro y 4.559 huecos de cobertura. Estas tres cifras son de la versión anterior a medir la altura sobre cada aeropuerto: desde entonces «en vuelo» ya no exige 300 m sobre el nivel del mar y no se avisa un hueco al perder un avión bajo junto a un aeropuerto, así que hay que repetir la medida con `scripts/measure_full_day.py`, que además resume los despegues y aterrizajes por aeropuerto. Son reglas sobre observaciones, no incidentes confirmados ni un recuento de vuelos. No se añadió ningún código de emergencia para la demostración. Las ventanas analíticas muestran minutos cerrados: sin un nuevo avance de la marca de agua, el último minuto abierto de la captura no se cierra artificialmente.

## Pruebas de código

`mvn verify`, Java 21: 40 pruebas pasan.

- Ocho del módulo común: contrato Avro, framing de Schema Registry, evolución del esquema, datos nulos, geometría, elevación de cada aeropuerto del catálogo y regla «en vuelo» sin umbral sobre el nivel del mar.
- Tres del productor de reproducción: reloj original, inicio, duración exclusiva, límite, fin sin bucle, datos desordenados y espera submilisegundo.
- Una del parser OpenSky: instante de posición, coordenadas ausentes, límites geográficos, campos nulos y códigos.
- Nueve con el test harness de Flink: rumbo y círculos, estado y distancia tras restaurar checkpoint, huecos, repeticiones, códigos especiales, un despegue y un aterrizaje reales de El Prat tomados del replay, altura sobre la elevación de cada aeropuerto, rodaje y marcas de tierra erróneas, y aviones perdidos a poca altura junto a un aeropuerto.
- Una que recorre el día real entero del replay con `Trajectory` y el test harness, sin Kafka: 1.051 despegues y 1.465 aterrizajes observados en 16 aeropuertos (Madrid 246/471, Barcelona 282/354, Lisboa 245/257, Málaga 80/132, Valencia 85/88, Bilbao 58/59, Oporto 15/54). La misma prueba sobre el código anterior da 259 y 494 en 7 aeropuertos, casi todos en Madrid, y ninguno en Barcelona. En Madrid salen menos despegues que aterrizajes porque muchos aviones pasan de tierra a «en vuelo» todavía por debajo de 30 m/s, y la regla compara solo dos puntos seguidos; recordar el último punto en tierra lo corregiría. Son cifras de esa clase aislada, no del sistema en marcha: la medida con el compose entero sigue pendiente.
- Dos ejecuciones reales de Flink local: secuencias consecutivas de descenso con CEP y ventanas de un minuto por zona.
- Dos sobre el job: todos los nodos del grafo tienen `uid` y la caducidad de las transacciones coincide con el máximo del broker en `compose.yaml`.
- Catorce del dashboard: no retroceder posiciones por reentrega, edad medida con el reloj de evento, señales deduplicadas por clave, filas que coinciden con las columnas de `clickhouse/init.sql`, fechas, parámetros de consulta, errores de ClickHouse y un lote proyectado contra un ClickHouse y un Schema Registry simulados, y el día y el final del replay leídos de su manifiesto.

`python3 -m unittest discover -s scripts/tests -t scripts`: 12 pruebas del catálogo de aeropuertos, de la importación del histórico y de las utilidades de medida.

`python3 scripts/e2e.py` es la prueba de extremo a extremo con el compose entero; se describe en el README.

Los casos de emergencia de los tests son sintéticos y están separados de la captura pública real. No se usan para el GIF, las medidas ni el vídeo.

## Reinicios reales

Se reinició el contenedor TaskManager mientras el productor seguía publicando. Flink restauró el checkpoint 1355, retomó el reloj y volvió a avanzar en 9,06 segundos. [Registro de observaciones](recovery.json). Se repite con `python3 scripts/measure_recovery.py taskmanager --output docs/recovery.json` mientras la reproducción está en marcha.

Al concluir el día se recreó JobManager. El script de arranque encontró el último checkpoint retenido, lo restauró mediante `--fromSavepoint` y el trabajo volvió a RUNNING con estado persistido. El total único del almacén permaneció en 1.386.938. [Resultado](jobmanager-recovery.json). Se repite con `python3 scripts/measure_recovery.py jobmanager --output docs/jobmanager-recovery.json`. Los identificadores de trabajo cambian; los de los operadores permanecen estables.

Las salidas de Flink hacia Kafka son transaccionales y se consumen como `read_committed`. La proyección confirma offsets después de insertar y puede repetir una inserción si se interrumpe entre ambos pasos. Las claves de `ReplacingMergeTree` y las consultas `FINAL` evitan duplicar los resultados visibles. Esto no equivale a una garantía global de exactamente una vez para cualquier consumidor.

## Rendimiento observado

La muestra dura 180,891 segundos: media de 263,78 eventos/s y mayor tasa de cinco segundos de 327,62. Al terminar, la p95 de las últimas 10.000 posiciones era 2.008 ms. [Todas las muestras](performance.json). Se repite durante una reproducción con `python3 scripts/measure_performance.py --output docs/performance.json --environment "…"`, que lee `/api/snapshot` cada cinco segundos.

Mac M2 Max con 32 GB y Docker Desktop con una máquina virtual de 8 GB. Otros servicios del portfolio y una construcción de imagen compartían el equipo. La medida va de `publishedAt` en el productor a la proyección y contempla la confirmación de transacciones. Es una observación de carga real, no una prueba de saturación ni un objetivo de producción. El arranque y los reinicios pueden elevar la latencia temporalmente.

## Adaptador OpenSky

La clase Java realizó una consulta anónima real el 17/11/2026: 385 posiciones válidas en el área, en 0,703 segundos. Se conserva únicamente ese recuento, sin posiciones, identificadores ni capturas redistribuidas. [Resultado agregado](opensky-smoke.json).

OAuth permanece disponible mediante variables de entorno, pero no se han publicado claves ni se afirma haber probado credenciales de una cuenta. El control de cuota espera ante una respuesta 429 y reintenta errores temporales. El modo predeterminado de Docker utiliza exclusivamente la captura abierta ADSB.lol.

## Capturas y límites

El vídeo contiene capturas reales del navegador codificadas con sus intervalos de reloj, sin generar aeronaves ni interpolar movimientos. Dura 120 segundos. [Metadatos de captura](video-capture.json). El mapa mantiene la atribución de OpenStreetMap y las imágenes proceden únicamente de ADSB.lol.

El catálogo geográfico es una selección de aeropuertos españoles y portugueses, no una base mundial ni una fuente de rutas. Las transiciones cercanas son movimientos observados, no horarios oficiales. El sistema no calcula retrasos ni determina emergencias operativas. La instalación usa un broker y no proporciona alta disponibilidad.
