# Fuentes y licencias

Código original de AeroRadar: MIT, Pedro Flores, 2026.

`data/replay/2026-11-10.jsonl.gz` es una base derivada de la captura histórica pública de ADSB.lol del 10 de noviembre de 2026, disponible bajo Open Database License 1.0. La base derivada mantiene ODbL 1.0; el texto completo y la procedencia se incluyen en el mismo directorio. El manifiesto identifica transformaciones, límites y SHA-256. El GIF, las capturas y el vídeo contienen información de esa base de ADSB.lol; la base preparada usada para generarlos está disponible íntegramente en este repositorio bajo ODbL 1.0.

El catálogo de aeropuertos deriva de OurAirports, cuyos datos se publican como dominio público. Se conservan su fuente, huella y texto de licencia en `common/src/main/resources/`.

Las teselas cartográficas proceden de OpenStreetMap y conservan su atribución visible. La aplicación no las redistribuye en el repositorio ni descarga mapas completos; el navegador solicita únicamente las teselas de la vista. Las capturas conservan la atribución cartográfica.

Leaflet conserva su licencia BSD-2-Clause en `dashboard/src/main/resources/static/vendor/leaflet/LICENSE`. Chart.js conserva MIT en `vendor/Chart.js.LICENSE.md`.

El adaptador OpenSky es opcional y tiene condiciones de uso y redistribución diferentes. Ningún dato crudo, captura identificable ni credencial de OpenSky se distribuye con este proyecto. Los tests usan casos sintéticos identificados como tales; no se mezclan con la captura de ADSB.lol.
