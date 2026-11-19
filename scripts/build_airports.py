"""Genera el catálogo de aeropuertos a partir del CSV público de OurAirports.

Uso:
    python3 scripts/build_airports.py airports.csv --retrieved 2026-11-19

Escribe common/src/main/resources/airports.json y airports-source.json.
"""

import argparse
import csv
from datetime import date
from hashlib import sha256
import json
from pathlib import Path

CSV_URL = 'https://davidmegginson.github.io/ourairports-data/airports.csv'
RESOURCES = Path(__file__).resolve().parents[1] / 'common' / 'src' / 'main' / 'resources'
TYPES = {'large_airport', 'medium_airport'}
COUNTRIES = {'ES', 'PT'}
FEET = 0.3048


def select(rows):
    """Aeropuertos grandes y medianos de España y Portugal dentro del área del replay."""
    airports = []
    for row in rows:
        if row['type'] not in TYPES or row['iso_country'] not in COUNTRIES:
            continue
        latitude, longitude = float(row['latitude_deg']), float(row['longitude_deg'])
        if not (35 <= latitude <= 44 and -10 <= longitude <= 5):
            continue
        if not row['elevation_ft']:
            raise ValueError(f'{row["ident"]} no tiene elevación en OurAirports')
        airports.append({
            'code': row['iata_code'] or row['ident'],
            'name': row['name'],
            'latitude': latitude,
            'longitude': longitude,
            # La altitud ADS-B es barométrica, sobre el nivel del mar: sin la elevación
            # del aeropuerto no se puede saber a qué altura sobre la pista va un avión.
            'elevationM': round(float(row['elevation_ft']) * FEET, 1),
        })
    return airports


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('csv', type=Path, help='airports.csv descargado de ' + CSV_URL)
    parser.add_argument('--retrieved', default=date.today().isoformat())
    parser.add_argument('--output', type=Path, default=RESOURCES)
    args = parser.parse_args()
    with args.csv.open(encoding='utf-8', newline='') as source:
        airports = select(csv.DictReader(source))
    if not airports:
        raise ValueError('El CSV no contiene aeropuertos en el área')
    manifest = {
        'url': 'https://ourairports.com/data/',
        'csv_url': CSV_URL,
        'source_sha256': sha256(args.csv.read_bytes()).hexdigest(),
        'retrieved': args.retrieved,
        'selected': len(airports),
        'selection': 'Large/medium airports in ES/PT within 35..44N, -10..5E; proximity is not'
        ' origin or destination.',
        'fields': 'code = IATA code, or OurAirports ident when missing; elevationM ='
        ' elevation_ft x 0.3048, rounded to 0.1 m.',
        'license': 'Public domain per OurAirports data page',
    }
    args.output.mkdir(parents=True, exist_ok=True)
    for name, value in (('airports.json', airports), ('airports-source.json', manifest)):
        (args.output / name).write_text(json.dumps(value, indent=2, ensure_ascii=False),
                                        encoding='utf-8')
    print(f'{len(airports)} aeropuertos')


if __name__ == '__main__':
    main()
