"""Espera a que termine la reproducción del día completo y resume el resultado; genera
docs/full-day.json.

Tras arrancar el día entero con `docker compose up --build` (sin REPLAY_START ni límites):

    python3 scripts/measure_full_day.py --output docs/full-day.json

A 10x el día dura unas 2 h 24 min. El script espera al productor, a que ClickHouse tenga todas las
posiciones publicadas y resume posiciones, aeronaves, señales y movimientos por aeropuerto.
"""

import argparse
import json

import stack


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--project', default='aeroradar')
    parser.add_argument('--speed', type=float, default=10)
    parser.add_argument('--timeout', type=int, default=4 * 3600)
    parser.add_argument('--output')
    args = parser.parse_args()
    manifest = json.loads(stack.REPLAY.with_suffix('.manifest.json').read_text(encoding='utf-8'))
    exit_code = stack.wait_exit(args.project, 'producer', timeout=args.timeout)
    produced = stack.producer_result(stack.compose(args.project, 'logs', '--no-log-prefix',
                                                   'producer'))
    if produced is None:
        raise SystemExit(f'El productor terminó con {exit_code} sin publicar su resumen')

    def complete():
        count = stack.unique_positions()
        return count if count == produced['events'] else None

    stored = stack.wait_until(complete, timeout=1800, interval=5,
                              what='a que ClickHouse tenga todas las posiciones')
    totals = stack.get_json(f'{stack.DASHBOARD}/api/metrics')
    sha = stack.file_sha256()
    stack.write({
        'producer_events': produced['events'],
        'producer_wall_seconds': produced['seconds'],
        'source_first_event': produced['firstEvent'],
        'source_last_event': produced['lastEvent'],
        'clickhouse_totals': totals['totals'][0],
        'patterns': totals['alerts'],
        'airports': totals['airports'],
        'producer_exit_code': exit_code,
        'unique_positions_match': stored == produced['events'],
        'dataset_sha256': sha,
        'dataset_matches_manifest': sha == manifest['sha256'],
        'mean_source_events_per_second': round(produced['events'] / produced['seconds'], 3),
        'replay_speed': args.speed,
        'bounded_replay_completed': exit_code == 0 and produced['events'] == manifest['rows'],
    }, args.output)


if __name__ == '__main__':
    main()
