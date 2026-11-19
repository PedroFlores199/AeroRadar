"""Prueba de extremo a extremo: productor -> Kafka -> Flink -> Kafka -> proyección -> ClickHouse -> API.

Levanta el compose entero en un proyecto aparte, reproduce un tramo acotado del día real y
comprueba lo que llega a ClickHouse y a la API contra lo que dice el propio fichero del replay.
Necesita Docker con unos 8 GB; deja el proyecto borrado al acabar salvo con --keep.

    python3 scripts/e2e.py
    python3 scripts/e2e.py --events 5000 --keep
"""

import argparse
from datetime import datetime
import os
import sys
import time

import stack


def check(results, name, passed, detail):
    results.append({'check': name, 'passed': bool(passed), 'detail': detail})
    print(('OK   ' if passed else 'FALLO') + f' {name}: {detail}', flush=True)


def wait_for_positions(expected, timeout):
    """Posiciones únicas en ClickHouse cuando llegan todas, o las que haya al agotar el tiempo."""
    deadline, stored = time.monotonic() + timeout, None
    while time.monotonic() < deadline:
        try:
            stored = stack.unique_positions()
        except OSError:
            pass
        if stored == expected:
            break
        time.sleep(3)
    return stored


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--project', default='aeroradar-e2e')
    parser.add_argument('--start', default='2026-11-10T07:30:00Z',
                        help='Instante de la fuente desde el que se reproduce')
    parser.add_argument('--events', type=int, default=20000,
                        help='Posiciones que publica el productor (unos 18 min de la mañana)')
    parser.add_argument('--speed', type=float, default=100)
    parser.add_argument('--timeout', type=int, default=900, help='Segundos máximos de espera')
    parser.add_argument('--keep', action='store_true', help='No borrar el proyecto al acabar')
    parser.add_argument('--output', help='Guardar el resumen JSON en este fichero')
    args = parser.parse_args()

    start_ms = int(datetime.fromisoformat(args.start.replace('Z', '+00:00')).timestamp() * 1000)
    expected = stack.replay_slice(start_ms, args.events)
    print(f'Se esperan {expected["events"]} posiciones de {expected["aircraft"]} aeronaves',
          flush=True)
    env = dict(os.environ, REPLAY_START=args.start, REPLAY_MAX_EVENTS=str(args.events),
               REPLAY_SPEED=str(args.speed), REPLAY_DURATION_SECONDS='0')
    results = []
    started = time.monotonic()
    try:
        stack.compose(args.project, 'up', '--build', '--detach', env=env, capture=False,
                      timeout=args.timeout)
        exit_code = stack.wait_exit(args.project, 'producer', env=env, timeout=args.timeout)
        produced = stack.producer_result(stack.compose(args.project, 'logs', '--no-log-prefix',
                                                       'producer', env=env))
        check(results, 'productor', exit_code == 0 and produced
              and produced['events'] == expected['events'],
              f'código {exit_code}, {produced and produced["events"]} posiciones publicadas')

        stored = wait_for_positions(expected['events'], args.timeout)
        totals = stack.clickhouse(
            'SELECT uniqExact(icao) AS aircraft, toUnixTimestamp64Milli(min(event_time)) AS first,'
            ' toUnixTimestamp64Milli(max(event_time)) AS last FROM aero.positions')[0]
        check(results, 'posiciones únicas en ClickHouse', stored == expected['events'],
              f'{stored} de {expected["events"]}')
        check(results, 'aeronaves y periodo', totals['aircraft'] == expected['aircraft']
              and totals['first'] == expected['first_event']
              and totals['last'] == expected['last_event'], totals)

        metrics = stack.get_json(f'{stack.DASHBOARD}/api/metrics')
        check(results, '/api/metrics', metrics['totals'][0]['positions'] == expected['events'],
              metrics['totals'][0])
        low = stack.low_airports()
        moves = [row for row in metrics['airports'] if row['airport'] in low]
        check(results, 'movimientos en aeropuertos a nivel del mar', moves,
              moves[:5] or 'ninguno: la regla de despegues y aterrizajes no ve la costa')
        check(results, 'señales', isinstance(metrics['alerts'], list), metrics['alerts'])

        snapshot = stack.get_json(f'{stack.DASHBOARD}/api/snapshot')
        check(results, '/api/snapshot', snapshot['connected']
              and snapshot['eventClock'] == expected['last_event'],
              f'conectado={snapshot["connected"]}, reloj={snapshot["eventClock"]},'
              f' {len(snapshot["planes"])} aeronaves visibles')
        icao = snapshot['planes'][0]['position']['icao'] if snapshot['planes'] else None
        track = stack.get_json(f'{stack.DASHBOARD}/api/track/{icao}') if icao else []
        check(results, '/api/track', len(track) > 0, f'{icao}: {len(track)} puntos')

        job = stack.flink_job()
        counts = stack.checkpoints(job['jid'])['counts'] if job else {}
        check(results, 'Flink',
              job and job['state'] == 'RUNNING' and counts.get('completed', 0) > 0,
              f'{job and job["state"]}, checkpoints {counts}')
    except Exception as exception:
        # El resumen tiene que salir aunque falle un paso, con el motivo.
        check(results, 'ejecución', False, f'{type(exception).__name__}: {exception}')
    finally:
        if not all(result['passed'] for result in results):
            try:
                stack.compose(args.project, 'logs', '--tail', '60', env=env, capture=False)
            except (RuntimeError, OSError):
                pass
        if not args.keep:
            try:
                stack.compose(args.project, 'down', '--volumes', env=env, capture=False)
            except (RuntimeError, OSError) as exception:
                print(f'No se ha podido borrar el proyecto {args.project}: {exception}')
    summary = {'tested_at': stack.now(), 'start': args.start, 'events': args.events,
               'speed': args.speed, 'seconds': round(time.monotonic() - started, 1),
               'passed': bool(results) and all(r['passed'] for r in results), 'checks': results}
    stack.write(summary, args.output)
    sys.exit(0 if summary['passed'] else 1)


if __name__ == '__main__':
    main()
