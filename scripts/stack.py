"""Acceso al sistema levantado con Docker Compose: dashboard, ClickHouse, Flink y el replay.

Solo usa la biblioteca estándar. Los puertos son los que publica compose.yaml en 127.0.0.1.
"""

from datetime import datetime, timezone
import gzip
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import time
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
REPLAY = ROOT / 'data' / 'replay' / '2026-11-10.jsonl.gz'
AIRPORTS = ROOT / 'common' / 'src' / 'main' / 'resources' / 'airports.json'
DASHBOARD = 'http://127.0.0.1:5103'
FLINK = 'http://127.0.0.1:58082'
CLICKHOUSE = 'http://127.0.0.1:58123'
CLICKHOUSE_USER = 'radar'
CLICKHOUSE_PASSWORD = 'local-radar-demo'


def get_json(url, timeout=10):
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return json.load(response)


def clickhouse(sql):
    """Filas de una consulta de solo lectura, como diccionarios."""
    query = urllib.parse.urlencode({'query': sql + ' FORMAT JSONEachRow',
                                    'output_format_json_quote_64bit_integers': '0'})
    request = urllib.request.Request(f'{CLICKHOUSE}/?{query}', data=b'', method='POST', headers={
        'X-ClickHouse-User': CLICKHOUSE_USER, 'X-ClickHouse-Key': CLICKHOUSE_PASSWORD})
    with urllib.request.urlopen(request, timeout=30) as response:
        return [json.loads(line) for line in response.read().decode().splitlines() if line.strip()]


def unique_positions():
    return clickhouse('SELECT count() AS n FROM aero.positions FINAL')[0]['n']


def compose(project, *args, env=None, timeout=None, capture=True):
    command = ['docker', 'compose', '--project-name', project, *args]
    result = subprocess.run(command, cwd=ROOT, env=env, timeout=timeout, text=True,
                            capture_output=capture)
    if result.returncode != 0:
        raise RuntimeError(f'{" ".join(command)} terminó con {result.returncode}: '
                           f'{(result.stderr or "").strip()[-500:]}')
    return result.stdout if capture else ''


def wait_exit(project, service, env=None, timeout=None):
    """Espera a que termine un servicio del compose y devuelve su código de salida."""
    command = ['docker', 'compose', '--project-name', project, 'wait', service]
    result = subprocess.run(command, cwd=ROOT, env=env, timeout=timeout, text=True,
                            capture_output=True)
    lines = result.stdout.strip().splitlines()
    if lines and lines[-1].strip().lstrip('-').isdigit():
        return int(lines[-1])
    return result.returncode


def producer_result(logs):
    """Resumen que imprime el productor al acabar el replay: {"events": ..., "seconds": ...}."""
    for line in reversed(logs.splitlines()):
        line = line.strip()
        if line.startswith('{"events"'):
            return json.loads(line)
    return None


def wait_until(check, timeout, interval=2, what='la condición'):
    """Repite check() hasta que devuelva algo verdadero; lo devuelve o falla al agotar el tiempo."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            value = check()
            if value:
                return value
        except (OSError, ValueError, KeyError):
            # Mientras una pieza arranca, su API puede no responder o devolver algo incompleto.
            pass
        if time.monotonic() > deadline:
            raise TimeoutError(f'Tiempo agotado esperando {what}')
        time.sleep(interval)


def rates(samples):
    """Media y mayor ritmo entre muestras consecutivas de (segundos, posiciones recibidas)."""
    if len(samples) < 2:
        return 0.0, 0.0
    (first_time, first), (last_time, last) = samples[0], samples[-1]
    mean = (last - first) / (last_time - first_time)
    peak = max((b - a) / (tb - ta) for (ta, a), (tb, b) in zip(samples, samples[1:]) if tb > ta)
    return round(mean, 2), round(peak, 2)


def replay_slice(start_ms=0, limit=0, path=REPLAY):
    """Lo que publicará el productor con REPLAY_START y REPLAY_MAX_EVENTS: mismas reglas que Replay."""
    count, aircraft, first, last = 0, set(), None, None
    with gzip.open(path, 'rt', encoding='utf-8') as source:
        for line in source:
            event = json.loads(line)
            if event['eventTime'] < start_ms:
                continue
            count += 1
            aircraft.add(event['icao'])
            first = event['eventTime'] if first is None else first
            last = event['eventTime']
            if limit and count >= limit:
                break
    return {'events': count, 'aircraft': len(aircraft), 'first_event': first, 'last_event': last}


def low_airports(max_elevation_m=100):
    """Códigos del catálogo a menos de max_elevation_m sobre el nivel del mar."""
    airports = json.loads(AIRPORTS.read_text(encoding='utf-8'))
    return {airport['code'] for airport in airports if airport['elevationM'] < max_elevation_m}


def flink_job():
    """El job de AeroRadar en el JobManager, o None si no hay ninguno."""
    jobs = get_json(f'{FLINK}/jobs/overview')['jobs']
    jobs = [job for job in jobs if job['name'].startswith('AeroRadar')]
    return max(jobs, key=lambda job: job['start-time']) if jobs else None


def checkpoints(job_id):
    return get_json(f'{FLINK}/jobs/{job_id}/checkpoints')


def file_sha256(path=REPLAY):
    return sha256(Path(path).read_bytes()).hexdigest()


def now():
    return datetime.now(timezone.utc).isoformat()


def write(result, output):
    text = json.dumps(result, indent=2, ensure_ascii=False)
    print(text)
    if output:
        Path(output).write_text(text + '\n', encoding='utf-8')
