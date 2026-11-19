import argparse
from datetime import datetime, timezone
import gzip
from hashlib import sha256
import io
import json
import math
from pathlib import Path
import tarfile
import time


class Parts(io.RawIOBase):
    def __init__(self, paths):
        self.paths = iter(paths)
        self.current = None

    def read(self, size=-1):
        if size < 0:
            raise ValueError('Se requiere lectura acotada')
        result = []
        while size:
            if self.current is None:
                try:
                    self.current = next(self.paths).open('rb')
                except StopIteration:
                    break
            chunk = self.current.read(size)
            if chunk:
                result.append(chunk)
                size -= len(chunk)
            else:
                self.current.close()
                self.current = None
        return b''.join(result)

    def close(self):
        if self.current is not None:
            self.current.close()
            self.current = None
        super().close()


def number(value, multiplier=1.):
    if not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return round(value * multiplier, 4)


def convert(document, interval):
    icao = str(document.get('icao', '')).lower()
    if len(icao) != 6 or any(c not in '0123456789abcdef' for c in icao):
        return []
    base = document['timestamp']
    callsign = None
    squawk = None
    last_squawk = -1e20
    last_bucket = None
    events = []
    for point in document.get('trace', []):
        if len(point) < 9:
            continue
        timestamp = base + point[0]
        data = point[8] or {}
        if data.get('flight'):
            callsign = str(data['flight']).strip()[:16]
        if 'squawk' in data:
            squawk = str(data['squawk'])[:4]
            last_squawk = timestamp
        latitude, longitude = point[1:3]
        if not isinstance(latitude, (int, float)) or not isinstance(longitude, (int, float)):
            continue
        if not 35 <= latitude <= 44 or not -10 <= longitude <= 5:
            continue
        bucket = int(timestamp // interval)
        if bucket == last_bucket:
            continue
        last_bucket = bucket
        events.append({'icao':icao,'callsign':callsign,'latitude':round(latitude,6),'longitude':round(longitude,6),'altitudeM':number(point[3],.3048),'velocityMps':number(point[4],.514444),'trackDeg':number(point[5]),'verticalRateMps':number(point[7],.00508),'onGround':point[3]=='ground','squawk':squawk if timestamp-last_squawk<60 else None,'eventTime':round(timestamp*1000),'source':'adsb.lol historical / ODbL-1.0'})
    return events


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('parts', nargs='+', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--interval', type=int, default=10)
    args = parser.parse_args()
    if not 5 <= args.interval <= 60:
        raise ValueError('Intervalo permitido: entre 5 y 60 segundos')
    started = time.perf_counter()
    events, seen, files = [], set(), 0
    with Parts(args.parts) as parts, tarfile.open(fileobj=parts, mode='r|') as archive:
        for member in archive:
            if not member.isfile() or '/trace_full_' not in member.name or member.size > 20_000_000:
                continue
            raw = archive.extractfile(member).read()
            if raw.startswith(b'\x1f\x8b'):
                raw = gzip.decompress(raw)
            document = json.loads(raw)
            files += 1
            for event in convert(document, args.interval):
                key = (event['icao'], event['eventTime'] // (args.interval*1000))
                if key not in seen:
                    seen.add(key)
                    events.append(event)
    events.sort(key=lambda e: (e['eventTime'], e['icao']))
    if not events:
        raise ValueError('El archivo no contiene observaciones en el ámbito seleccionado')
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with gzip.GzipFile(filename=str(args.output), mode='wb', mtime=0) as output:
        for event in events:
            output.write((json.dumps(event, separators=(',',':'))+'\n').encode())
    manifest = {'source':'https://github.com/adsblol/globe_history_2026/releases/tag/v2026.11.10-planes-readsb-prod-0','source_day':'2026-11-10','license':'ODbL-1.0','bounds':{'south':35,'north':44,'west':-10,'east':5},'sampling_seconds':args.interval,'method':'First observed point in each interval; no interpolation. Sparse callsign metadata is carried within each aircraft trace; squawk expires after 60 seconds. Owner names and registrations are excluded.','source_trace_files':files,'rows':len(events),'aircraft':len({e['icao'] for e in events}),'first_event':datetime.fromtimestamp(events[0]['eventTime']/1000,timezone.utc).isoformat(),'last_event':datetime.fromtimestamp(events[-1]['eventTime']/1000,timezone.utc).isoformat(),'sha256':sha256(args.output.read_bytes()).hexdigest(),'seconds':round(time.perf_counter()-started,2)}
    args.output.with_suffix('.manifest.json').write_text(json.dumps(manifest, indent=2))
    print(json.dumps(manifest, indent=2))


if __name__ == '__main__':
    main()
