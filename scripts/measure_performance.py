"""Muestra el ritmo y la latencia del sistema en marcha; genera docs/performance.json.

Con el compose levantado y la reproducción en curso:

    python3 scripts/measure_performance.py --output docs/performance.json \\
        --environment "Mac M2 Max 32 GB; Docker Desktop VM 8 GB; local single-broker demo"

Lee /api/snapshot cada pocos segundos. La p95 la calcula el dashboard sobre sus últimas 10.000
posiciones: va de publishedAt en el productor a la proyección e incluye la confirmación de las
transacciones de Flink.
"""

import argparse
import time

import stack

P95 = ('PublishedAt in producer to ClickHouse projection at dashboard, rolling last 10000'
       ' positions of this dashboard process. Includes Kafka transaction/checkpoint confirmation;'
       ' no claim of full-day latency percentile.')


def sample(started):
    snapshot = stack.get_json(f'{stack.DASHBOARD}/api/snapshot')
    return {
        'seconds': round(time.monotonic() - started, 3),
        'positions': snapshot['positionsReceivedThisProcess'],
        'clock': snapshot['eventClock'],
        'active_aircraft': len(snapshot['planes']),
        'airborne': snapshot['airborne'],
        'p95_last_10000_ms': snapshot['latencyP95Ms'],
        'connected': snapshot['connected'],
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--seconds', type=float, default=180)
    parser.add_argument('--interval', type=float, default=5)
    parser.add_argument('--environment', default='not described',
                        help='Máquina y recursos de Docker en los que se mide')
    parser.add_argument('--output')
    args = parser.parse_args()
    started = time.monotonic()
    samples = [sample(started)]
    while samples[-1]['seconds'] < args.seconds:
        time.sleep(args.interval)
        samples.append(sample(started))
    mean, peak = stack.rates([(s['seconds'], s['positions']) for s in samples])
    stack.write({
        'measured_at': stack.now(),
        'environment': args.environment,
        'seconds': samples[-1]['seconds'],
        'mean_events_per_second': mean,
        'peak_5_second_rate': peak,
        'last_p95_ms': samples[-1]['p95_last_10000_ms'],
        'p95_definition': P95,
        'samples': samples,
    }, args.output)


if __name__ == '__main__':
    main()
