"""Reinicia una pieza de Flink y mide cómo se recupera; genera docs/recovery.json y
docs/jobmanager-recovery.json.

Con el compose levantado (proyecto por defecto: el nombre de la carpeta, «aeroradar»):

    python3 scripts/measure_recovery.py taskmanager --output docs/recovery.json
    python3 scripts/measure_recovery.py jobmanager --output docs/jobmanager-recovery.json

taskmanager: reinicia el contenedor mientras el productor publica y mide cuánto tarda el job en
volver a RUNNING y en avanzar el reloj de la fuente desde el último checkpoint.
jobmanager: recrea el contenedor; el script de arranque debe restaurar el último checkpoint
retenido sin intervención, y el total de posiciones únicas no debe cambiar.
"""

import argparse
import time

import stack


def clock():
    return stack.get_json(f'{stack.DASHBOARD}/api/snapshot')['eventClock']


def taskmanager(project, timeout):
    job = stack.flink_job()
    before = stack.checkpoints(job['jid'])
    before_clock = clock()
    started = time.monotonic()
    stack.compose(project, 'restart', 'taskmanager')
    observations = []
    while time.monotonic() - started < timeout:
        state = stack.get_json(f'{stack.FLINK}/jobs/{job["jid"]}')['state']
        counts = stack.checkpoints(job['jid'])['counts']
        observations.append({'seconds': round(time.monotonic() - started, 2), 'state': state,
                             'restored': counts['restored'], 'clock': clock()})
        if state == 'RUNNING' and observations[-1]['clock'] > before_clock:
            break
        time.sleep(2)
    after = stack.checkpoints(job['jid'])
    last = observations[-1]
    passed = last['state'] == 'RUNNING' and last['clock'] > before_clock and \
        after['counts']['restored'] > before['counts']['restored']
    return {
        'job_id': job['jid'],
        'before': {'checkpoint': before['latest']['completed'], 'counts': before['counts'],
                   'clock': before_clock},
        'observations': observations,
        'after': {'checkpoint': after['latest']['completed'], 'restored': after['latest']['restored'],
                  'counts': after['counts'], 'clock': last['clock']},
        'seconds': last['seconds'],
        'passed': passed,
    }


def jobmanager(project, timeout):
    before_job = stack.flink_job()
    before_checkpoint = stack.checkpoints(before_job['jid'])['latest']['completed']['id']
    positions_before = stack.unique_positions()
    stack.compose(project, 'up', '--detach', '--force-recreate', '--no-deps', 'jobmanager')
    def new_job():
        job = stack.flink_job()
        return job if job and job['jid'] != before_job['jid'] and job['state'] == 'RUNNING' else None

    after_job = stack.wait_until(new_job, timeout, what='al job restaurado')
    restored = stack.wait_until(lambda: stack.checkpoints(after_job['jid'])['latest']['restored'],
                                timeout, what='al checkpoint restaurado')
    completed = stack.wait_until(lambda: stack.checkpoints(after_job['jid'])['latest']['completed'],
                                 timeout, what='a un checkpoint nuevo')
    time.sleep(10)
    positions_after = stack.unique_positions()
    automatic = restored is not None and restored['id'] >= before_checkpoint
    return {
        'before_job_id': before_job['jid'],
        'after_job_id': after_job['jid'],
        'before_checkpoint': before_checkpoint,
        'restored': {key: restored[key] for key in
                     ('id', 'restore_timestamp', 'is_savepoint', 'external_path')},
        'after_state': stack.flink_job()['state'],
        'state_size_bytes': completed['state_size'],
        'unique_positions_before': positions_before,
        'unique_positions_after': positions_after,
        'automatic_restore': automatic,
        'passed': automatic and positions_after >= positions_before,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('component', choices=['taskmanager', 'jobmanager'])
    parser.add_argument('--project', default='aeroradar')
    parser.add_argument('--timeout', type=int, default=180)
    parser.add_argument('--output')
    args = parser.parse_args()
    measure = taskmanager if args.component == 'taskmanager' else jobmanager
    stack.write(measure(args.project, args.timeout), args.output)


if __name__ == '__main__':
    main()
