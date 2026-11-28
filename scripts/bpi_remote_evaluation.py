"""Evaluate ready BPI PNML models on an allocated node, following new models."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import signal
import socket
import sys
import threading
import traceback
from time import perf_counter

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bpi_pipeline as b

DISCOVERY_OUT = b.OUT
b.OUT = DISCOVERY_OUT / 'parallel_results'
OUT = b.OUT



def order_models(models, order):
    if order == 'original':
        return models
    def priority(row):
        miner = row['miner']
        if miner in ('inductive', 'heuristics'):
            return (0, -float(row['threshold']), 0 if miner == 'inductive' else 1)
        parameter = row.get('threshold')
        return (1, {'alpha': 0, 'ilp': 1, 'split': 2}.get(miner, 3),
                float(parameter) if parameter is not None and parameter == parameter else 0.)
    return sorted(models, key=priority)

def run(method, metric_only=None, order='original'):
    global OUT
    selected_metrics = [metric_only] if metric_only else ['fitness', 'precision']
    if metric_only:
        OUT = DISCOVERY_OUT / 'parallel_results' / f'alignment_{metric_only}'
        b.OUT = OUT
    signal.signal(signal.SIGHUP, signal.SIG_IGN)
    OUT.mkdir(parents=True, exist_ok=True)
    lock = (OUT / f'{method}.lock').open('a')
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print(f'Another {method} worker holds the lock.', flush=True)
        return
    directory = OUT / ('evaluation' if method == 'token' else 'evaluation/alignment')
    directory.mkdir(parents=True, exist_ok=True)
    checkpoint_dir = OUT / 'checkpoints'
    checkpoint_dir.mkdir(exist_ok=True)
    state_path = OUT / f'{method}_status.json'
    state = dict(status='running', method=method, metric_only=metric_only, order=order, pid=os.getpid(), host=socket.gethostname(),
        slurm_job_id=os.environ.get('SLURM_JOB_ID'), started_at=b.now(), total_models=28,
        completed_models=0, phase='read_log', model=None, metric=None)
    state_lock = threading.Lock()
    stop = threading.Event()
    def progress(message=None, **extra):
        with state_lock:
            state.update(extra, updated_at=b.now())
            b.atomic_json(state_path, state)
        if message: print(f'[{b.now()}] {message}', flush=True)
    def heartbeat():
        while not stop.wait(30): progress()
    progress(f'{method} remote worker starting')
    threading.Thread(target=heartbeat, daemon=True).start()
    rows = {}
    def save():
        if not rows: return
        table = pd.DataFrame(rows.values())
        stem = 'evaluation' if method == 'token' else 'alignment'
        b.write_csv(table, directory / f'{stem}_details.csv')
        b.write_csv(table[b.SUMMARY_COLUMNS], directory / f'{stem}_summary.csv')
        progress(completed_models=sum(all(r[f'{m}_status'] != 'pending' for m in selected_metrics) for r in rows.values()),
            fitness_ok=sum(r['fitness_status'] == 'ok' for r in rows.values()),
            precision_ok=sum(r['precision_status'] == 'ok' for r in rows.values()))
    try:
        import pandas as pd
        import pm4py
        from pm4py.objects.petri_net.utils import check_soundness
        log = pm4py.read_xes(str(b.LOG_PATH), show_progress_bar=False)
        event_log = pm4py.convert_to_event_log(log, case_id_key='case:concept:name')
        case_ids = [trace.attributes['concept:name'] for trace in event_log]
        assert len(case_ids) == len(set(case_ids)) == 13087
        progress(f'Loaded all {len(log)} events and {len(event_log)} cases', cases=len(event_log), events=len(log),
            phase='evaluate', pm4py_version=pm4py.__version__)
        while True:
            summary_path = DISCOVERY_OUT / 'model_summary.csv'
            ready = pd.read_csv(summary_path).to_dict('records') if summary_path.exists() else []
            ready = order_models(ready, order)
            b.atomic_json(OUT / 'evaluation_order.json', [row['model'] for row in ready])
            for discovered in ready:
                name, miner = discovered['model'], discovered['miner']
                parameter = None if pd.isna(discovered['threshold']) else float(discovered['threshold'])
                if name in rows: continue
                checkpoint_path = checkpoint_dir / f'{name}.{method}.json'
                legacy_path = DISCOVERY_OUT / 'parallel_results/checkpoints' / f'{name}.alignment.json'
                if checkpoint_path.exists():
                    row = json.loads(checkpoint_path.read_text())
                elif metric_only and legacy_path.exists():
                    row = json.loads(legacy_path.read_text())
                else:
                    row = dict(model=name, miner=miner, threshold=parameter, method=method,
                        fitness=None, precision=None, fitness_runtime=None, precision_runtime=None,
                        fitness_status='pending', precision_status='pending', fitness_error='', precision_error='',
                        traces=len(event_log), discovery_seconds=discovered['discovery_seconds'])
                if metric_only == 'fitness' and row['fitness_status'] == 'ok':
                    target = directory / 'trace_fitness' / f'{name}_trace_fitness.csv'
                    legacy_trace = DISCOVERY_OUT / 'parallel_results/evaluation/alignment/trace_fitness' / target.name
                    if not target.exists() and legacy_trace.exists():
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.symlink_to(legacy_trace)
                rows[name] = row
                progress(f'Evaluating {name}', phase='evaluate', model=name, ready_models=len(ready))
                net, im, fm = pm4py.read_pnml(str(b.ROOT / discovered['pnml_file']))
                if method == 'alignment' and 'easy_sound' not in row:
                    progress(f'Checking alignment applicability: {name}', metric='soundness_precheck')
                    started = perf_counter()
                    try:
                        row.update(easy_sound=bool(check_soundness.check_easy_soundness_net_in_fin_marking(net, im, fm)))
                        if not row['easy_sound']:
                            row.update(fitness_status='not_applicable', precision_status='not_applicable',
                                fitness_error='PM4Py easy-soundness check failed', precision_error='PM4Py easy-soundness check failed')
                    except Exception as error:
                        row.update(easy_sound=None, fitness_status='error', precision_status='error',
                            fitness_error=f'Precheck {type(error).__name__}: {error}', precision_error=f'Precheck {type(error).__name__}: {error}')
                    row['precheck_runtime'] = perf_counter() - started
                    b.atomic_json(checkpoint_path, b.clean_json(row))
                for metric in selected_metrics:
                    trace_path = directory / 'trace_fitness' / f'{name}_trace_fitness.csv'
                    if row[metric+'_status'] == 'not_applicable': continue
                    if row[metric+'_status'] == 'ok' and (metric != 'fitness' or trace_path.exists()): continue
                    if row.get('easy_sound', True) is None: continue
                    progress(f'Computing {method} {metric}: {name}', metric=metric)
                    save()
                    started = perf_counter()
                    try:
                        if method == 'token': result = b.token_metric(event_log, log, net, im, fm, miner, parameter, metric)
                        else: result = b.alignment_metric(event_log, net, im, fm, miner, parameter, metric)
                        assert 0 <= result[metric] <= 1
                        row.update(result)
                    except Exception as error:
                        row.update({metric:None, metric+'_status':'error', metric+'_error':f'{type(error).__name__}: {error}',
                            metric+'_runtime':perf_counter()-started})
                        traceback.print_exc()
                    b.atomic_json(checkpoint_path,b.clean_json(row))
                    progress(f"{name} {metric}: {row[metric+'_status']}, value={row[metric]}, runtime={row[metric+'_runtime']}")
                    save()
                if all(row[m+'_runtime'] is not None for m in ['fitness','precision']):
                    row['discovery_and_evaluation_seconds'] = row['discovery_seconds'] + row['fitness_runtime'] + row['precision_runtime']
                b.atomic_json(checkpoint_path,b.clean_json(row))
                save()
            discovery_state = json.loads((DISCOVERY_OUT / 'job_status.json').read_text())
            discovery_finished = discovery_state.get('phase') in ('token','alignment','finished','discovery_complete') or discovery_state.get('status') in ('failed','complete','complete_with_errors','discovery_complete_evaluation_delegated')
            if len(rows) == 28 or discovery_finished:
                break
            progress(f'Waiting for remaining models: {len(rows)}/28 evaluated',phase='waiting_for_models',model=None,metric=None)
            stop.wait(30)
        paths = [] if metric_only == 'precision' else [directory / 'trace_fitness' / f"{r['model']}_trace_fitness.csv" for r in rows.values() if r['fitness_status']=='ok']
        if paths:
            tables = [pd.read_csv(p,dtype={'case_id':str},keep_default_na=False) for p in paths]
            for traces in tables: assert traces['case_id'].tolist()==case_ids
            b.write_csv(pd.concat(tables,ignore_index=True),directory/'trace_fitness_all.csv')
        errors = [dict(model=r['model'],metric=m,error=r[m+'_error']) for r in rows.values() for m in selected_metrics if r[m+'_status']=='error']
        b.atomic_json(OUT/f'{method}_errors.json',errors)
        progress('Remote evaluation finished', status='complete_with_errors' if errors or len(rows)!=28 else 'complete',
            phase='finished',model=None,metric=None,errors=len(errors),ready_models=len(rows))
    except BaseException as error:
        progress(f'Worker failed: {error}',status='failed',error=f'{type(error).__name__}: {error}')
        traceback.print_exc()
        raise
    finally:
        stop.set()


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('method',choices=['token','alignment'])
    parser.add_argument('--metric', choices=['fitness', 'precision'])
    parser.add_argument('--order', choices=['original', 'descending-interleaved'], default='original')
    args = parser.parse_args()
    if args.metric and args.method != 'alignment': parser.error('--metric requires alignment')
    run(args.method, args.metric, args.order)
