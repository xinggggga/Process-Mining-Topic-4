"""Full-log BPI 2012 discovery/evaluation, matching sepsis.ipynb parameters.

Run using launch_background(); checkpoints are committed after each metric.
"""
import argparse
import fcntl
import json
import math
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import threading
import traceback
from datetime import datetime, timezone
from time import perf_counter

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'process_models_BPI'
LOG_PATH = ROOT / 'datasets/BPI Challenge 2012_1_all/BPI_Challenge_2012.xes'
CONFIGS = ([(m, i / 10) for m in ('inductive', 'heuristics') for i in range(11)]
           + [('alpha', None)] + [('ilp', a) for a in (.25, .5, .75, 1.)] + [('split', None)])
SUMMARY_COLUMNS = ['model', 'fitness', 'precision', 'fitness_runtime', 'precision_runtime']


def model_name(miner, parameter):
    if miner == 'alpha': return 'alpha'
    if miner == 'split': return 'split_default'
    if miner == 'ilp': return f'ilp_alpha_{parameter:.2f}'
    return f'{miner}_threshold_{parameter:.1f}'


def now():
    return datetime.now(timezone.utc).isoformat()


def atomic_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f'.{os.getpid()}.tmp')
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + '\n')
    tmp.replace(path)


def clean_json(value):
    if isinstance(value, dict): return {k: clean_json(v) for k, v in value.items()}
    if isinstance(value, list): return [clean_json(v) for v in value]
    if isinstance(value, float) and not math.isfinite(value): return None
    return value


def write_csv(table, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix('.csv.tmp')
    table.to_csv(tmp, index=False)
    tmp.replace(path)


def launch_background():
    """Launch under nohup in a new session, with no SSH terminal or pipes."""
    OUT.mkdir(parents=True, exist_ok=True)
    with (OUT / 'launch.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        status_path = OUT / 'job_status.json'
        if status_path.exists():
            status = json.loads(status_path.read_text())
            if status.get('status') == 'running':
                pid = status.get('pid')
                proc_cmd = Path(f'/proc/{pid}/cmdline')
                if proc_cmd.exists() and b'bpi_pipeline.py' in proc_cmd.read_bytes():
                    return {'already_running': True, **status}
        with (OUT / 'background.log').open('ab', buffering=0) as logfile:
            proc = subprocess.Popen(
                ['nohup', str(ROOT / '.venv/bin/python'), '-u', str(Path(__file__).resolve()), '--run'],
                cwd=ROOT, stdin=subprocess.DEVNULL, stdout=logfile, stderr=subprocess.STDOUT,
                start_new_session=True, close_fds=True,
                env={**os.environ, 'MPLBACKEND': 'Agg', 'PYTHONUNBUFFERED': '1',
                     'OMP_NUM_THREADS': '1', 'OPENBLAS_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1'})
        return {'launched_pid': proc.pid, 'log': str(OUT / 'background.log')}


def discover(log, miner, parameter):
    import pm4py
    if __package__:
        from .discovery_core import discover_model
    else:
        from discovery_core import discover_model
    name = model_name(miner, parameter)
    directory = OUT / miner
    directory.mkdir(parents=True, exist_ok=True)
    started = perf_counter()
    conversion_seconds = 0.
    extra = {}
    if miner == 'inductive':
        parameters = {'noise_threshold': parameter}
    elif miner == 'heuristics':
        parameters = {'dependency_threshold': parameter}
    elif miner == 'alpha':
        parameters = {}
    elif miner == 'ilp':
        parameters = {'alpha': parameter}
    elif miner == 'split':
        parameters = {'epsilon': .1, 'eta': .4, 'minimize_or_joins': True}
    else:
        raise ValueError(f'Unknown miner: {miner}')
    result, timings, bpmn = discover_model(log, miner, parameters)
    discovery_seconds = timings['discovery_runtime']
    conversion_seconds = timings['conversion_runtime']
    if miner == 'split':
        parameters['variant'] = 'classic'
        pm4py.write_bpmn(bpmn, str(directory / 'split_default.bpmn'))
        try:
            pm4py.save_vis_bpmn(bpmn, str(directory / 'split_default_bpmn.png'))
        except Exception as error:
            extra['bpmn_render_error'] = str(error)
    net, im, fm = result
    pnml, png = directory / f'{name}.pnml', directory / f'{name}.png'
    pm4py.write_pnml(net, im, fm, str(pnml))
    row = dict(model=name, miner=miner, threshold=parameter,
               threshold_parameter=next(iter(parameters), 'not_applicable') if miner != 'split' else 'default',
               parameters=json.dumps(parameters), places=len(net.places), transitions=len(net.transitions),
               visible_transitions=sum(t.label is not None for t in net.transitions),
               silent_transitions=sum(t.label is None for t in net.transitions), arcs=len(net.arcs),
               discovery_seconds=discovery_seconds, conversion_seconds=conversion_seconds,
               pnml_file=str(pnml.relative_to(ROOT)), png_file=str(png.relative_to(ROOT)), **extra)
    # Keep the mined model even if visualization fails.
    atomic_json(OUT / 'checkpoints' / f'{name}.discovery.json', row)
    try:
        pm4py.save_vis_petri_net(net, im, fm, str(png), graph_title=name)
    except Exception as error:
        row['render_error'] = str(error)
        atomic_json(OUT / 'checkpoints' / f'{name}.discovery.json', row)
    return row


def token_metric(event_log, log, net, im, fm, miner, parameter, metric):
    import pandas as pd
    from pm4py.algo.conformance.tokenreplay import algorithm as token_replay
    from pm4py.algo.evaluation.replay_fitness.variants import token_replay as token_fitness
    from pm4py.algo.evaluation.precision import algorithm as precision_evaluator
    name = model_name(miner, parameter)
    started = perf_counter()
    if metric == 'precision':
        precision = precision_evaluator.apply(event_log, net, im, fm,
            variant=precision_evaluator.Variants.ETCONFORMANCE_TOKEN, parameters={'show_progress_bar': False})
        return dict(precision=float(precision), precision_runtime=perf_counter() - started, precision_status='ok', precision_error='')
    replay = token_replay.apply(event_log, net, im, fm, variant=token_replay.Variants.TOKEN_REPLAY,
        parameters={'show_progress_bar': False, 'consider_remaining_in_fitness': True})
    aggregate = token_fitness.evaluate(replay)
    runtime = perf_counter() - started
    assert len(replay) == len(event_log)
    keys = ['trace_fitness', 'trace_is_fit', 'missing_tokens', 'consumed_tokens', 'remaining_tokens', 'produced_tokens']
    traces = pd.DataFrame([dict(model=name, miner=miner, threshold=parameter, trace_index=i,
        case_id=trace.attributes['concept:name'], events=len(trace), **{k: item[k] for k in keys})
        for i, (trace, item) in enumerate(zip(event_log, replay))])
    assert traces['trace_fitness'].between(0, 1).all()
    assert abs(traces['trace_fitness'].mean() - aggregate['average_trace_fitness']) < 1e-12
    expected = .5 * (1 - traces.missing_tokens.sum() / traces.consumed_tokens.sum()) + .5 * (1 - traces.remaining_tokens.sum() / traces.produced_tokens.sum())
    assert abs(expected - aggregate['log_fitness']) < 1e-12
    write_csv(traces, OUT / 'evaluation/trace_fitness' / f'{name}_trace_fitness.csv')
    activity_counts = log['concept:name'].value_counts()
    uncovered = sorted(set(activity_counts.index) - {t.label for t in net.transitions if t.label is not None})
    return dict(fitness=aggregate['log_fitness'], average_trace_fitness=aggregate['average_trace_fitness'],
        percentage_of_fitting_traces=aggregate['percentage_of_fitting_traces'], fitness_runtime=runtime,
        fitness_status='ok', fitness_error='', uncovered_activities=json.dumps(uncovered),
        uncovered_events=int(activity_counts.reindex(uncovered).sum()))


def alignment_metric(event_log, net, im, fm, miner, parameter, metric):
    import pandas as pd
    from pm4py.algo.conformance.alignments.petri_net import algorithm as alignment_algorithm
    from pm4py.algo.evaluation.replay_fitness.variants import alignment_based as alignment_fitness
    from pm4py.algo.evaluation.precision import algorithm as precision_evaluator
    name = model_name(miner, parameter)
    started = perf_counter()
    if metric == 'precision':
        precision = precision_evaluator.apply(event_log, net, im, fm,
            variant=precision_evaluator.Variants.ALIGN_ETCONFORMANCE,
            parameters={'show_progress_bar': False, 'multiprocessing': False})
        return dict(precision=float(precision), precision_runtime=perf_counter() - started, precision_status='ok', precision_error='')
    alignments = alignment_algorithm.apply_log(event_log, net, im, fm,
        variant=alignment_algorithm.Variants.VERSION_STATE_EQUATION_A_STAR,
        parameters={'show_progress_bar': False})
    assert len(alignments) == len(event_log)
    completed = sum(item is not None for item in alignments)
    if completed != len(event_log):
        raise RuntimeError('Some traces have no alignment; refusing to report a partial-log fitness')
    aggregate = alignment_fitness.evaluate(alignments)
    runtime = perf_counter() - started
    traces = pd.DataFrame([dict(model=name, miner=miner, threshold=parameter, trace_index=i,
        case_id=trace.attributes['concept:name'], events=len(trace), trace_fitness=item['fitness'],
        alignment_cost=item['cost'], best_worst_cost=item['bwc'], trace_is_fit=item['fitness'] == 1.,
        visited_states=item.get('visited_states'), queued_states=item.get('queued_states'))
        for i, (trace, item) in enumerate(zip(event_log, alignments))])
    assert traces['trace_fitness'].between(0, 1).all()
    assert abs(traces['trace_fitness'].mean() - aggregate['average_trace_fitness']) < 1e-12
    bwc = traces.best_worst_cost.sum()
    expected = 1 - traces.alignment_cost.sum() / bwc if bwc else 1.
    assert abs(expected - aggregate['log_fitness']) < 1e-12
    write_csv(traces, OUT / 'evaluation/alignment/trace_fitness' / f'{name}_trace_fitness.csv')
    return dict(fitness=aggregate['log_fitness'], average_trace_fitness=aggregate['average_trace_fitness'],
        percentage_of_fitting_traces=aggregate['percentage_of_fitting_traces'], fitness_runtime=runtime,
        fitness_status='ok', fitness_error='', completed_traces=completed)


def publish_notebook():
    """Refresh saved tables after checkpoints; no expensive computation in display cells."""
    import pandas as pd
    from IPython.display import display
    from IPython.utils.capture import capture_output
    path = ROOT / 'BPI.ipynb'
    notebook = json.loads(path.read_text())
    for cell in notebook['cells']:
        if cell.get('metadata', {}).get('bpi_publish'):
            try:
                with capture_output() as captured:
                    exec(''.join(cell['source']), {'ROOT': ROOT, 'OUT': OUT, 'pd': pd, 'display': display, 'json': json})
                outputs = []
                if captured.stdout: outputs.append(dict(output_type='stream', name='stdout', text=captured.stdout.splitlines(True)))
                for rich in captured.outputs:
                    outputs.append(dict(output_type='display_data', data=rich.data, metadata=rich.metadata))
                cell.update(outputs=outputs, execution_count=1)
            except Exception as error:
                print(f'Notebook table refresh: {error}', flush=True)
    tmp = path.with_suffix('.bpi.tmp')
    tmp.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n')
    tmp.replace(path)


def main():
    signal.signal(signal.SIGHUP, signal.SIG_IGN)
    OUT.mkdir(parents=True, exist_ok=True)
    lock = (OUT / 'worker.lock').open('a')
    try: fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print('Another BPI worker is already running.', flush=True)
        return
    status = dict(status='running', pid=os.getpid(), host=socket.gethostname(), started_at=now(),
                  total_models=len(CONFIGS), phase='initializing', completed_models=0)
    state_lock = threading.Lock()
    stop = threading.Event()
    def progress(message=None, **extra):
        with state_lock:
            status.update(extra, updated_at=now())
            atomic_json(OUT / 'job_status.json', status)
        if message: print(f'[{now()}] {message}', flush=True)
    def heartbeat():
        while not stop.wait(30): progress()
    progress('BPI worker started in detached session')
    threading.Thread(target=heartbeat, daemon=True).start()
    (OUT / 'worker.pid').write_text(str(os.getpid()) + '\n')
    try:
        import pandas as pd
        import pm4py
        from pm4py.objects.petri_net.utils import check_soundness
        progress('Reading complete BPI XES log', phase='read_log')
        log = pm4py.read_xes(str(LOG_PATH))
        event_log = pm4py.convert_to_event_log(log, case_id_key='case:concept:name')
        case_ids = [t.attributes['concept:name'] for t in event_log]
        assert len(case_ids) == len(set(case_ids)) == log['case:concept:name'].nunique()
        signature = dict(path=str(LOG_PATH), bytes=LOG_PATH.stat().st_size,
            mtime_ns=LOG_PATH.stat().st_mtime_ns, pm4py_version=pm4py.__version__, configs=CONFIGS,
            activity_key='concept:name', lifecycle_filter=None, sampling=None, pipeline_version=1)
        signature = json.loads(json.dumps(signature))
        signature_file = OUT / 'run_manifest.json'
        if signature_file.exists() and json.loads(signature_file.read_text()) != signature:
            raise RuntimeError('Log, PM4Py version or configuration changed; use a fresh output directory')
        atomic_json(signature_file, signature)
        stats = dict(events=len(log), cases=len(event_log), activities=log['concept:name'].nunique(),
            activity_names=sorted(log['concept:name'].unique().tolist()), variants=len(pm4py.get_variants(log)),
            lifecycle_counts=log['lifecycle:transition'].value_counts().to_dict() if 'lifecycle:transition' in log else {})
        atomic_json(OUT / 'dataset_summary.json', stats)
        write_csv(log.head(30), OUT / 'event_preview.csv')
        progress(f"Loaded {stats['events']} events, {stats['cases']} cases, {stats['activities']} activities", **stats)
        discoveries = []
        failures = []
        for miner, parameter in CONFIGS:
            name = model_name(miner, parameter)
            progress(f'Discovering {name}', phase='discovery', model=name, completed_models=len(discoveries))
            cp = OUT / 'checkpoints' / f'{name}.discovery.json'
            try:
                row = json.loads(cp.read_text()) if cp.exists() else discover(log, miner, parameter)
                if not (ROOT / row['pnml_file']).exists(): row = discover(log, miner, parameter)
                discoveries.append(row)
                write_csv(pd.DataFrame(discoveries), OUT / 'model_summary.csv')
            except Exception as error:
                failures.append(dict(model=name, phase='discovery', error=f'{type(error).__name__}: {error}'))
                traceback.print_exc()
                atomic_json(OUT / 'errors.json', failures)
            publish_notebook()
        if os.environ.get('BPI_DISCOVERY_ONLY') == '1':
            atomic_json(OUT / 'discovery_errors.json', failures)
            progress('Discovery finished; evaluation is handled by independent Slurm workers',
                status='discovery_complete_evaluation_delegated', phase='discovery_complete',
                completed_models=len(discoveries), errors=len(failures))
            publish_notebook()
            return
        for method in ['token', 'alignment']:
            directory = OUT / 'evaluation' if method == 'token' else OUT / 'evaluation/alignment'
            rows = []
            for discovered in discoveries:
                name, miner, parameter = discovered['model'], discovered['miner'], discovered['threshold']
                progress(f'Evaluating {method}: {name}', phase=method, model=name, completed_models=len(rows))
                net, im, fm = pm4py.read_pnml(str(ROOT / discovered['pnml_file']))
                cp = OUT / 'checkpoints' / f'{name}.{method}.json'
                if cp.exists():
                    row = json.loads(cp.read_text())
                else:
                    row = dict(model=name, miner=miner, threshold=parameter, method=method,
                        fitness=None, precision=None, fitness_runtime=None, precision_runtime=None,
                        fitness_status='pending', precision_status='pending', fitness_error='', precision_error='',
                        traces=len(event_log), discovery_seconds=discovered['discovery_seconds'])
                if method == 'alignment' and 'easy_sound' not in row:
                    start = perf_counter()
                    row.update(easy_sound=bool(check_soundness.check_easy_soundness_net_in_fin_marking(net, im, fm)),
                        precheck_runtime=perf_counter() - start)
                    if not row['easy_sound']:
                        row.update(fitness_status='not_applicable', precision_status='not_applicable',
                            fitness_error='PM4Py easy-soundness check failed', precision_error='PM4Py easy-soundness check failed')
                    atomic_json(cp, clean_json(row))
                for metric in ['fitness', 'precision']:
                    trace_path = directory / 'trace_fitness' / f'{name}_trace_fitness.csv'
                    if row[metric + '_status'] == 'ok' and (metric != 'fitness' or trace_path.exists()): continue
                    if row[metric + '_status'] == 'not_applicable': continue
                    progress(f'Computing {method} {metric}: {name}', phase=method, metric=metric, model=name)
                    started = perf_counter()
                    try:
                        if method == 'token': result = token_metric(event_log, log, net, im, fm, miner, parameter, metric)
                        else: result = alignment_metric(event_log, net, im, fm, miner, parameter, metric)
                        assert 0 <= result[metric] <= 1
                        row.update(result)
                    except Exception as error:
                        row.update({metric: None, metric + '_status': 'error',
                            metric + '_error': f'{type(error).__name__}: {error}', metric + '_runtime': perf_counter() - started})
                        traceback.print_exc()
                    atomic_json(cp, clean_json(row))
                    progress(f"{method} {metric}: {name}: {row[metric + '_status']}, value={row[metric]}, seconds={row[metric + '_runtime']}")
                    write_csv(pd.DataFrame(rows + [row]), directory / ('evaluation_details.csv' if method == 'token' else 'alignment_details.csv'))
                if all(row[k + '_runtime'] is not None for k in ['fitness', 'precision']):
                    row['discovery_and_evaluation_seconds'] = row['discovery_seconds'] + row['fitness_runtime'] + row['precision_runtime']
                rows.append(row)
                table = pd.DataFrame(rows)
                write_csv(table, directory / ('evaluation_details.csv' if method == 'token' else 'alignment_details.csv'))
                write_csv(table[SUMMARY_COLUMNS], directory / ('evaluation_summary.csv' if method == 'token' else 'alignment_summary.csv'))
                progress(f'Completed {method}: {name}', completed_models=len(rows))
                publish_notebook()
            paths = [directory / 'trace_fitness' / f"{r['model']}_trace_fitness.csv" for r in rows if r['fitness_status'] == 'ok']
            if paths:
                tables = [pd.read_csv(p, dtype={'case_id': str}, keep_default_na=False) for p in paths]
                for traces in tables:
                    assert traces['case_id'].tolist() == case_ids
                write_csv(pd.concat(tables, ignore_index=True), directory / 'trace_fitness_all.csv')
            for row in rows:
                for metric in ['fitness', 'precision']:
                    if row[metric + '_status'] == 'error':
                        failures.append(dict(model=row['model'], phase=method + '_' + metric, error=row[metric + '_error']))
        atomic_json(OUT / 'errors.json', failures)
        progress('All BPI jobs finished; see per-metric statuses for applicability/errors',
            status='complete_with_errors' if failures else 'complete', phase='finished', completed_models=len(discoveries), errors=len(failures))
        publish_notebook()
    except BaseException as error:
        progress(f'Worker failed: {error}', status='failed', error=f'{type(error).__name__}: {error}')
        traceback.print_exc()
        raise
    finally:
        stop.set()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run', action='store_true')
    args = parser.parse_args()
    if args.run: main()
    else: print(json.dumps(launch_background(), ensure_ascii=False, indent=2))
