"""Resume ILP/Split discovery and token evaluation, checkpointing every stage.

Run with the project virtualenv in a detached session. Existing alignment jobs
are neither signalled nor restarted by this program.
"""
import fcntl
import json
import math
import os
import socket
import subprocess
import traceback
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
OUT = ROOT / 'process_models/evaluation'
CHECKPOINTS = OUT / 'extra_miners_checkpoints'
CHECKPOINTS.mkdir(parents=True, exist_ok=True)
STATUS = OUT / 'extended_models_status.json'
LOG = OUT / 'extended_models_progress.log'
LOCK = (OUT / 'extra_miners.lock').open('a')
fcntl.flock(LOCK, fcntl.LOCK_EX | fcntl.LOCK_NB)
NODE = socket.getfqdn()
STARTED = datetime.now(timezone.utc).isoformat()


def atomic_json(path, value):
    temp = path.with_name(path.name + f'.{os.getpid()}.tmp')
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
    temp.replace(path)


def progress(stage, **extra):
    value = dict(status='running', pid=os.getpid(), compute_pid=os.getpid(),
                 node=NODE, started_at=STARTED,
                 updated_at=datetime.now(timezone.utc).isoformat(), stage=stage, **extra)
    atomic_json(STATUS, value)
    message = f"{value['updated_at']} {stage}"
    with LOG.open('a') as file:
        file.write(message + '\n')
    print(message, flush=True)


def write_csv(frame, path):
    temp = path.with_name(path.name + f'.{os.getpid()}.tmp')
    frame.to_csv(temp, index=False)
    temp.replace(path)


def merge_row(path, row, key):
    old = pd.read_csv(path) if path.exists() else pd.DataFrame()
    if len(old):
        old = old.loc[old[key] != row[key]]
    merged = pd.concat([old, pd.DataFrame([row])], ignore_index=True)
    write_csv(merged, path)
    return merged


def name_for(miner, parameter):
    return 'split_default' if miner == 'split' else f'ilp_alpha_{parameter:.2f}'


def update_notebook_outputs(replacements):
    # Read the latest notebook immediately before replacing only matching cells.
    path = ROOT / 'data.ipynb'
    notebook = json.loads(path.read_text())
    execution = max(c.get('execution_count') or 0 for c in notebook['cells'])
    for cell in notebook['cells']:
        key = cell.get('id')
        if key in replacements:
            source, outputs = replacements[key]
            if ''.join(cell['source']) == source:
                execution += 1
                cell.update(outputs=outputs, execution_count=execution)
    temp = path.with_name(f'data.resume.{os.getpid()}.tmp')
    temp.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n')
    temp.replace(path)


def frame_output(frame):
    data, metadata = shell.display_formatter.format(frame)
    return dict(output_type='display_data', data=data, metadata=metadata)


def publish_tables():
    notebook = json.loads((ROOT / 'data.ipynb').read_text())
    replacements = {}
    for cell in notebook['cells']:
        source = ''.join(cell['source'])
        if cell['cell_type'] != 'code':
            continue
        if 'summary_rows = []' in source and 'for extra_miner' in source:
            replacements[cell['id']] = (source, [frame_output(model_summary.drop(columns=['pnml_file', 'png_file']))])
        elif 'display(evaluation_summary.round(' in source:
            replacements[cell['id']] = (source, [frame_output(evaluation_summary.round({
                'fitness': 6, 'precision': 6, 'fitness_runtime': 3, 'precision_runtime': 3}))])
    update_notebook_outputs(replacements)


try:
    progress('Loading saved models and original event log')
    import pandas as pd
    import pm4py
    from IPython.core.interactiveshell import InteractiveShell
    from IPython.utils.capture import capture_output
    from pm4py.algo.conformance.tokenreplay import algorithm as token_replay
    from pm4py.algo.evaluation.replay_fitness.variants import token_replay as fitness_evaluator
    from pm4py.algo.evaluation.precision import algorithm as precision_evaluator

    shell = InteractiveShell.instance()
    log = pm4py.read_xes(str(ROOT / 'datasets/Sepsis Cases - Event Log_1_all/Sepsis Cases - Event Log.xes'))
    event_log = pm4py.convert_to_event_log(log, case_id_key='case:concept:name')
    case_ids = [trace.attributes['concept:name'] for trace in event_log]
    activity_counts = log['concept:name'].value_counts()
    baseline = pd.read_csv(OUT / 'evaluation_summary.csv')
    baseline = baseline.loc[~baseline['model'].str.startswith(('ilp_alpha_', 'split_default'))].copy()
    assert len(baseline) == 23
    model_summary = pd.read_csv(ROOT / 'process_models/model_summary.csv')
    evaluation_summary = pd.read_csv(OUT / 'evaluation_summary.csv')
    # Evaluate existing exports first; only the missing alpha=1.0 requires mining.
    tasks = [('ilp', 0.25), ('ilp', 0.5), ('ilp', 0.75), ('split', None), ('ilp', 1.0)]
    for miner, parameter in tasks:
        name = name_for(miner, parameter)
        checkpoint_path = CHECKPOINTS / f'{name}.json'
        checkpoint = json.loads(checkpoint_path.read_text()) if checkpoint_path.exists() else {}
        directory = ROOT / 'process_models' / miner
        directory.mkdir(parents=True, exist_ok=True)
        pnml = directory / f'{name}.pnml'
        png = directory / f'{name}.png'
        if pnml.exists():
            progress(f'Loading existing {name}', model=name, phase='load_model')
            net, im, fm = pm4py.read_pnml(str(pnml))
            discovery_seconds = checkpoint.get('discovery_seconds', math.nan)
            conversion_seconds = checkpoint.get('conversion_seconds', math.nan)
            discovery_timing_status = checkpoint.get('discovery_timing_status', 'previous_run_timing_not_saved')
        else:
            progress(f'Discovering {name}', model=name, phase='discovery')
            start = perf_counter()
            if miner == 'ilp':
                net, im, fm = pm4py.discover_petri_net_ilp(log, alpha=parameter)
                discovery_seconds = perf_counter() - start
                conversion_seconds = 0.0
            else:
                bpmn = pm4py.discover_bpmn_split_miner(log)
                discovery_seconds = perf_counter() - start
                start = perf_counter()
                net, im, fm = pm4py.convert_to_petri_net(bpmn)
                conversion_seconds = perf_counter() - start
                pm4py.write_bpmn(bpmn, str(directory / 'split_default.bpmn'))
                pm4py.save_vis_bpmn(bpmn, str(directory / 'split_default_bpmn.png'))
            # Atomic PNML export before rendering, so discovery survives later failures.
            temporary_pnml = directory / f'{name}.partial.pnml'
            pm4py.write_pnml(net, im, fm, str(temporary_pnml))
            temporary_pnml.replace(pnml)
            discovery_timing_status = 'measured_this_run'
            checkpoint.update(discovery_seconds=discovery_seconds,
                              conversion_seconds=conversion_seconds,
                              discovery_timing_status=discovery_timing_status)
            atomic_json(checkpoint_path, checkpoint)
        if not png.exists():
            progress(f'Rendering {name}', model=name, phase='render')
            pm4py.save_vis_petri_net(net, im, fm, str(png), graph_title=name)
        parameters = {'alpha': parameter} if miner == 'ilp' else {
            'epsilon': 0.1, 'eta': 0.4, 'minimize_or_joins': True, 'variant': 'classic'}
        model_record = dict(
            miner=miner, threshold_parameter='alpha' if miner == 'ilp' else 'default',
            threshold=parameter, places=len(net.places), transitions=len(net.transitions),
            visible_transitions=sum(t.label is not None for t in net.transitions),
            silent_transitions=sum(t.label is None for t in net.transitions), arcs=len(net.arcs),
            discovery_seconds=discovery_seconds, conversion_seconds=conversion_seconds,
            discovery_timing_status=discovery_timing_status, parameters=json.dumps(parameters),
            pnml_file=str(pnml.relative_to(ROOT)), png_file=str(png.relative_to(ROOT)))
        # A path is a unique model identifier; retain all original rows.
        model_summary = merge_row(ROOT / 'process_models/model_summary.csv', model_record, 'pnml_file')
        trace_path = OUT / 'trace_fitness' / f'{name}_trace_fitness.csv'
        if 'fitness' not in checkpoint or not trace_path.exists():
            progress(f'Computing token fitness for {name}', model=name, phase='fitness')
            start = perf_counter()
            replay = token_replay.apply(event_log, net, im, fm,
                variant=token_replay.Variants.TOKEN_REPLAY,
                parameters={'show_progress_bar': False, 'consider_remaining_in_fitness': True})
            aggregate = fitness_evaluator.evaluate(replay)
            fitness_runtime = perf_counter() - start
            assert len(replay) == len(event_log)
            token_keys = ['trace_fitness', 'trace_is_fit', 'missing_tokens', 'consumed_tokens', 'remaining_tokens', 'produced_tokens']
            records = []
            for index, item in enumerate(replay):
                records.append(dict(model=name, miner=miner, threshold=parameter,
                    trace_index=index, case_id=case_ids[index], events=len(event_log[index]),
                    **{key: item[key] for key in token_keys}))
            traces = pd.DataFrame(records)
            write_csv(traces, trace_path)
            checkpoint.update(fitness=aggregate['log_fitness'],
                average_trace_fitness=aggregate['average_trace_fitness'],
                percentage_of_fitting_traces=aggregate['percentage_of_fitting_traces'],
                fitness_runtime=fitness_runtime)
            atomic_json(checkpoint_path, checkpoint)
        else:
            traces = pd.read_csv(trace_path, dtype={'case_id': str}, keep_default_na=False)
        assert traces['case_id'].tolist() == case_ids
        assert traces['trace_fitness'].between(0, 1).all()
        assert abs(traces['trace_fitness'].mean() - checkpoint['average_trace_fitness']) < 1e-12
        if 'precision' not in checkpoint:
            progress(f'Computing token precision for {name}', model=name, phase='precision')
            start = perf_counter()
            precision = precision_evaluator.apply(event_log, net, im, fm,
                variant=precision_evaluator.Variants.ETCONFORMANCE_TOKEN,
                parameters={'show_progress_bar': False})
            checkpoint.update(precision=float(precision), precision_runtime=perf_counter() - start)
            atomic_json(checkpoint_path, checkpoint)
        assert 0 <= checkpoint['fitness'] <= 1 and 0 <= checkpoint['precision'] <= 1
        covered = {t.label for t in net.transitions if t.label is not None}
        uncovered = sorted(set(activity_counts.index) - covered)
        record = dict(model=name, fitness=checkpoint['fitness'], precision=checkpoint['precision'],
            fitness_runtime=checkpoint['fitness_runtime'], precision_runtime=checkpoint['precision_runtime'],
            miner=miner, threshold=parameter, average_trace_fitness=checkpoint['average_trace_fitness'],
            percentage_of_fitting_traces=checkpoint['percentage_of_fitting_traces'], traces=len(traces),
            fitness_seconds=checkpoint['fitness_runtime'], precision_seconds=checkpoint['precision_runtime'],
            discovery_seconds=discovery_seconds,
            discovery_and_evaluation_seconds=discovery_seconds + checkpoint['fitness_runtime'] + checkpoint['precision_runtime'],
            discovery_timing_status=discovery_timing_status,
            uncovered_activities=json.dumps(uncovered), uncovered_events=int(activity_counts.reindex(uncovered).sum()))
        details = merge_row(OUT / 'evaluation_details.csv', record, 'model')
        evaluation_summary = details[['model', 'fitness', 'precision', 'fitness_runtime', 'precision_runtime']].copy()
        write_csv(evaluation_summary, OUT / 'evaluation_summary.csv')
        trace_tables = [pd.read_csv(OUT / 'trace_fitness' / f'{model}_trace_fitness.csv',
                       dtype={'case_id': str}, keep_default_na=False) for model in evaluation_summary['model']]
        trace_fitness_all = pd.concat(trace_tables, ignore_index=True)
        write_csv(trace_fitness_all, OUT / 'trace_fitness_all.csv')
        publish_tables()
        progress(f'Completed {name}', model=name, phase='model_complete',
                 completed_total_models=len(evaluation_summary), total_models=28)
    assert len(evaluation_summary) == len(model_summary) == 28
    assert len(trace_fitness_all) == len(event_log) * 28
    pd.testing.assert_frame_equal(
        evaluation_summary.set_index('model').loc[baseline['model']], baseline.set_index('model'), check_dtype=False)
    progress('Updating all plots, previews and validation outputs', phase='publish')
    notebook = json.loads((ROOT / 'data.ipynb').read_text())
    namespace = shell.user_ns
    namespace.update(dict(pd=pd, model_summary=model_summary, evaluation_summary=evaluation_summary,
        evaluation_details=details, trace_fitness_all=trace_fitness_all, event_log=event_log, case_ids=case_ids))
    namespace['models'] = {'inductive': {}, 'heuristics': {}, 'alpha': {}, 'ilp': {}, 'split': {}}
    namespace['trace_fitness_tables'] = {miner: {} for miner in namespace['models']}
    for _, row in details.iterrows():
        key = None if pd.isna(row['threshold']) else float(row['threshold'])
        namespace['models'][row['miner']][key] = True
        namespace['trace_fitness_tables'][row['miner']][key] = trace_fitness_all.loc[trace_fitness_all['model'] == row['model']].copy()
    selected = [c for c in notebook['cells'] if c['cell_type'] == 'code' and any(key in ''.join(c['source']) for key in [
        'def save_evaluation_plot(', 'Fitness–precision trade-off', 'Model quality across parameter values',
        'added_preview_root = Path.cwd()', 'expected_models = sum('])]
    for cell in selected:
        source = ''.join(cell['source'])
        with capture_output() as captured:
            result = shell.run_cell(source, store_history=True)
        if result.error_before_exec or result.error_in_exec:
            print(captured.stdout, captured.stderr, flush=True)
            raise RuntimeError(f'Notebook publication failed: {cell["id"]}')
        outputs = []
        for stream, text in [('stdout', captured.stdout), ('stderr', captured.stderr)]:
            if text: outputs.append(dict(output_type='stream', name=stream, text=text.splitlines(keepends=True)))
        for rich in captured.outputs:
            outputs.append(dict(output_type='display_data', data=rich.data, metadata=rich.metadata))
        update_notebook_outputs({cell['id']: (source, outputs)})
    # Queue already exists on datolith; do not start another while it is waiting/running.
    extended_status_path = OUT / 'alignment/extended_job_status.json'
    queued = json.loads(extended_status_path.read_text()) if extended_status_path.exists() else {}
    if queued.get('status') == 'failed':
        progress('Restarting failed additional alignment queue after all models are available', phase='queue')
        with (OUT / 'alignment/extended_background.log').open('ab', buffering=0) as logfile:
            subprocess.Popen([str(ROOT / '.venv/bin/python'), '-u', str(ROOT / 'scripts/run_extended_alignment_evaluation.py')],
                cwd=ROOT, stdin=subprocess.DEVNULL, stdout=logfile, stderr=subprocess.STDOUT,
                start_new_session=True, close_fds=True)
    atomic_json(STATUS, dict(status='complete', pid=os.getpid(), node=NODE, started_at=STARTED,
        updated_at=datetime.now(timezone.utc).isoformat(), total_models=28,
        trace_records=len(trace_fitness_all), notebook_updated=True, plots_updated=True,
        note='Original alignment job was not stopped or signalled. Historical discovery times not saved in the interrupted run remain NaN.'))
    print('Resume complete: 28 models, tables, traces and plots saved.', flush=True)
except BaseException as error:
    atomic_json(STATUS, dict(status='failed', pid=os.getpid(), node=NODE, started_at=STARTED,
        updated_at=datetime.now(timezone.utc).isoformat(), error=f'{type(error).__name__}: {error}'))
    traceback.print_exc()
    raise
