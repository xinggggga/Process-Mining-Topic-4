"""Run the notebook's exact alignment evaluation as a detached background job.

Launch from the project directory:
nohup .venv/bin/python -u scripts/run_alignment_evaluation.py > process_models/evaluation/alignment/background.log 2>&1 < /dev/null &
"""
import json
import os
import traceback
from datetime import datetime, timezone
from pathlib import Path

from IPython.core.interactiveshell import InteractiveShell
from IPython.utils.capture import capture_output

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
NOTEBOOK = ROOT / 'data.ipynb'
OUTPUT = ROOT / 'process_models/evaluation/alignment'
OUTPUT.mkdir(parents=True, exist_ok=True)
STATUS = OUTPUT / 'job_status.json'
(OUTPUT / 'worker.pid').write_text(str(os.getpid()) + '\n')
started_at = datetime.now(timezone.utc).isoformat()


def write_status(state, **extra):
    value = dict(status=state, pid=os.getpid(), started_at=started_at,
                 updated_at=datetime.now(timezone.utc).isoformat(), **extra)
    tmp = STATUS.with_suffix('.tmp')
    tmp.write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
    tmp.replace(STATUS)


def update_notebook_outputs(cells_by_id):
    # Re-read at completion so independent notebook edits are preserved.
    current = json.loads(NOTEBOOK.read_text())
    execution = max(c.get('execution_count') or 0 for c in current['cells'])
    for cell in current['cells']:
        if cell.get('id') in cells_by_id:
            original_source, outputs = cells_by_id[cell['id']]
            if ''.join(cell['source']) == original_source:
                execution += 1
                cell.update(outputs=outputs, execution_count=execution)
    tmp = NOTEBOOK.with_suffix('.alignment.tmp')
    tmp.write_text(json.dumps(current, ensure_ascii=False, indent=1) + '\n')
    tmp.replace(NOTEBOOK)


try:
    write_status('running', completed_models=0, total_models=28, stage='initializing')
    notebook = json.loads(NOTEBOOK.read_text())
    setup = next(c for c in notebook['cells'] if c['cell_type'] == 'code'
                 and 'def alignment_progress(' in ''.join(c['source']))
    compute = next(c for c in notebook['cells'] if c['cell_type'] == 'code'
                   and 'for _, model_row in alignment_model_table.iterrows():' in ''.join(c['source']))
    table = next(c for c in notebook['cells'] if c['cell_type'] == 'code'
                 and 'display(alignment_summary.round(' in ''.join(c['source']))
    InteractiveShell.instance()
    namespace = {'__name__': '__main__'}
    setup_source = ''.join(setup['source'])
    compute_source = ''.join(compute['source'])
    table_source = ''.join(table['source'])
    exec(compile(setup_source, 'alignment-setup', 'exec'), namespace)
    original_progress = namespace['alignment_progress']

    def progress(message):
        original_progress(message)
        rows = namespace['alignment_rows']
        write_status('running', completed_models=len(rows), total_models=28, stage=message)

    namespace['alignment_progress'] = progress
    exec(compile(compute_source, 'alignment-compute', 'exec'), namespace)
    with capture_output() as captured:
        exec(compile(table_source, 'alignment-table', 'exec'), namespace)
    table_outputs = []
    for name, text in [('stdout', captured.stdout), ('stderr', captured.stderr)]:
        if text:
            table_outputs.append(dict(output_type='stream', name=name, text=text.splitlines(keepends=True)))
    for rich in captured.outputs:
        table_outputs.append(dict(output_type='display_data', data=rich.data, metadata=rich.metadata))
    compute_text = '\n'.join(namespace['alignment_messages']) + '\n'
    update_notebook_outputs({
        setup['id']: (setup_source, []),
        compute['id']: (compute_source, [dict(output_type='stream', name='stdout', text=compute_text.splitlines(keepends=True))]),
        table['id']: (table_source, table_outputs),
    })
    details = namespace['alignment_details']
    write_status('complete', completed_models=len(details), total_models=28,
                 fitness_ok=int((details['fitness_status'] == 'ok').sum()),
                 precision_ok=int((details['precision_status'] == 'ok').sum()),
                 results='alignment_summary.csv', notebook_updated=True)
    print('Alignment job complete; notebook outputs updated.', flush=True)
except BaseException as error:
    write_status('failed', error=f'{type(error).__name__}: {error}')
    traceback.print_exc()
    raise
