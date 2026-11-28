"""Watch the active ILP/Split computation and publish the updated plots on completion."""
import json
import os
import time
import traceback
from pathlib import Path
from datetime import datetime, timezone
from IPython.core.interactiveshell import InteractiveShell
from IPython.utils.capture import capture_output

ROOT=Path(__file__).resolve().parents[1]
os.chdir(ROOT)
OUT=ROOT/'process_models/evaluation'
STATUS=OUT/'extended_models_status.json'
COMPUTE_PID=3575591

def status(state,**extra):
 value=dict(status=state,pid=os.getpid(),compute_pid=COMPUTE_PID,updated_at=datetime.now(timezone.utc).isoformat(),**extra)
 temp=STATUS.with_suffix('.tmp')
 temp.write_text(json.dumps(value,ensure_ascii=False,indent=2)+'\n')
 temp.replace(STATUS)

def alive(pid):
 try:
  # A zombie has finished computing even if its parent has not reaped it yet.
  return Path(f'/proc/{pid}/stat').read_text().split()[2] != 'Z'
 except FileNotFoundError:
  return False

try:
 while alive(COMPUTE_PID):
  completed=[f'ilp_alpha_{alpha:.2f}' for alpha in [0.25,0.5,0.75,1.0] if (ROOT/f'process_models/ilp/ilp_alpha_{alpha:.2f}.pnml').exists()]
  if (ROOT/'process_models/split/split_default.pnml').exists(): completed.append('split_default')
  status('running',stage='ILP/Split discovery and token evaluation',exported_new_models=completed,total_new_models=5)
  time.sleep(10)
 import pandas as pd
 summary=pd.read_csv(OUT/'evaluation_summary.csv')
 models=pd.read_csv(ROOT/'process_models/model_summary.csv')
 traces=pd.read_csv(OUT/'trace_fitness_all.csv',dtype={'case_id':str},keep_default_na=False)
 assert len(summary)==28 and len(models)==28 and summary['model'].is_unique
 assert len(traces)==28*1050
 status('running',stage='Updating five-algorithm plots and model previews',total_models=28)
 shell=InteractiveShell.instance()
 notebook_path=ROOT/'data.ipynb'
 notebook=json.loads(notebook_path.read_text())
 selected=[c for c in notebook['cells'] if c['cell_type']=='code' and any(key in ''.join(c['source']) for key in [
  'def save_evaluation_plot(', 'Fitness–precision trade-off', 'Model quality across parameter values',
  'added_preview_root = Path.cwd()',
 ])]
 assert len(selected)==4
 for selected_cell in selected:
  source=''.join(selected_cell['source'])
  with capture_output() as captured:
   result=shell.run_cell(source,store_history=True)
  if result.error_before_exec or result.error_in_exec:
   print(captured.stdout,captured.stderr,flush=True)
   raise RuntimeError(f'Plotting cell failed: {selected_cell["id"]}')
  outputs=[]
  for name,value in [('stdout',captured.stdout),('stderr',captured.stderr)]:
   if value: outputs.append(dict(output_type='stream',name=name,text=value.splitlines(keepends=True)))
  for rich in captured.outputs: outputs.append(dict(output_type='display_data',data=rich.data,metadata=rich.metadata))
  current=json.loads(notebook_path.read_text())
  for cell in current['cells']:
   if cell.get('id')==selected_cell['id'] and ''.join(cell['source'])==source:
    cell.update(outputs=outputs,execution_count=max(c.get('execution_count') or 0 for c in current['cells'])+1)
  temp=notebook_path.with_suffix('.plots.tmp')
  temp.write_text(json.dumps(current,ensure_ascii=False,indent=1)+'\n')
  temp.replace(notebook_path)
 status('complete',total_models=28,trace_records=len(traces),new_models=summary.tail(5).to_dict('records'),plots_updated=True,notebook_updated=True)
 print('ILP/Split extension complete: 28 models, plots and notebook updated.',flush=True)
except BaseException as error:
 status('failed',error=f'{type(error).__name__}: {error}')
 traceback.print_exc()
 raise
