"""Refresh BPI notebook displays from remote CSVs every 60 seconds."""
import fcntl
import json
import os
from pathlib import Path
import signal
import sys
import time
sys.path.insert(0,str(Path(__file__).resolve().parent))
import bpi_pipeline as b
from bpi_alignment_merge import merge
import pandas as pd
from IPython.core.interactiveshell import InteractiveShell
from IPython.display import display
from IPython.utils.capture import capture_output
signal.signal(signal.SIGHUP,signal.SIG_IGN)
InteractiveShell.instance()
remote=b.OUT/'parallel_results'
lock=(remote/'preview.lock').open('a')
fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
path=b.ROOT/'BPI.ipynb'
while True:
    try:
        merge()
        snapshot=json.loads(path.read_text())
        updates={}
        for cell in snapshot['cells']:
            if not cell.get('metadata',{}).get('bpi_publish'):continue
            source=''.join(cell['source'])
            with capture_output() as captured:
                exec(compile(source,'bpi-preview-'+cell['id'],'exec'),dict(ROOT=b.ROOT,OUT=b.OUT,pd=pd,json=json,display=display))
            outputs=[]
            for name,content in [('stdout',captured.stdout),('stderr',captured.stderr)]:
                if content:outputs.append(dict(output_type='stream',name=name,text=content.splitlines(True)))
            for rich in captured.outputs:outputs.append(dict(output_type='display_data',data=rich.data,metadata=rich.metadata))
            updates[cell['id']]=(source,outputs)
        latest=json.loads(path.read_text())
        for cell in latest['cells']:
            if cell['id'] in updates and ''.join(cell['source'])==updates[cell['id']][0]:
                cell.update(outputs=updates[cell['id']][1],execution_count=1)
        tmp=path.with_suffix(f'.preview.{os.getpid()}.tmp')
        tmp.write_text(json.dumps(latest,ensure_ascii=False,indent=1)+'\n');tmp.replace(path)
        states=[json.loads((remote/f'{m}_status.json').read_text()) for m in ['token','alignment_split']]
        done=all(s.get('status') in ('complete','complete_with_errors','failed') for s in states)
        b.atomic_json(remote/'preview_status.json',dict(status='complete' if done else 'running',pid=os.getpid(),updated_at=b.now()))
        if done:break
    except Exception as error:
        print(f'[{b.now()}] Preview refresh error: {type(error).__name__}: {error}',flush=True)
    time.sleep(60)
