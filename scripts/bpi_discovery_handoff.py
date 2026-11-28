"""Allow original discovery to finish, then hand evaluation to remote Slurm jobs.

Never signal the original worker while it is discovering a model.
"""
import json
import os
from pathlib import Path
import signal
import socket
import sys
import time
sys.path.insert(0,str(Path(__file__).resolve().parent))
import bpi_pipeline as b
signal.signal(signal.SIGHUP,signal.SIG_IGN)
path=b.OUT/'job_status.json'
original=json.loads(path.read_text())
pid=original['pid']
if original['host']!=socket.gethostname():raise RuntimeError('Run on the discovery host')
status_path=b.OUT/'handoff_status.json'
while True:
    current=json.loads(path.read_text())
    if current['pid']!=pid:raise RuntimeError('Discovery PID changed; refusing to signal another worker')
    proc=Path(f'/proc/{pid}/cmdline')
    if not proc.exists():
        b.atomic_json(status_path,dict(status='original_exited',updated_at=b.now(),pid=os.getpid()))
        break
    if b'bpi_pipeline.py' not in proc.read_bytes():raise RuntimeError('PID is no longer BPI worker')
    if current.get('phase') in ('token','alignment'):
        remote=[]
        for method in ['token','alignment']:
            remote_path=b.OUT/'parallel_results'/f'{method}_status.json'
            if not remote_path.exists():raise RuntimeError('Remote worker has not started; leave original intact')
            state=json.loads(remote_path.read_text())
            if state.get('status')=='failed':raise RuntimeError('Remote worker failed; leave original intact')
            remote.append(state['slurm_job_id'])
        # All discovery results were checkpointed before entering token phase.
        # Remote evaluations write a separate directory, so no in-flight CSV conflicts.
        os.kill(pid,signal.SIGTERM)
        for _ in range(50):
            if not proc.exists():break
            time.sleep(.1)
        if proc.exists():raise RuntimeError('Original worker did not terminate; no second signal sent')
        current.update(status='discovery_complete_evaluation_delegated',phase='discovery_complete',
            updated_at=b.now(),evaluation_jobs=remote,note='All available models saved; token and alignment evaluation delegated to Slurm. Original worker stopped only after discovery phase ended.')
        b.atomic_json(path,current)
        b.atomic_json(status_path,dict(status='complete',updated_at=b.now(),pid=os.getpid(),discovery_pid=pid,evaluation_jobs=remote))
        print('Discovery finished; redundant local evaluation stopped, remote jobs continue.',flush=True)
        break
    if current.get('status') not in ('running',):
        b.atomic_json(status_path,dict(status='original_finished',updated_at=b.now(),pid=os.getpid(),original_status=current.get('status')))
        break
    b.atomic_json(status_path,dict(status='waiting_for_discovery',updated_at=b.now(),pid=os.getpid(),discovery_pid=pid,model=current.get('model')))
    time.sleep(2)
