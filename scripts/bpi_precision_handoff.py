"""Retain in-flight legacy precision; stop legacy job only after it checkpoints."""
import json
from pathlib import Path
import signal
import subprocess
import time
import sys
sys.path.insert(0,str(Path(__file__).resolve().parent))
import bpi_pipeline as b
signal.signal(signal.SIGHUP,signal.SIG_IGN)
root=b.OUT/'parallel_results'
status=root/'precision_handoff_status.json'
checkpoint=root/'checkpoints/inductive_threshold_0.0.alignment.json'
while True:
    row=json.loads(checkpoint.read_text())
    if row.get('precision_status') in ('ok','error','not_applicable'):
        result=subprocess.run(['scancel','228798'],capture_output=True,text=True)
        b.atomic_json(status,dict(status='complete',updated_at=b.now(),precision_status=row['precision_status'],
            legacy_job='228798',replacement_job='228843',cancel_returncode=result.returncode,note='Current precision metric checkpointed before legacy job was cancelled; dependent precision-only job can now start.'))
        break
    query=subprocess.run(['squeue','-h','-j','228798','-o','%T'],capture_output=True,text=True)
    if not query.stdout.strip():
        b.atomic_json(status,dict(status='legacy_job_ended',updated_at=b.now(),note='Dependent precision-only job resumes from saved metrics.'))
        break
    b.atomic_json(status,dict(status='waiting_for_current_precision',updated_at=b.now(),legacy_job='228798',precision_status=row.get('precision_status')))
    time.sleep(2)
