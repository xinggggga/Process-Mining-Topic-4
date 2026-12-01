"""Check scheduler arguments without submitting jobs or running discovery."""
import json
import os
from pathlib import Path
import shutil
import subprocess

from experiment_planning.planner import ROOT


def test_generation_submission_and_worker_have_no_time_limit(tmp_path):
    scripts = tmp_path/"scripts"
    scripts.mkdir()
    script = scripts/"submit_krater.sh"
    shutil.copyfile(ROOT/"scripts/submit_krater.sh", script)
    python = tmp_path/".venv/bin/python"
    python.parent.mkdir(parents=True)
    python.write_text("#!/bin/sh\nexit 0\n")
    python.chmod(0o755)
    binaries = tmp_path/"bin"
    binaries.mkdir()
    capture = tmp_path/"args.json"
    for name in ("sbatch", "srun"):
        stub = binaries/name
        stub.write_text('#!/usr/bin/env python3\nimport json,os,sys\nfrom pathlib import Path\nPath(os.environ["TASK_CAPTURE"]).write_text(json.dumps(sys.argv[1:]))\nprint("999")\n')
        stub.chmod(0o755)
    env = dict(os.environ, PATH=str(binaries)+os.pathsep+os.environ["PATH"], TASK_CAPTURE=str(capture))
    subprocess.run(["bash", str(script), "--test-only"], env=env, capture_output=True, check=True)
    arguments = json.loads(capture.read_text())
    assert "--time=UNLIMITED" in arguments
    assert "--test-only" in arguments
    assert "--timeout" not in arguments
    assert arguments[arguments.index("--execute")+2] == "8"
    insufficient = subprocess.run(["bash", str(script), "--test-only", "--workers", "8", "--cpus", "8"],
                                  env=env, capture_output=True)
    assert insufficient.returncode == 2
    env["SLURM_JOB_ID"] = "test-no-limit"
    # Old spool argument position is tolerated, but finite values are ignored.
    subprocess.run(["bash", str(script), "--execute", str(tmp_path), "2", "600", "", "14"],
                   env=env, capture_output=True, check=True)
    arguments = json.loads(capture.read_text())
    assert "--timeout" not in arguments
    assert str(tmp_path/"run.py") in arguments
    assert arguments[arguments.index("--workers")+1] == "2"


def test_evaluation_spool_forwards_metric_timeout(tmp_path):
    scripts=tmp_path/'scripts';scripts.mkdir()
    script=scripts/'submit_krater.sh'
    shutil.copyfile(ROOT/'scripts/submit_krater.sh',script)
    binaries=tmp_path/'bin';binaries.mkdir()
    stub=binaries/'srun'
    stub.write_text('#!/usr/bin/env python3\nimport os,json,sys\nfrom pathlib import Path\nPath(os.environ["TASK_CAPTURE"]).write_text(json.dumps(sys.argv[1:]))\n')
    stub.chmod(0o755)
    capture=tmp_path/'args.json'
    env=dict(os.environ,PATH=str(binaries)+os.pathsep+os.environ['PATH'],SLURM_JOB_ID='test',TASK_CAPTURE=str(capture))
    subprocess.run(['bash',str(script),'--execute',str(tmp_path),'4','unlimited','', '14',str(tmp_path/'models'),'true','true','600'],
                   env=env,capture_output=True,check=True)
    args=json.loads(capture.read_text())
    assert args[args.index('--metric-timeout')+1]=='600'
    assert args[args.index('--workers')+1]=='4'
    assert '--resume' in args
