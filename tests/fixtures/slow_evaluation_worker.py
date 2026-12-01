"""Real subprocess tree used only to verify evaluation timeout termination."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from datetime import datetime,timezone

request=json.loads(Path(sys.argv[1]).read_text())
child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)'])
row={'evaluation_id':request['evaluation_id'],'experiment_id':request['experiment']['experiment_id'],
     'metric':request['metric'],'status':'running','value':None,'runtime':None,
     'metric_started_monotonic':time.perf_counter(),'started_at':datetime.now(timezone.utc).isoformat()}
p=Path(request['result_path']);p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(row))
(Path(request['root'])/f"timeout-{request['metric']}.json").write_text(json.dumps({'pid':os.getpid(),'child_pid':child.pid}))
time.sleep(60)
