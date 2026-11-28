"""Remeasure missing Sepsis discovery timings without replacing evaluated models."""
import csv
import fcntl
import json
import math
import os
import traceback
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "process_models/evaluation/discovery_remeasurement"
OUT.mkdir(parents=True, exist_ok=True)
LOCK = (OUT / "job.lock").open("a")
fcntl.flock(LOCK, fcntl.LOCK_EX | fcntl.LOCK_NB)


def atomic_text(path, text):
    temporary = path.with_name(path.name + f".{os.getpid()}.tmp")
    temporary.write_text(text)
    temporary.replace(path)


def save_json(path, value):
    atomic_text(path, json.dumps(value, indent=2, ensure_ascii=False) + "\n")


def status(stage, **extra):
    value = dict(status=stage, pid=os.getpid(), updated_at=datetime.now(timezone.utc).isoformat(), **extra)
    save_json(OUT / "status.json", value)
    print(json.dumps(value), flush=True)


def update_csv(path, miner, parameter, result):
    if not path.exists():
        return
    with path.open() as handle:
        reader = csv.DictReader(handle)
        fields = reader.fieldnames
        rows = list(reader)
    name = "split_default" if miner == "split" else f"ilp_alpha_{parameter:.2f}"
    for row in rows:
        matches = row.get("model") == name if "model" in fields else (
            row.get("miner") == miner and (miner == "split" or float(row["threshold"]) == parameter))
        if not matches:
            continue
        for key in ("discovery_seconds", "conversion_seconds", "discovery_timing_status"):
            if key in fields:
                row[key] = str(result[key])
        if "discovery_and_evaluation_seconds" in fields:
            row["discovery_and_evaluation_seconds"] = str(result["discovery_seconds"] + float(row["fitness_runtime"]) + float(row["precision_runtime"]))
    temporary = path.with_name(path.name + f".{os.getpid()}.tmp")
    with temporary.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fields)
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def update_notebook():
    import pandas as pd
    from IPython.core.interactiveshell import InteractiveShell
    shell = InteractiveShell.instance()
    path = ROOT / "sepsis.ipynb"
    notebook = json.loads(path.read_text())
    for cell in notebook["cells"]:
        source = "".join(cell.get("source", []))
        if cell["cell_type"] == "code" and "summary_rows = []" in source and "for extra_miner" in source:
            frame = pd.read_csv(ROOT / "process_models/model_summary.csv").drop(columns=["pnml_file", "png_file"])
            data, metadata = shell.display_formatter.format(frame)
            cell["outputs"] = [dict(output_type="display_data", data=data, metadata=metadata)]
    atomic_text(path, json.dumps(notebook, ensure_ascii=False, indent=1) + "\n")


try:
    status("loading_log")
    import pm4py
    log = pm4py.read_xes(str(ROOT / "datasets/Sepsis Cases - Event Log_1_all/Sepsis Cases - Event Log.xes"))
    completed = []
    for miner, parameter in [("ilp", 0.25), ("ilp", 0.5), ("ilp", 0.75), ("split", None)]:
        name = "split_default" if miner == "split" else f"ilp_alpha_{parameter:.2f}"
        checkpoint = OUT / f"{name}.json"
        if checkpoint.exists():
            result = json.loads(checkpoint.read_text())
        else:
            status("running", model=name, completed=completed)
            start = perf_counter()
            if miner == "ilp":
                net, im, fm = pm4py.discover_petri_net_ilp(log, alpha=parameter)
                discovery_seconds = perf_counter() - start
                conversion_seconds = 0.0
            else:
                bpmn = pm4py.discover_bpmn_split_miner(log)
                discovery_seconds = perf_counter() - start
                start = perf_counter()
                net, im, fm = pm4py.convert_to_petri_net(bpmn)
                conversion_seconds = perf_counter() - start
                pm4py.write_bpmn(bpmn, str(OUT / f"{name}.bpmn"))
            pm4py.write_pnml(net, im, fm, str(OUT / f"{name}.pnml"))
            result = dict(model=name, discovery_seconds=discovery_seconds,
                          conversion_seconds=conversion_seconds,
                          discovery_timing_status="remeasured_discovery",
                          measured_at=datetime.now(timezone.utc).isoformat(),
                          note="Fresh discovery measurement; original evaluated model exports retained.")
            assert math.isfinite(discovery_seconds) and discovery_seconds > 0
            save_json(checkpoint, result)
        for path in [ROOT / "process_models/model_summary.csv", ROOT / "process_models/evaluation/evaluation_details.csv", ROOT / "process_models/evaluation/alignment/alignment_details.csv"]:
            update_csv(path, miner, parameter, result)
        completed.append(name)
        print(json.dumps(result), flush=True)
    update_notebook()
    status("complete", completed=completed)
except BaseException as error:
    status("failed", error=f"{type(error).__name__}: {error}")
    traceback.print_exc()
    raise
