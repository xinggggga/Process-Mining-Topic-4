"""PNML structural integrity and exact byte-level content addressing."""

from pathlib import Path
import uuid

from experiment_planning.storage import content_hash
from experiment_planning.validation import require
from .store import publish


def inspect_model(path):
    import pm4py
    path = Path(path)
    require(path.is_file(), f"Model file is missing: {path}")
    net, initial, final = pm4py.read_pnml(str(path))
    require(bool(net.places), f"PNML has no places: {path}")
    for name, marking in (("initial", initial), ("final", final)):
        require(bool(marking), f"Missing {name} marking: {path}")
        require(all(place in net.places and type(tokens) is int and tokens > 0
                    for place, tokens in marking.items()), f"Invalid {name} marking: {path}")
    require(all(((arc.source in net.places and arc.target in net.transitions) or
                 (arc.source in net.transitions and arc.target in net.places))
                and type(arc.weight) is int and arc.weight > 0 for arc in net.arcs), f"Invalid PNML arcs: {path}")
    digest = content_hash(path)
    return {"model_id": "model_" + digest.split(":")[1], "model_hash": digest,
            "model_path": str(path.resolve()), "places": len(net.places),
            "transitions": len(net.transitions), "arcs": len(net.arcs),
            "initial_marking": {p.name: int(n) for p, n in initial.items()},
            "final_marking": {p.name: int(n) for p, n in final.items()}}


def valid_record(row):
    try:
        model = inspect_model(row["model_path"])
        require(model["model_hash"] == row["model_hash"] and model["model_id"] == row["model_id"],
                "Model content no longer matches its recorded identity")
        return True, None
    except Exception as error:
        return False, f"{type(error).__name__}: {error}"


def import_model(store, source, experiment=None):
    before = inspect_model(source)
    if experiment is not None and store.context.get("readable_model_root"):
        from .reporting import model_relative_path
        from model_evaluation.io import atomic_write
        path = Path(store.context["readable_model_root"]).parent/model_relative_path(experiment)
        atomic_write(path, Path(source).read_bytes())
        return inspect_model(path)
    path = store.base / "models" / f"{before['model_id']}.pnml"
    if path.exists() and content_hash(path) != before["model_hash"]:
        # Keep tampered bytes for investigation; publish recovery at a new path.
        # Model identity still derives solely from bytes, never the pathname.
        path = store.base / "models/recovered" / f"{before['model_id']}_{uuid.uuid4().hex}.pnml"
    publish(path, Path(source).read_bytes())
    result = inspect_model(path)
    require(result["model_hash"] == before["model_hash"], "Model changed during atomic publication")
    return result
