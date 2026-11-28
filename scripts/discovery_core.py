"""Shared PM4Py discovery calls extracted from bpi_pipeline; no output/evaluation."""

from time import perf_counter


def discover_model(log, algorithm, parameters):
    import pm4py
    started = perf_counter()
    bpmn = None
    conversion_seconds = 0.0
    if algorithm == "inductive":
        result = pm4py.discover_petri_net_inductive(log, **parameters)
    elif algorithm == "heuristics":
        result = pm4py.discover_petri_net_heuristics(log, **parameters)
    elif algorithm == "ilp":
        result = pm4py.discover_petri_net_ilp(log, **parameters)
    elif algorithm == "alpha":
        result = pm4py.discover_petri_net_alpha(log, **parameters)
    elif algorithm == "split":
        bpmn = pm4py.discover_bpmn_split_miner(log, variant="classic", **parameters)
        discovery_seconds = perf_counter() - started
        conversion_started = perf_counter()
        result = pm4py.convert_to_petri_net(bpmn)
        conversion_seconds = perf_counter() - conversion_started
    else:
        raise ValueError(f"Unsupported discovery algorithm: {algorithm}")
    if algorithm != "split":
        discovery_seconds = perf_counter() - started
    return result, {"discovery_runtime": discovery_seconds, "conversion_runtime": conversion_seconds}, bpmn
