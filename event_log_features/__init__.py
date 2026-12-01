"""Single-pass event-log features; trace order is the stored event order."""

from collections import Counter
from math import fsum, log2
from time import perf_counter
import xml.etree.ElementTree as ET

EXTRACTOR_VERSION = "2"
REFERENCES = {
    "meta_learning_2021": {"title": "Using Meta-learning to Recommend Process Discovery Methods", "year": 2021,
                           "url": "https://arxiv.org/abs/2103.12874"},
    "proreco_2024": {"title": "ProReco: A Process Discovery Recommender System", "year": 2024,
                     "url": "https://doi.org/10.1007/978-3-031-61000-4_11"},
}
_FORMULAS = {
    "num_traces": "N: total number of traces, including empty traces",
    "num_events": "E: total number of events",
    "num_activities": "Number of distinct activity labels",
    "num_variants": "K: number of distinct ordered activity sequences",
    "variant_ratio": "K / N",
    "trace_length_mean": "E / N",
    "trace_length_min": "min(trace lengths)",
    "trace_length_max": "max(trace lengths)",
    "top_variant_share": "max(f_i) / N",
    "top_5pct_variants_share": "sum(sorted(f_i, descending)[:int(K * 0.05)]) / N",
    "top_10pct_variants_share": "sum(sorted(f_i, descending)[:int(K * 0.10)]) / N",
    "trace_entropy": "-sum((f_i / N) * log2(f_i / N)); unit: bits",
    "dfg_num_edges": "M: number of distinct directed adjacent activity pairs, including self-loops; no cross-trace edges",
    "dfg_density": "M / A**2, where A is the number of all distinct activities; includes possible self-loops; 0 if A=0",
    "dfg_avg_degree": "2*M / A: mean unweighted in-degree + out-degree over all activities; self-loop contributes 2; 0 if A=0",
    "dfg_max_degree": "Maximum unweighted in-degree + out-degree over all activities; self-loop contributes 2; 0 if A=0",
    "dfg_edge_entropy": "-sum((w_e / W) * log2(w_e / W)), W=sum(edge frequencies); bits; 0 if W=0",
}
# DFG conventions are explicit project definitions, not attributed to the papers.
FEATURE_DEFINITIONS = {name: {"definition": formula,
                              "references": [] if name.startswith("dfg_") else list(REFERENCES)}
                       for name, formula in _FORMULAS.items()}


class EmptyEventLogError(ValueError):
    """A log with no traces has undefined ratios and length statistics."""


def extract_dfg_features(activities, edge_frequencies):
    """Summarize a directed DFG including self-loops and isolated activities.

    Edges carry occurrence counts for entropy. Degrees and density count each
    distinct relation once, independently of its occurrence count.
    """
    num_activities = len(activities)
    num_edges = len(edge_frequencies)
    degrees = Counter()
    for source, target in edge_frequencies:
        degrees[source] += 1
        degrees[target] += 1
    total = sum(edge_frequencies.values())
    return {
        "dfg_num_edges": num_edges,
        "dfg_density": num_edges / num_activities**2 if num_activities else 0.0,
        "dfg_avg_degree": 2 * num_edges / num_activities if num_activities else 0.0,
        "dfg_max_degree": max(degrees.values(), default=0),
        "dfg_edge_entropy": fsum(-(w / total) * log2(w / total)
                                  for w in edge_frequencies.values()) if total else 0.0,
    }


def extract_features(traces):
    """Consume an iterable of activity sequences exactly once.

    Runtime covers the shared scan and feature calculation; it is not an
    independent per-feature benchmark. Strings must be supplied as labels.
    """
    started = perf_counter()
    variants, activities = Counter(), set()
    edge_frequencies = Counter()
    n = events = 0
    minimum, maximum = None, 0
    for trace in traces:
        sequence = tuple(trace)
        if any(not isinstance(activity, str) for activity in sequence):
            raise ValueError("Every event must have a string activity label")
        variants[sequence] += 1
        activities.update(sequence)
        edge_frequencies.update(zip(sequence, sequence[1:]))
        length = len(sequence)
        n += 1
        events += length
        minimum = length if minimum is None else min(minimum, length)
        maximum = max(maximum, length)
    if n == 0:
        raise EmptyEventLogError("Event log contains no traces")
    frequencies = sorted(variants.values(), reverse=True)
    k = len(frequencies)
    features = {
        "num_traces": n, "num_events": events, "num_activities": len(activities),
        "num_variants": k, "variant_ratio": k / n,
        "trace_length_mean": events / n, "trace_length_min": minimum, "trace_length_max": maximum,
        "top_variant_share": frequencies[0] / n,
        "top_5pct_variants_share": sum(frequencies[:int(k * 0.05)]) / n,
        "top_10pct_variants_share": sum(frequencies[:int(k * 0.10)]) / n,
        "trace_entropy": fsum(-(f / n) * log2(f / n) for f in frequencies),
    }
    features.update(extract_dfg_features(activities, edge_frequencies))
    return {"features": features, "extraction_runtime_seconds": perf_counter() - started}


def iter_xes_traces(path, activity_key="concept:name"):
    """Stream XES traces without reordering events or retaining the XML tree.

    Only direct event attributes define activity labels. XES global event
    defaults are respected. Missing labels without a default are errors.
    """
    stack, sequence = [], None
    default = None
    with open(path, "rb") as stream:
        for action, element in ET.iterparse(stream, events=("start", "end")):
            tag = element.tag.rsplit("}", 1)[-1]
            if action == "start":
                if not stack and tag != "log":
                    raise ValueError("Expected an XES log root")
                stack.append(element)
                if tag == "trace" and len(stack) == 2:
                    sequence = []
                continue
            parent = stack[-2] if len(stack) > 1 else None
            parent_tag = parent.tag.rsplit("}", 1)[-1] if parent is not None else None
            if tag == "global" and parent_tag == "log" and element.get("scope") == "event":
                for attribute in element:
                    if attribute.get("key") == activity_key:
                        default = attribute.get("value")
            elif tag == "event" and parent_tag == "trace":
                label = default
                for attribute in element:
                    if attribute.get("key") == activity_key:
                        label = attribute.get("value")
                if label is None:
                    raise ValueError(f"Event missing activity attribute {activity_key!r}")
                sequence.append(label)
            elif tag == "trace" and parent_tag == "log":
                yield sequence
                sequence = None
            # Keep event/global attributes until their enclosing element ends.
            if parent_tag in ("log", "trace"):
                parent.remove(element)
                element.clear()
            stack.pop()
