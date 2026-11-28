"""PM4Py parameter contracts. No discovery functions are invoked here.

Contracts refer to public discovery wrappers in PM4Py 2.7.23.12. Public
heuristics names differ from the internal Parameters enum; do not mix them.
Adding an algorithm or changing adapter semantics requires review here and an
IMPLEMENTATION_VERSION bump, independently of the generic sampling engine.
"""

from importlib.metadata import version
from inspect import signature

from .validation import boolean, number, require


SPECS = {
    "inductive": {
        "function": "discover_petri_net_inductive", "variants": ["auto", "IM", "IMf"],
        "defaults": {"noise_threshold": 0.0, "disable_fallthroughs": False},
        "bounds": {"noise_threshold": (0.0, 1.0)},
    },
    "heuristics": {
        "function": "discover_petri_net_heuristics", "variants": ["classic"],
        "defaults": {"dependency_threshold": 0.5, "and_threshold": 0.65,
                     "loop_two_threshold": 0.5},
        "bounds": {"dependency_threshold": (-1.0, 1.0),
                   "and_threshold": (0.0, 1.0), "loop_two_threshold": (0.0, 1.0)},
    },
    "ilp": {
        "function": "discover_petri_net_ilp", "variants": ["classic"],
        "defaults": {"alpha": 1.0}, "bounds": {"alpha": (0.0, 1.0)},
    },
    "alpha": {
        "function": "discover_petri_net_alpha", "variants": ["classic"],
        "defaults": {}, "bounds": {},
    },
    "split": {
        "function": "discover_bpmn_split_miner", "variants": ["classic"],
        "defaults": {"epsilon": 0.1, "eta": 0.4, "minimize_or_joins": True},
        "bounds": {"epsilon": (0.0, 1.0), "eta": (0.0, 1.0)},
    },
}


def specification(algorithm_id, variant):
    require(algorithm_id in SPECS, f"{algorithm_id}: no registered planning adapter")
    spec = SPECS[algorithm_id]
    require(variant in spec["variants"],
            f"{algorithm_id}: unsupported variant {variant!r}; expected {spec['variants']}")
    return spec


def validate_parameter(algorithm_id, name, value):
    spec = SPECS[algorithm_id]
    where = f"{algorithm_id}.{name}"
    require(name in spec["defaults"], f"{where}: unsupported parameter")
    if type(spec["defaults"][name]) is bool:
        boolean(value, where)
    else:
        number(value, where)
        low, high = spec["bounds"][name]
        require(low <= value <= high, f"{where}: expected a value in [{low}, {high}]")


def effective_parameters(algorithm_id, variant, overrides):
    spec = specification(algorithm_id, variant)
    require(isinstance(overrides, dict), f"{algorithm_id}: parameters must be a mapping")
    for key, value in overrides.items():
        validate_parameter(algorithm_id, key, value)
    result = spec["defaults"] | overrides
    if algorithm_id == "inductive":
        threshold = result["noise_threshold"]
        require(variant != "IM" or threshold == 0,
                "inductive.IM: noise_threshold must be 0 (IM does not filter noise)")
        # Match the existing public wrapper; IMf at zero is not that wrapper's behavior.
        require(variant != "IMf" or threshold > 0,
                "inductive.IMf: noise_threshold must be > 0; use auto or IM for zero")
    return result


def effective_variant(algorithm_id, variant, parameters):
    if algorithm_id == "inductive" and variant == "auto":
        return "IMf" if parameters["noise_threshold"] > 0 else "IM"
    return variant


def check_installed_contracts():
    """Fail closed on upgrades until the parameter semantics have been reviewed."""
    installed = version("pm4py")
    require(installed == "2.7.23.12",
            f"PM4Py {installed}: adapters validated for 2.7.23.12; review contracts before upgrading")
    import pm4py
    for name, spec in SPECS.items():
        parameters = signature(getattr(pm4py, spec["function"])).parameters
        for key, default in spec["defaults"].items():
            require(key in parameters and parameters[key].default == default,
                    f"{name}.{key}: installed PM4Py signature differs from adapter contract")
    return installed
