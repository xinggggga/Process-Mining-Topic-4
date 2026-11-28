"""YAML loading, dataset registry, and algorithm-independent sampling."""

from importlib.metadata import version
from itertools import product, islice
from pathlib import Path
import re

import yaml

from . import GENERATOR_VERSION, IMPLEMENTATION_VERSION
from .adapters import (check_installed_contracts, effective_parameters,
                       effective_variant, specification, validate_parameter)
from .storage import content_hash, normalize, stable_id
from .validation import ConfigurationError, boolean, fields, identifier, number, require


class UniqueKeyLoader(yaml.SafeLoader):
    pass


def _mapping(loader, node, deep=False):
    result = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        require(isinstance(key, str), "YAML mapping keys must be strings")
        require(key not in result, f"Duplicate YAML key: {key}")
        result[key] = loader.construct_object(value_node, deep=deep)
    return result


UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _mapping)


def load_yaml(path, key):
    try:
        with Path(path).open() as stream:
            document = yaml.load(stream, Loader=UniqueKeyLoader)
    except (OSError, yaml.YAMLError) as error:
        raise ConfigurationError(f"{path}: {error}") from error
    fields(document, ["schema_version", key], where=str(path))
    require(type(document["schema_version"]) is int and document["schema_version"] == 1,
            f"{path}: schema_version must be 1")
    require(isinstance(document[key], list), f"{path}: {key} must be a list")
    return document


def dataset_registry(path, root):
    document = load_yaml(path, "datasets")
    seen, rows = set(), []
    for entry in document["datasets"]:
        fields(entry, ["dataset_id", "file_path", "dataset_family", "domain", "split", "enabled"],
               where="dataset")
        dataset_id = entry["dataset_id"]
        identifier(dataset_id, "dataset_id")
        require(dataset_id not in seen, f"Duplicate dataset_id: {dataset_id}")
        seen.add(dataset_id)
        identifier(entry["dataset_family"], f"{dataset_id}.dataset_family")
        require(isinstance(entry["domain"], str) and entry["domain"].strip(),
                f"{dataset_id}.domain must be a nonempty string")
        require(entry["split"] in ("train", "test"), f"{dataset_id}.split must be train or test")
        boolean(entry["enabled"], f"{dataset_id}.enabled")
        file_path = entry["file_path"]
        require(file_path is None or (isinstance(file_path, str) and file_path.strip()),
                f"{dataset_id}.file_path must be a path or null")
        resolved = (Path(root) / file_path).resolve() if file_path else None
        require(resolved is None or resolved.suffix.lower() == ".xes",
                f"{dataset_id}: file_path must refer to an XES file")
        available = resolved is not None and resolved.is_file()
        require(not entry["enabled"] or available,
                f"{dataset_id}: enabled dataset has no available XES file: {file_path}")
        rows.append(entry | {"available": available,
                             "dataset_content_hash": content_hash(resolved) if available else None})
    rows.sort(key=lambda row: row["dataset_id"])
    payload = {"schema_version": 1, "validation": "passed", "datasets": rows}
    return payload | {"registry_version": stable_id("datasets", payload)}


def _validate_search(algorithm_id, search):
    require(isinstance(search, dict), f"{algorithm_id}.search_space must be a mapping")
    for name, dimension in search.items():
        fields(dimension, [], ["values", "min", "max", "grid_points", "enabled"],
               where=f"{algorithm_id}.{name} search space")
        boolean(dimension.get("enabled", True), f"{algorithm_id}.{name}.enabled")
        if "values" in dimension:
            require(set(dimension) <= {"values", "enabled"},
                    f"{algorithm_id}.{name}: values cannot be mixed with range fields")
            require(isinstance(dimension["values"], list) and dimension["values"],
                    f"{algorithm_id}.{name}: values must be a nonempty list")
            for value in dimension["values"]:
                validate_parameter(algorithm_id, name, value)
        else:
            require("min" in dimension and "max" in dimension,
                    f"{algorithm_id}.{name}: specify values or both min and max")
            for key in ("min", "max"):
                number(dimension[key], f"{algorithm_id}.{name}.{key}")
                validate_parameter(algorithm_id, name, dimension[key])
            require(dimension["min"] < dimension["max"],
                    f"{algorithm_id}.{name}: min must be less than max")
            if "grid_points" in dimension:
                require(type(dimension["grid_points"]) is int and dimension["grid_points"] >= 2,
                        f"{algorithm_id}.{name}: grid_points must be an integer >= 2")


def _samples(entry):
    strategy = entry["sampling_strategy"]
    search = {key: dimension for key, dimension in sorted(entry["search_space"].items())
              if dimension.get("enabled", True)}
    if strategy == "default" or not search or entry["sampling_budget"] == 0:
        return []
    budget = entry["sampling_budget"]
    if strategy == "grid":
        dimensions = []
        for key, dimension in search.items():
            if "values" in dimension:
                values = dimension["values"]
            else:
                require("grid_points" in dimension,
                        f"{entry['algorithm_id']}.{key}: grid sampling requires grid_points")
                from decimal import Decimal
                low, high = Decimal(str(dimension["min"])), Decimal(str(dimension["max"]))
                count = dimension["grid_points"]
                values = [float(low + (high - low) * i / (count - 1)) for i in range(count)]
            dimensions.append(values)
        # Lexicographic order makes a larger budget preserve the grid prefix.
        return [dict(zip(search, values)) for values in islice(product(*dimensions), budget)]
    from scipy.stats import qmc
    points = qmc.LatinHypercube(d=len(search), rng=entry["random_seed"]).random(budget)
    samples = []
    for point in points:
        result = {}
        for (key, dimension), coordinate in zip(search.items(), point):
            if "values" in dimension:
                values = dimension["values"]
                result[key] = values[min(int(coordinate * len(values)), len(values) - 1)]
            else:
                result[key] = dimension["min"] + float(coordinate) * (dimension["max"] - dimension["min"])
        samples.append(result)
    return samples


def algorithm_configurations(path):
    document = load_yaml(path, "algorithms")
    pm4py_version = check_installed_contracts()
    rows, summaries, seen_algorithms = {}, [], set()
    for entry in document["algorithms"]:
        fields(entry, ["algorithm_id", "variant", "enabled", "default_parameters", "search_space",
                       "sampling_strategy", "sampling_budget", "random_seed"],
               ["configurations", "excluded_configuration_ids"], where="algorithm")
        algorithm_id = entry["algorithm_id"]
        identifier(algorithm_id, "algorithm_id")
        require(algorithm_id not in seen_algorithms, f"Duplicate algorithm_id: {algorithm_id}")
        seen_algorithms.add(algorithm_id)
        specification(algorithm_id, entry["variant"])
        boolean(entry["enabled"], f"{algorithm_id}.enabled")
        defaults = effective_parameters(algorithm_id, entry["variant"], entry["default_parameters"])
        _validate_search(algorithm_id, entry["search_space"])
        require(entry["sampling_strategy"] in ("default", "grid", "lhs"),
                f"{algorithm_id}: sampling_strategy must be default, grid, or lhs")
        require(type(entry["sampling_budget"]) is int and entry["sampling_budget"] >= 0,
                f"{algorithm_id}: sampling_budget must be a nonnegative integer")
        require(type(entry["random_seed"]) is int and entry["random_seed"] >= 0,
                f"{algorithm_id}: random_seed must be a nonnegative integer")
        explicit = entry.get("configurations", [])
        require(isinstance(explicit, list), f"{algorithm_id}.configurations must be a list")
        disabled, candidates = set(), [(defaults, "default")]

        def record(parameters):
            effective = normalize(effective_parameters(algorithm_id, entry["variant"], defaults | parameters))
            variant = effective_variant(algorithm_id, entry["variant"], effective)
            identity = {"algorithm_id": algorithm_id, "variant": variant, "hyperparameters": effective}
            return identity | {"configuration_id": stable_id("cfg", identity)}

        for item in explicit:
            fields(item, ["parameters", "enabled"], where=f"{algorithm_id}.configurations")
            boolean(item["enabled"], f"{algorithm_id} configuration enabled")
            require(isinstance(item["parameters"], dict), f"{algorithm_id}: parameters must be a mapping")
            configuration = record(item["parameters"])
            if not item["enabled"]:
                disabled.add(configuration["configuration_id"])
            else:
                candidates.append((configuration["hyperparameters"], "explicit"))
        exclusions = entry.get("excluded_configuration_ids", [])
        require(isinstance(exclusions, list) and all(isinstance(item, str) and re.fullmatch(r"cfg_[0-9a-f]{64}", item)
                                                    for item in exclusions),
                f"{algorithm_id}: excluded_configuration_ids must be a list of full configuration IDs (cfg_ and 64 hex digits)")
        disabled.update(exclusions)
        candidates.extend((defaults | sample, entry["sampling_strategy"]) for sample in _samples(entry))
        local, duplicates = {}, 0
        for parameters, source in candidates:
            configuration = record(parameters)
            configuration_id = configuration["configuration_id"]
            if configuration_id in local:
                duplicates += 1
                local[configuration_id]["sources"] = sorted(set(local[configuration_id]["sources"] + [source]))
            else:
                local[configuration_id] = configuration | {"sources": [source]}
        active = {key: row for key, row in local.items() if key not in disabled and entry["enabled"]}
        rows.update(active)
        summaries.append({"algorithm_id": algorithm_id, "variant": entry["variant"],
                          "enabled": entry["enabled"], "sampling_strategy": entry["sampling_strategy"],
                          "sampling_budget": entry["sampling_budget"],
                          "configuration_count": len(active), "duplicate_count": duplicates,
                          "excluded_count": sum(key in disabled for key in local)})
    payload = {
        "schema_version": 1, "generator_version": GENERATOR_VERSION,
        "discovery_implementation_version": IMPLEMENTATION_VERSION,
        "pm4py_version": pm4py_version, "scipy_version": version("scipy"),
        "numpy_version": version("numpy"),
        "validation": "passed", "source_configuration": normalize(document),
        "algorithms": sorted(summaries, key=lambda row: row["algorithm_id"]),
        "configurations": [rows[key] for key in sorted(rows)],
    }
    return payload | {"configuration_version": stable_id("configset", payload)}
