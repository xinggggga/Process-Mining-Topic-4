"""Extract once per audited structure and retain every configuration mapping."""

from collections import Counter
import csv
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
from time import perf_counter

from model_evaluation.io import atomic_json, atomic_write
from . import EXTRACTOR_VERSION, FEATURE_DEFINITIONS, REFERENCES, CONVENTIONS, extract_features


def write_csv(path, rows):
    stream = io.StringIO(newline='')
    writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    atomic_write(path, stream.getvalue().encode())


def sha256(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def run(audit, output):
    from pm4py.objects.petri_net.importer import importer

    started = perf_counter()
    audit, output = Path(audit).resolve(), Path(output).resolve()
    summary_path, manifest_path = audit / 'summary.json', audit / 'all_models.csv'
    summary = json.loads(summary_path.read_text())
    source = Path(summary['source']).resolve()
    if output.exists():
        raise ValueError('Use a new output directory to preserve existing results')
    if any(output == base or base in output.parents for base in (source, audit)):
        raise ValueError('Output must be outside the model and audit directories')
    manifest_digest = sha256(manifest_path)
    summary_digest = sha256(summary_path)
    with manifest_path.open(newline='') as stream:
        members = list(csv.DictReader(stream))
    groups = {}
    paths = set()
    for row in members:
        group = row['structural_group']
        path = (source / row['model_file']).resolve()
        if source not in path.parents or path in paths:
            raise ValueError(f'Invalid or repeated source model: {path}')
        paths.add(path)
        if sha256(path) != row['sha256']:
            raise ValueError(f'Model changed since duplicate audit: {path}')
        groups.setdefault(group, []).append(row)
    if (len(members) != summary['structural_identity']['models'] or
            len(groups) != summary['structural_identity']['unique_models'] or not groups):
        raise ValueError('Audit manifest and summary counts disagree')
    counts = Counter(row['structural_group'] for row in members)
    if any(int(row['structural_group_size']) != counts[row['structural_group']] for row in members):
        raise ValueError('Invalid structural group sizes in audit manifest')
    results, mapping = [], []
    for group, rows in groups.items():
        representative = rows[0]
        path = source / representative['model_file']
        loaded = perf_counter()
        net, _, _ = importer.apply(str(path))
        load_runtime = perf_counter() - loaded
        extracted = perf_counter()
        features = extract_features(net)
        feature_runtime = perf_counter() - extracted
        if (features['num_places'], features['num_transitions'], features['num_arcs']) != tuple(
                int(representative[name]) for name in ('places', 'transitions', 'arcs')):
            raise ValueError(f'Model size disagrees with audit: {path}')
        result = {'structural_group': group, 'group_size': len(rows),
                  **{name: representative[name] for name in
                     ('dataset', 'algorithm', 'variant', 'parameters', 'model_file', 'sha256')},
                  **features, 'status': 'success',
                  'model_load_runtime_seconds': load_runtime,
                  'extraction_runtime_seconds': feature_runtime}
        results.append(result)
        mapping.extend({**row, 'representative_model_file': representative['model_file']} for row in rows)
        if len(results) % 50 == 0:
            print(f'Extracted {len(results)}/{len(groups)} unique structures', flush=True)
    # Check the audit and all models again before publishing a complete result.
    if sha256(manifest_path) != manifest_digest or sha256(summary_path) != summary_digest:
        raise ValueError('Duplicate audit changed during extraction')
    for row in members:
        if sha256(source / row['model_file']) != row['sha256']:
            raise ValueError(f"Model changed during extraction: {row['model_file']}")
    metadata = {
        'extractor_version': EXTRACTOR_VERSION,
        'extracted_at': datetime.now(timezone.utc).isoformat(),
        'source_models': str(source), 'duplicate_audit': str(audit),
        'audit_manifest_sha256': manifest_digest, 'audit_summary_sha256': summary_digest,
        'input_models': len(members), 'unique_structures': len(results),
        'num_features': len(FEATURE_DEFINITIONS),
        'by_dataset': dict(Counter(row['dataset'] for row in results)),
        'feature_definitions': FEATURE_DEFINITIONS, 'conventions': CONVENTIONS,
        'references': REFERENCES,
        'runtime_scope': 'Each extraction_runtime_seconds covers all 22 features together; '
                         'excludes PNML loading, hash verification and output. No per-feature runtime.',
        'total_runtime_seconds': perf_counter() - started,
        'models': results,
    }
    output.mkdir(parents=True)
    write_csv(output / 'results.csv', results)
    write_csv(output / 'model_mapping.csv', mapping)
    atomic_json(output / 'results.json', metadata)
    print(f"Saved {len(results)} structures x {len(FEATURE_DEFINITIONS)} features to {output}")
    return metadata
