"""Audit exact PNML bytes and labelled, marked Petri-net isomorphism.

Only the new report directory is written; source models/records are read-only.
"""
import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path

import networkx as nx


def model_graph(net, initial, final):
    """Encode arcs as labelled nodes to retain weights/types and parallel arcs."""
    graph = nx.DiGraph()
    objects = {}
    for place in net.places:
        node = len(objects)
        objects[place] = node
        graph.add_node(node, signature=json.dumps(
            ['place', int(initial.get(place, 0)), int(final.get(place, 0))]))
    for transition in net.transitions:
        node = len(objects)
        objects[transition] = node
        graph.add_node(node, signature=json.dumps(['transition', transition.label]))
    for arc in net.arcs:
        node = graph.number_of_nodes()
        graph.add_node(node, signature=json.dumps(
            ['arc', type(arc).__name__, int(arc.weight), arc.properties.get('arctype')]))
        graph.add_edge(objects[arc.source], node)
        graph.add_edge(node, objects[arc.target])
    # Refinement preserves isomorphism and avoids expensive searches among
    # initially indistinguishable places, silent transitions and arc nodes.
    colors = nx.get_node_attributes(graph, 'signature')
    for _ in range(graph.number_of_nodes()):
        refined = {}
        for node in graph:
            value = [colors[node], sorted(colors[n] for n in graph.predecessors(node)),
                     sorted(colors[n] for n in graph.successors(node))]
            refined[node] = hashlib.sha256(json.dumps(value).encode()).hexdigest()
        stable = len(set(refined.values())) == len(set(colors.values()))
        colors = refined
        if stable:
            break
    nx.set_node_attributes(graph, colors, 'signature')
    return graph


def fingerprint(graph):
    """Candidate filter only: each match still requires exact isomorphism."""
    labels = tuple(sorted(Counter(nx.get_node_attributes(graph, 'signature').values()).items()))
    return (labels, nx.weisfeiler_lehman_graph_hash(graph, node_attr='signature', iterations=3))


def summarize(rows, field):
    sizes = Counter(row[field] for row in rows)
    return {'models': len(rows), 'unique_models': len(sizes),
            'duplicate_groups': sum(n > 1 for n in sizes.values()),
            'models_in_duplicate_groups': sum(n for n in sizes.values() if n > 1),
            'redundant_models': sum(n - 1 for n in sizes.values())}


def audit(source, output):
    from pm4py.objects.petri_net.importer import importer

    source, output = Path(source).resolve(), Path(output).resolve()
    if output.exists():
        raise ValueError('Use a new report directory; existing reports are never overwritten')
    if output == source or source in output.parents:
        raise ValueError('Reports must be outside the source experiment directory')
    with (source / 'records/results.csv').open(newline='') as stream:
        records = list(csv.DictReader(stream))
    rows, candidates, representatives, byte_ids = [], defaultdict(list), {}, {}
    for record in records:
        if record.get('status') != 'completed' or not record.get('model_file'):
            continue
        path = source / record['model_file']
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        expected = record.get('model_hash', '').removeprefix('sha256:')
        if expected and expected != digest:
            raise ValueError(f'Model hash mismatch: {path}')
        net, initial, final = importer.apply(str(path))
        graph = model_graph(net, initial, final)
        key = fingerprint(graph)
        group = None
        for candidate in candidates[key]:
            if nx.vf2pp_is_isomorphic(graph, representatives[candidate], node_label='signature'):
                group = candidate
                break
        if group is None:
            group = f'S{len(representatives) + 1:04d}'
            representatives[group] = graph
            candidates[key].append(group)
        byte_group = byte_ids.setdefault(digest, f'B{len(byte_ids) + 1:04d}')
        rows.append({k: record.get(k, '') for k in
                     ('dataset', 'algorithm', 'variant', 'parameters', 'model_file')} |
                    {'byte_group': byte_group, 'structural_group': group, 'sha256': digest,
                     'places': len(net.places), 'transitions': len(net.transitions), 'arcs': len(net.arcs)})
        if len(rows) % 10 == 0:
            print(f'Checked {len(rows)} models; {len(representatives)} unique structures', flush=True)
    if not rows:
        raise ValueError('No completed models found')
    for field in ('byte_group', 'structural_group'):
        counts = Counter(row[field] for row in rows)
        for row in rows:
            row[field + '_size'] = counts[row[field]]
    summary = {'source': str(source), 'method':
               'Exact directed graph isomorphism preserving activity labels (including tau), '
               'arc multiplicity/type/weight and initial/final token counts; '
               'ignores node IDs, names and layout. WL hashes only filter candidates. '
               'Behavioural equivalence of non-isomorphic nets is not tested.',
               'byte_identity': summarize(rows, 'byte_group'),
               'structural_identity': summarize(rows, 'structural_group'),
               'by_dataset': {dataset: summarize([r for r in rows if r['dataset'] == dataset],
                                                 'structural_group')
                              for dataset in sorted({r['dataset'] for r in rows})}}
    groups = defaultdict(list)
    for row in rows:
        groups[row['structural_group']].append(row)
    duplicate_groups = {group: members for group, members in groups.items() if len(members) > 1}
    output.mkdir(parents=True)
    for filename, selected in [('all_models.csv', rows),
                               ('duplicates.csv', [r for r in rows if r['structural_group_size'] > 1])]:
        with (output / filename).open('w', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(selected)
    for filename, value in [('summary.json', summary), ('duplicate_groups.json', duplicate_groups)]:
        (output / filename).write_text(json.dumps(value, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--models', required=True, help='Experiment containing records/results.csv')
    parser.add_argument('--output', required=True, help='New report directory outside the experiment')
    args = parser.parse_args()
    audit(args.models, args.output)
