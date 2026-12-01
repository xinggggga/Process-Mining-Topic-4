"""Known topology examples, Lassen ECaM fragments, and audited extraction."""
import csv
import json
import math

import pytest
from pm4py.objects.petri_net.obj import PetriNet, Marking
from pm4py.objects.petri_net.utils.petri_utils import add_arc_from_to
from pm4py.objects.petri_net.exporter import exporter

from process_model_features import extract_features, FEATURE_DEFINITIONS
from process_model_features.runner import run, sha256


def net_of(places, labels, edges):
    net = PetriNet('test')
    nodes = {name: PetriNet.Place(name) for name in places}
    net.places.update(nodes.values())
    for name, label in labels.items():
        node = PetriNet.Transition(name, label)
        nodes[name] = node
        net.transitions.add(node)
    for source, target in edges:
        add_arc_from_to(nodes[source], nodes[target], net)
    return net, nodes


def chain():
    return net_of(['p0', 'p1', 'p2'], {'a': 'A', 'b': 'A'},
                  [('p0', 'a'), ('a', 'p1'), ('p1', 'b'), ('b', 'p2')])


def test_all_22_features_on_linear_chain():
    features = extract_features(chain()[0])
    assert set(features) == set(FEATURE_DEFINITIONS)
    assert features == {
        'num_places': 3, 'num_transitions': 2, 'num_arcs': 4, 'num_nodes': 5,
        'num_visible_transitions': 2, 'num_silent_transitions': 0,
        'num_unique_labels': 1, 'silent_transition_ratio': 0.0,
        'duplicate_label_ratio': 0.5, 'model_density': 1/3,
        'connectivity_coefficient': 0.8, 'avg_in_degree': 0.8, 'max_in_degree': 1,
        'avg_out_degree': 0.8, 'max_out_degree': 1,
        'num_place_splits': 0, 'num_place_joins': 0,
        'num_transition_splits': 0, 'num_transition_joins': 0,
        'extended_cardoso': 2, 'cyclic_node_ratio': 0.0, 'num_cyclic_scc': 0,
    }


@pytest.mark.parametrize('postsets,expected', [
    ([('p1',), ('p2',), ('p3',)], 3),  # XOR, original paper Figure 1(a)
    ([('p1', 'p2', 'p3')], 1),  # AND, Figure 1(c)
    ([('p1',), ('p2',), ('p3',), ('p1', 'p2'), ('p1', 'p3'),
      ('p2', 'p3'), ('p1', 'p2', 'p3')], 7),  # OR, Figure 1(b)
    ([('p1',), ('p1',)], 1),  # repeated postset counted once
    ([(), ()], 1),  # empty postset counted once
])
def test_lassen_ecam(postsets, expected):
    labels = {f't{i}': None for i in range(len(postsets))}
    edges = []
    for i, outputs in enumerate(postsets):
        edges.append(('p0', f't{i}'))
        edges.extend((f't{i}', place) for place in outputs)
    net, _ = net_of(['p0', 'p1', 'p2', 'p3'], labels, edges)
    assert extract_features(net)['extended_cardoso'] == expected


def test_branching_counts_each_node_type():
    net, _ = net_of(['p0', 'p1', 'p2', 'p3'], {'a': 'A', 'b': 'B', 'c': None},
                    [('p0', 'a'), ('p0', 'b'), ('a', 'p1'), ('a', 'p2'),
                     ('b', 'p2'), ('p1', 'c'), ('p2', 'c'), ('c', 'p3')])
    f = extract_features(net)
    assert [f[k] for k in ('num_place_splits', 'num_place_joins',
                          'num_transition_splits', 'num_transition_joins')] == [1, 1, 1, 1]
    assert f['silent_transition_ratio'] == 1/3
    assert f['max_in_degree'] == f['max_out_degree'] == 2


def test_cycles_include_disconnected_components_and_isolates_in_denominator():
    net, _ = net_of(['p0', 'p1', 'isolated'], {'a': 'A', 'b': 'B', 'isolated_t': None},
                    [('p0', 'a'), ('a', 'p0'), ('p1', 'b'), ('b', 'p1')])
    f = extract_features(net)
    assert f['num_cyclic_scc'] == 2
    assert f['cyclic_node_ratio'] == 4/6


def test_weights_parallel_arcs_and_postsets():
    net, nodes = net_of(['p0', 'p1'], {'a': 'A'}, [('p0', 'a'), ('a', 'p1')])
    for arc in net.arcs:
        arc.weight = 5
    add_arc_from_to(nodes['p0'], nodes['a'], net, weight=7)
    f = extract_features(net)
    assert f['num_arcs'] == 3
    assert f['max_in_degree'] == f['max_out_degree'] == 2
    assert f['extended_cardoso'] == 1
    assert f['num_cyclic_scc'] == 0


def test_only_none_is_silent_and_zero_denominators_are_finite():
    net, _ = net_of([], {'a': None, 'b': '', 'c': 'tau', 'd': 'tau'}, [])
    f = extract_features(net)
    assert f['num_silent_transitions'] == 1
    assert f['num_visible_transitions'] == 3
    assert f['num_unique_labels'] == 2
    assert f['duplicate_label_ratio'] == 1/3
    for f in [f, extract_features(PetriNet('empty'))]:
        assert all(math.isfinite(v) for v in f.values())


def prepare_audit(tmp_path):
    source, audit = tmp_path/'models', tmp_path/'audit'
    source.mkdir()
    audit.mkdir()
    rows = []
    for i in range(3):
        net, nodes = chain()
        if i == 2:
            nodes['b'].label = 'B'
        path = source/f'{i}.pnml'
        exporter.apply(net, Marking({nodes['p0']: 1}), str(path),
                       final_marking=Marking({nodes['p2']: 1}))
        rows.append(dict(structural_group='S1' if i < 2 else 'S2',
                         structural_group_size=2 if i < 2 else 1, dataset='test',
                         algorithm='inductive', variant='IM', parameters='{}',
                         model_file=path.name, sha256=sha256(path), places=3, transitions=2, arcs=4))
    with (audit/'all_models.csv').open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    (audit/'summary.json').write_text(json.dumps(dict(source=str(source),
        structural_identity=dict(models=3, unique_models=2))))
    return source, audit


def test_extract_once_per_group_and_preserve_all_mappings(tmp_path, monkeypatch):
    import process_model_features.runner as runner
    source, audit = prepare_audit(tmp_path)
    calls = []
    def tracked(net):
        calls.append(net)
        return extract_features(net)
    monkeypatch.setattr(runner, 'extract_features', tracked)
    before = {p.name: sha256(p) for p in source.iterdir()}
    output = tmp_path/'features'
    metadata = run(audit, output)
    assert len(calls) == 2
    assert metadata['num_features'] == 22
    assert metadata['input_models'] == 3
    assert metadata['unique_structures'] == 2
    with (output/'results.csv').open() as stream:
        results = list(csv.DictReader(stream))
    with (output/'model_mapping.csv').open() as stream:
        mapping = list(csv.DictReader(stream))
    assert len(results) == 2 and len(mapping) == 3
    assert mapping[0]['representative_model_file'] == mapping[1]['representative_model_file']
    assert {p.name: sha256(p) for p in source.iterdir()} == before
    with pytest.raises(ValueError, match='new output directory'):
        run(audit, output)


def test_changed_model_rejected_before_output(tmp_path):
    source, audit = prepare_audit(tmp_path)
    (source/'1.pnml').write_text('changed')
    output = tmp_path/'features'
    with pytest.raises(ValueError, match='changed since duplicate audit'):
        run(audit, output)
    assert not output.exists()
