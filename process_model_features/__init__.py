"""Structural Petri-net features; no reachability graph or replay required."""

from collections import Counter
import networkx as nx

EXTRACTOR_VERSION = '1'
REFERENCES = {
    'lassen_van_der_aalst': {
        'title': 'Complexity Metrics for Workflow Nets',
        'authors': 'Kristian Bisgaard Lassen and Wil M. P. van der Aalst',
        'url': 'https://www.vdaalst.rwth-aachen.de/publications/p497.pdf',
        'definition': 'Definition 13: ECaM(PN) = sum_{p in P} |{post(t) : t in post(p)}|',
    },
}
_FORMULAS = {
    'Size': {
        'num_places': '|P|', 'num_transitions': '|T|', 'num_arcs': '|F|',
        'num_nodes': '|P| + |T|',
    },
    'Activity': {
        'num_visible_transitions': 'V = number of transitions whose label is not None',
        'num_silent_transitions': 'S = number of transitions whose label is None',
        'num_unique_labels': 'L = number of distinct visible transition labels',
        'silent_transition_ratio': 'S / |T|',
        'duplicate_label_ratio': '(V - L) / V',
    },
    'Connectivity': {
        'model_density': '|F| / (2 * |P| * |T|)',
        'connectivity_coefficient': '|F| / (|P| + |T|)',
        'avg_in_degree': 'sum(in_degree(n) for n in P union T) / (|P| + |T|)',
        'max_in_degree': 'max(in_degree(n) for n in P union T)',
        'avg_out_degree': 'sum(out_degree(n) for n in P union T) / (|P| + |T|)',
        'max_out_degree': 'max(out_degree(n) for n in P union T)',
    },
    'Branching': {
        'num_place_splits': 'Number of places with out_degree > 1',
        'num_place_joins': 'Number of places with in_degree > 1',
        'num_transition_splits': 'Number of transitions with out_degree > 1',
        'num_transition_joins': 'Number of transitions with in_degree > 1',
    },
    'Complexity': {
        'extended_cardoso': 'sum(len({frozenset(post(t)) for t in post(p)}) for p in P)',
    },
    'Loop': {
        'cyclic_node_ratio': 'Number of nodes in cyclic SCCs / (|P| + |T|)',
        'num_cyclic_scc': 'Number of SCCs with >1 nodes or a self-loop',
    },
}
FEATURE_DEFINITIONS = {
    name: {'category': category, 'definition': formula,
           'references': ['lassen_van_der_aalst'] if name == 'extended_cardoso' else []}
    for category, features in _FORMULAS.items() for name, formula in features.items()
}
CONVENTIONS = {
    'zero_denominators': 'Ratios and means are 0 when the denominator is 0; empty maxima are 0.',
    'labels': 'Only label=None is silent; empty strings and visible labels named tau remain visible.',
    'degrees': 'Count arc objects, including parallel arcs, once each; arc weights do not multiply degrees.',
    'extended_cardoso': 'Count distinct transition output-place sets separately for every place, '
                        'including places of out-degree 1. Parallel arcs and weights do not change a postset. '
                        'A successor transition with no outputs contributes the empty set once. '
                        'Formula applied structurally, without requiring workflow-net soundness.',
    'cycles': 'SCCs of the directed Place/Transition topology, including disconnected and unreachable '
              'nodes; parallel arcs collapse for SCCs. These are structural cycles, not reachable markings.',
    'markings': 'Initial/final markings do not enter these 22 structural features.',
}


def extract_features(net):
    places, transitions = set(net.places), set(net.transitions)
    nodes = places | transitions
    if places & transitions:
        raise ValueError('Place and transition sets must be disjoint')
    incoming, outgoing = Counter(), Counter()
    graph = nx.DiGraph()
    graph.add_nodes_from(nodes)
    for arc in net.arcs:
        if not ((arc.source in places and arc.target in transitions) or
                (arc.source in transitions and arc.target in places)):
            raise ValueError('Arc must connect a place and a transition in this net')
        incoming[arc.target] += 1
        outgoing[arc.source] += 1
        graph.add_edge(arc.source, arc.target)
    p, t, a, n = len(places), len(transitions), len(net.arcs), len(nodes)
    labels = [transition.label for transition in transitions if transition.label is not None]
    visible, unique = len(labels), len(set(labels))
    postsets = {transition: frozenset(graph.successors(transition)) for transition in transitions}
    cardoso = sum(len({postsets[transition] for transition in graph.successors(place)})
                  for place in places)
    cyclic = [component for component in nx.strongly_connected_components(graph)
              if len(component) > 1 or any(graph.has_edge(node, node) for node in component)]
    return {
        'num_places': p, 'num_transitions': t, 'num_arcs': a, 'num_nodes': n,
        'num_visible_transitions': visible, 'num_silent_transitions': t - visible,
        'num_unique_labels': unique,
        'silent_transition_ratio': (t - visible) / t if t else 0.0,
        'duplicate_label_ratio': (visible - unique) / visible if visible else 0.0,
        'model_density': a / (2 * p * t) if p and t else 0.0,
        'connectivity_coefficient': a / n if n else 0.0,
        'avg_in_degree': sum(incoming.values()) / n if n else 0.0,
        'max_in_degree': max(incoming.values(), default=0),
        'avg_out_degree': sum(outgoing.values()) / n if n else 0.0,
        'max_out_degree': max(outgoing.values(), default=0),
        'num_place_splits': sum(outgoing[node] > 1 for node in places),
        'num_place_joins': sum(incoming[node] > 1 for node in places),
        'num_transition_splits': sum(outgoing[node] > 1 for node in transitions),
        'num_transition_joins': sum(incoming[node] > 1 for node in transitions),
        'extended_cardoso': cardoso,
        'cyclic_node_ratio': sum(map(len, cyclic)) / n if n else 0.0,
        'num_cyclic_scc': len(cyclic),
    }
