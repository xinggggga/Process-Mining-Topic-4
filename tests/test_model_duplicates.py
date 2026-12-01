"""Semantic distinctions that a PNML duplicate audit must preserve."""
import networkx as nx
import pytest
from pm4py.objects.petri_net.obj import Marking, PetriNet
from pm4py.objects.petri_net.utils.petri_utils import add_arc_from_to

from scripts.check_model_duplicates import model_graph


def graph(prefix='', label='A', weight=1, initial_tokens=1, final_at_start=False,
          reverse=False, parallel=False):
    net = PetriNet(prefix)
    start, end = (PetriNet.Place(prefix + name) for name in ('start', 'end'))
    transition = PetriNet.Transition(prefix + 'transition', label)
    net.places.update([start, end])
    net.transitions.add(transition)
    if reverse:
        add_arc_from_to(transition, start, net, weight=weight)
    else:
        add_arc_from_to(start, transition, net, weight=weight)
    add_arc_from_to(transition, end, net)
    if parallel:
        add_arc_from_to(start, transition, net, weight=weight)
    return model_graph(net, Marking({start: initial_tokens}),
                       Marking({start if final_at_start else end: 1}))


def equal(left, right):
    return nx.vf2pp_is_isomorphic(left, right, node_label='signature')


def test_ids_are_ignored():
    assert equal(graph(), graph(prefix='completely_different_'))


@pytest.mark.parametrize('change', [
    {'label': 'B'}, {'label': None}, {'weight': 2}, {'initial_tokens': 2},
    {'final_at_start': True}, {'reverse': True}, {'parallel': True},
])
def test_semantics_are_preserved(change):
    assert not equal(graph(), graph(**change))


def test_silent_transition_is_distinct_from_visible_tau():
    assert not equal(graph(label=None), graph(label='tau'))


def test_hash_collision_still_requires_exact_isomorphism():
    from scripts.check_model_duplicates import fingerprint

    def cycles(lengths):
        net = PetriNet('cycles')
        for component, length in enumerate(lengths):
            places = [PetriNet.Place(f'p{component}_{i}') for i in range(length)]
            transitions = [PetriNet.Transition(f't{component}_{i}', 'A') for i in range(length)]
            net.places.update(places)
            net.transitions.update(transitions)
            for i in range(length):
                add_arc_from_to(places[i], transitions[i], net)
                add_arc_from_to(transitions[i], places[(i + 1) % length], net)
        return model_graph(net, Marking(), Marking())

    single, disconnected = cycles([6]), cycles([3, 3])
    assert fingerprint(single) == fingerprint(disconnected)
    assert not equal(single, disconnected)
