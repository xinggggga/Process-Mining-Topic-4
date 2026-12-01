import json
from math import log2
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import pytest

from event_log_features import EmptyEventLogError, extract_features, iter_xes_traces
from event_log_features.runner import extract_file, run


def write_xes(path, traces):
    from xml.etree.ElementTree import Element, SubElement, ElementTree
    root = Element('log', xmlns='http://www.xes-standard.org/')
    for sequence in traces:
        trace = SubElement(root, 'trace')
        for label in sequence:
            event = SubElement(trace, 'event')
            SubElement(event, 'string', key='concept:name', value=label)
    ElementTree(root).write(path)
    return path


def test_skewed_distribution_and_order():
    class Once:
        used = False

        def __iter__(self):
            assert not self.used
            self.used = True
            yield from [('A', 'B')] * 6 + [('B', 'A')] * 3 + [()]

    result = extract_features(Once())
    assert result['features'] == {
        'num_traces': 10, 'num_events': 18, 'num_activities': 2, 'num_variants': 3,
        'variant_ratio': .3, 'trace_length_mean': 1.8, 'trace_length_min': 0,
        'trace_length_max': 2, 'top_variant_share': .6,
        'top_5pct_variants_share': 0, 'top_10pct_variants_share': 0,
        'trace_entropy': pytest.approx(-sum(p * log2(p) for p in [.6, .3, .1])),
        'dfg_num_edges': 2, 'dfg_density': .5, 'dfg_avg_degree': 2,
        'dfg_max_degree': 2,
        'dfg_edge_entropy': pytest.approx(-sum(p * log2(p) for p in [2/3, 1/3])),
    }
    assert result['extraction_runtime_seconds'] >= 0


@pytest.mark.parametrize('k', [1, 9, 10, 19, 20, 21, 39, 40])
def test_uniform_floor_boundaries(k):
    features = extract_features([(str(i),) for i in range(k)])['features']
    assert features['top_5pct_variants_share'] == int(k * .05) / k
    assert features['top_10pct_variants_share'] == int(k * .10) / k
    assert features['trace_entropy'] == pytest.approx(log2(k))


def test_weighted_top_shares():
    traces = [(str(i),) for i in range(20)] + [('0',)] * 30 + [('1',)] * 10
    features = extract_features(traces)['features']
    assert features['top_5pct_variants_share'] == 31 / 60
    assert features['top_10pct_variants_share'] == 42 / 60


def test_empty_log_and_empty_traces():
    with pytest.raises(EmptyEventLogError):
        extract_features([])
    features = extract_features([[], []])['features']
    assert features['num_variants'] == 1
    assert features['num_events'] == features['trace_length_max'] == features['trace_entropy'] == 0


def test_xes_sequence_and_global_default(tmp_path):
    path = tmp_path / 'log.xes'
    path.write_text('''<log xmlns="http://www.xes-standard.org/">
    <global scope="event"><string key="concept:name" value="DEFAULT"/></global>
    <trace><event><string key="concept:name" value="B"/>
    <date key="time:timestamp" value="2020-01-02"/></event>
    <event><string key="concept:name" value="A"/>
    <date key="time:timestamp" value="2020-01-01"/></event><event/></trace><trace/></log>''')
    assert list(iter_xes_traces(path)) == [['B', 'A', 'DEFAULT'], []]
    path.write_text('<log><trace><event/></trace></log>')
    with pytest.raises(ValueError, match='missing activity'):
        list(iter_xes_traces(path))


def test_cache_reuse_invalidation_and_corruption(tmp_path, monkeypatch):
    import event_log_features.runner as runner
    path = write_xes(tmp_path / 'log.xes', [['A'], ['B']])
    cache = tmp_path / 'cache'
    original = runner.extract_features
    calls = []

    def counted(traces):
        calls.append(True)
        return original(traces)

    monkeypatch.setattr(runner, 'extract_features', counted)
    first = extract_file(path, cache)
    second = extract_file(path, cache)
    assert len(calls) == 1
    assert second['cache_reused'] and not first['cache_reused']
    assert first['extraction_runtime_seconds'] == second['extraction_runtime_seconds']
    cached = Path(first['cache_file'])
    record = json.loads(cached.read_text())
    record['features']['num_traces'] = 99
    cached.write_text(json.dumps(record))
    assert not extract_file(path, cache)['cache_reused']
    write_xes(path, [['C']])
    assert extract_file(path, cache)['features']['num_traces'] == 1
    monkeypatch.setattr(runner, 'EXTRACTOR_VERSION', 'next')
    assert not extract_file(path, cache)['cache_reused']
    assert len(calls) == 4


def test_concurrent_cache(tmp_path):
    path = write_xes(tmp_path / 'log.xes', [['A']])
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: extract_file(path, tmp_path / 'cache'), range(2)))
    assert sorted(r['cache_reused'] for r in results) == [False, True]


def test_failed_logs_do_not_block_batch_or_cache(tmp_path):
    write_xes(tmp_path / 'empty.xes', [])
    write_xes(tmp_path / 'good.xes', [['A']])
    (tmp_path / 'bad.xes').write_text('<log><trace>')
    import yaml
    entries = [{'dataset_id': name, 'file_path': f'{name}.xes', 'enabled': True}
               for name in ['empty', 'bad', 'good']]
    config = tmp_path / 'datasets.yaml'
    config.write_text(yaml.safe_dump({'schema_version': 1, 'datasets': entries}))
    rows = run(config, tmp_path, tmp_path / 'output')
    assert [r['status'] for r in rows] == ['failed', 'failed', 'success']
    assert len(list((tmp_path / 'output/cache').glob('*.json'))) == 1
    assert len(json.loads((tmp_path / 'output/results.json').read_text())['results']) == 3


def test_dfg_direction_loops_isolates_and_trace_boundaries():
    # AB twice, BA once, AA once; C is an isolated activity.
    result = extract_features([['A', 'B', 'A', 'A', 'B'], ['C'], []])['features']
    assert result['dfg_num_edges'] == 3
    assert result['dfg_density'] == pytest.approx(3 / 9)
    assert result['dfg_avg_degree'] == 2
    assert result['dfg_max_degree'] == 4
    assert result['dfg_edge_entropy'] == 1.5


@pytest.mark.parametrize('traces', [[[], []], [['A']], [['A'], ['B']]])
def test_dfg_no_relations(traces):
    result = extract_features(traces)['features']
    for name in ['dfg_num_edges', 'dfg_density', 'dfg_avg_degree',
                 'dfg_max_degree', 'dfg_edge_entropy']:
        assert result[name] == 0


def test_dfg_single_repeated_loop():
    result = extract_features([['A', 'A', 'A']])['features']
    assert result['dfg_num_edges'] == result['dfg_density'] == 1
    assert result['dfg_avg_degree'] == result['dfg_max_degree'] == 2
    assert result['dfg_edge_entropy'] == 0


def test_batch_exports_dfg_and_reuses(tmp_path):
    import yaml
    write_xes(tmp_path / 'log.xes', [['A', 'B']])
    config = tmp_path / 'datasets.yaml'
    config.write_text(yaml.safe_dump({'schema_version': 1, 'datasets': [
        {'dataset_id': 'example', 'file_path': 'log.xes', 'enabled': True}]}))
    first = run(config, tmp_path, tmp_path / 'output')
    second = run(config, tmp_path, tmp_path / 'output')
    assert first[0]['dfg_num_edges'] == 1
    assert second[0]['cache_reused']
    assert 'dfg_edge_entropy' in (tmp_path / 'output/results.csv').read_text().splitlines()[0]
