import json
from pathlib import Path

from model_generation.models import inspect_model
from model_generation.reporting import materialize_models,write_report
from scripts.prepare_evaluation import prepare
from test_evaluation import evaluation_source
from test_model_generation import project2


def newer_version(root,old):
    base=root/'newer'
    base.mkdir()
    path=base/'serialized.pnml'
    path.write_bytes(Path(old['model_path']).read_bytes()+b'\n')
    row=old|inspect_model(path)
    row=materialize_models(base,[row])[0]
    write_report(base,{'run_id':'new'},[row])
    return base,row


def test_prepare_preserves_scored_model_version_and_runtime(evaluation_source):
    root,store,old=evaluation_source
    info_path=store.base/'records/run_info.json'
    info=json.loads(info_path.read_text())
    info['experiments'][0]['metrics']={'token_fitness':{'status':'completed','value':0.75,'runtime':123.456}}
    info_path.write_text(json.dumps(info))
    newbase,new=newer_version(root,old)
    assert old['model_hash']!=new['model_hash']
    output=root/'prepared'
    result=prepare(root,[store.base,newbase],[store.base],output)
    assert result['models']==1 and result['reused_successful_metrics']==1 and result['remaining_metrics']==3
    row=json.loads((output/'records/run_info.json').read_text())['experiments'][0]
    assert row['model_hash']==old['model_hash']
    assert row['metrics']['token_fitness']['runtime']==123.456
    assert row['metrics']['token_fitness']['value']==0.75
    assert info_path.read_text()==json.dumps(info)


def test_prepare_prefers_newer_model_when_no_scores_exist(evaluation_source):
    root,store,old=evaluation_source
    newbase,new=newer_version(root,old)
    output=root/'prepared'
    result=prepare(root,[store.base,newbase],[],output)
    assert result['reused_successful_metrics']==0
    row=json.loads((output/'records/run_info.json').read_text())['experiments'][0]
    assert row['model_hash']==new['model_hash']


def test_prepare_retries_only_timeouts_without_changing_source(evaluation_source):
    root,store,old=evaluation_source
    info_path=store.base/'records/run_info.json'
    info=json.loads(info_path.read_text())
    timeout={'status':'timeout','value':None,'runtime':599.0,'time_limit_seconds':600}
    completed={'status':'completed','value':0.75,'runtime':123.456}
    error={'status':'error','value':None,'error':'unsupported model'}
    info['experiments'][0]['metrics']={
        'alignment_fitness':timeout, 'token_fitness':completed, 'alignment_precision':error}
    original=json.dumps(info)
    info_path.write_text(original)
    output=root/'retry'
    result=prepare(root,[store.base],[store.base],output,
                   retry_timeouts=True,workers=2,metric_timeout_seconds=2400)
    prepared=json.loads((output/'records/run_info.json').read_text())
    metrics=prepared['experiments'][0]['metrics']
    assert metrics['alignment_fitness']=={'status':'pending','previous_attempt':timeout}
    assert metrics['token_fitness']==completed
    assert metrics['alignment_precision']==error
    assert result['retried_timeout_metrics']==1
    assert result['remaining_metrics']==2
    assert prepared['run']['evaluation']['settings']=={'workers':2,'time_limit_seconds':2400}
    assert info_path.read_text()==original
