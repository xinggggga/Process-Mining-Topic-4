import json
from scripts.check_progress import generation_counts,evaluation_counts


def write(path,value):
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(value))


def test_generation_progress_ignores_pre_restart_running_marker(tmp_path):
    data={'run':{'run_id':'new'},'experiments':[{'experiment_id':'one','discovery_status':'planned'}]}
    write(tmp_path/'records/.work-old/attempts/one/a.json',{'run_id':'old','experiment_id':'one','discovery_status':'running'})
    counts,total=generation_counts(tmp_path,data)
    assert total==1 and counts['planned']==1 and counts['running']==0


def test_evaluation_progress_ignores_old_id_and_preserves_completed_score(tmp_path):
    data={'run':{'evaluation':{'evaluation_id':'new'}},'experiments':[
        {'experiment_id':'one','metrics':{'token_fitness':{'status':'completed'},'alignment_fitness':{'status':'pending'}}}]}
    write(tmp_path/'records/.work-evaluation-old/metrics/one/alignment_fitness.json',
          {'evaluation_id':'old','experiment_id':'one','metric':'alignment_fitness','status':'running'})
    write(tmp_path/'records/.work-evaluation-new/metrics/one/token_fitness.json',
          {'evaluation_id':'new','experiment_id':'one','metric':'token_fitness','status':'running'})
    counts,total,full=evaluation_counts(tmp_path,data)
    assert total==4 and counts['completed']==1 and counts['pending']==3 and counts['running']==0 and full==0
