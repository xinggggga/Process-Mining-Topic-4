"""Combine independent alignment metric tables without modifying worker files."""
from pathlib import Path
import json
import pandas as pd
import bpi_pipeline as b


def merge():
    root=b.OUT/'parallel_results'
    folder=root/'evaluation/alignment_split'
    folder.mkdir(parents=True,exist_ok=True)
    rows={}
    models=pd.read_csv(b.OUT/'model_summary.csv').to_dict('records')
    for model in models:
        name=model['model']
        row=dict(model=name,miner=model['miner'],threshold=model['threshold'],method='alignment',
            fitness=None,precision=None,fitness_runtime=None,precision_runtime=None,
            fitness_status='pending',precision_status='pending',fitness_error='',precision_error='',
            traces=13087,discovery_seconds=model['discovery_seconds'])
        legacy=root/'checkpoints'/f'{name}.alignment.json'
        if legacy.exists():row.update(json.loads(legacy.read_text()))
        fitness_trace=root/'evaluation/alignment/trace_fitness'/f'{name}_trace_fitness.csv'
        for metric in ['fitness','precision']:
            cp=root/f'alignment_{metric}/checkpoints'/f'{name}.alignment.json'
            if cp.exists():
                record=json.loads(cp.read_text())
                for key in [metric,metric+'_runtime',metric+'_status',metric+'_error','easy_sound','precheck_runtime']:
                    if key in record:row[key]=record[key]
                if metric=='fitness':
                    for key in ['average_trace_fitness','percentage_of_fitting_traces','completed_traces']:
                        if key in record:row[key]=record[key]
                    fitness_trace=root/'alignment_fitness/evaluation/alignment/trace_fitness'/f'{name}_trace_fitness.csv'
        if row['fitness_status']=='ok' and fitness_trace.exists():
            link=folder/'trace_fitness'/fitness_trace.name
            link.parent.mkdir(exist_ok=True)
            if not link.exists():link.symlink_to(fitness_trace)
        if all(row[m+'_runtime'] is not None for m in ['fitness','precision']):
            row['discovery_and_evaluation_seconds']=row['discovery_seconds']+row['fitness_runtime']+row['precision_runtime']
        rows[name]=row
    table=pd.DataFrame(rows.values())
    b.write_csv(table,folder/'alignment_details.csv')
    b.write_csv(table[b.SUMMARY_COLUMNS],folder/'alignment_summary.csv')
    done=len(rows)==28 and all(r[m+'_status']!='pending' for r in rows.values() for m in ['fitness','precision'])
    b.atomic_json(root/'alignment_split_status.json',dict(status='complete' if done else 'running',updated_at=b.now(),
        total_models=28,ready_models=len(rows),fitness_ok=sum(r['fitness_status']=='ok' for r in rows.values()),
        precision_ok=sum(r['precision_status']=='ok' for r in rows.values()),note='Merged independent metric outputs; legacy in-flight precision retained until completion.'))
    if done:
        paths=list((folder/'trace_fitness').glob('*.csv'))
        if paths and not (folder/'trace_fitness_all.csv').exists():
            b.write_csv(pd.concat([pd.read_csv(p,dtype={'case_id':str},keep_default_na=False) for p in paths],ignore_index=True),folder/'trace_fitness_all.csv')
