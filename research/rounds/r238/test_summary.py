import json
from summary import stats, summarize

def test_denominator():
    result=stats([dict(decoded='PNG',ms=70),dict(error='busy'),dict(decoded='PNG',ms=5001,error='timeout')])
    assert result['missing_5s']==2
    assert result['n']==3 and result['p50_ms'] is None

def test_carryover(tmp_path,monkeypatch):
    monkeypatch.chdir(tmp_path)
    folder=tmp_path/'runs/demo'
    folder.mkdir(parents=True)
    events=[dict(event='node',identity='a',utc=0)]
    for i,p in enumerate(['A1','B1','B2','A2']):
        events.append(dict(event='sample',phase=p,utc=i+1,cid=str(i),image=['x','y','x','z'][i],ms=100,decoded='PNG'))
        events.append(dict(event='end',phase=p,utc=i+1,feed_gap_s=0))
    events.append(dict(event='complete',identity='b',utc=9))
    (folder.parent/'demo.log').write_text('\n'.join(map(json.dumps,events)))
    (folder/'warmer.log').write_text(json.dumps(dict(event='preheat',image_cid='z')))
    x=summarize('demo')
    assert not x['complete']
    assert x['A']['all']['n']==x['B']['all']['n']==2
    assert x['B2']['repeats']==1 and x['A2']['prior_preheat_refs']==1
    assert x['A']['first_observed']['n']==x['B']['first_observed']['n']==1
