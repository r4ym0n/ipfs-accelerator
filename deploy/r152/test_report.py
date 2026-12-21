import json
from report import score

def test_missing_conflict_dedup(tmp_path):
    p=tmp_path/'ledger'
    rows=[dict(token='x',meta='c',uri='root'),
          dict(token='x',arm='A',ms=200,image='i',logo_sha='a',start=0),
          dict(token='x',arm='B',ms=120,image='i',logo_sha='b',start=0),
          dict(token='y',meta='',uri='http'),dict(token='z',meta='d',uri='root')]
    p.write_text(''.join(json.dumps(x)+'\n' for x in rows))
    r=score([str(p)])
    assert r['all']['A']['under200']==0
    assert r['all']['B']['p50']=='inf'
    assert r['all']['conflict']==1
    assert r['ipfs']['paired']==0 and r['first_image']['B']['n']==1
