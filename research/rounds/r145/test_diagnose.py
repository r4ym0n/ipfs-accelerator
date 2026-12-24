from diagnose import timeline,summarize
import json
import sqlite3


def test_predecessor_uses_observing_head():
    rows=[dict(kind='head',t=2),dict(kind='ad',t=3,key='a'),dict(kind='head',t=5),
          dict(kind='page',t=6,ad='a',mh=['x']),dict(kind='page',t=7,ad='a',mh=['x'])]
    assert timeline(rows)=={'x':(2,3,6)}


def test_ready_is_elapsed_and_missing_is_failure(tmp_path):
    db=sqlite3.connect(':memory:')
    db.executescript("""
    CREATE TABLE token_sources(token_key, first_source, first_ms);
    CREATE TABLE tokens(token_key,token,meta_cid,ready_ms);
    INSERT INTO token_sources VALUES ('solana:a','pumpdev',900);
    INSERT INTO tokens VALUES ('solana:a','A','cid',150);
    """)
    (tmp_path/'ads.jsonl').touch()
    event=dict(kind='chain',token='A',uri_kind='root',meta='cid',mh='x',t0=1)
    (tmp_path/'events.jsonl').write_text((json.dumps(event)+'\n')*2)
    (tmp_path/'result.json').write_text(json.dumps(dict(modes={'pure':1},groups={'all':{'ad':{'n':1,'under200':0}}})))
    r=summarize(tmp_path,db)
    assert r['ready']==0 and r['n']==1 and r['fast']==0
