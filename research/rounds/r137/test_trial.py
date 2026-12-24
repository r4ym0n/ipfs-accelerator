import base64
import hashlib
import json
import random
import trial
from score import score, distribution, goal


def test_verified_only():
    mh = '1220'+hashlib.sha256(b'example').hexdigest()
    for kind, codec in [('pb_token_ipfs',112), ('raw_token_ipfs',85)]:
        x = dict(mh=mh, kind=kind, image='x')
        assert not trial.meta_cid(x)
        x['verified'] = True
        cid = trial.meta_cid(x)
        assert trial.digest(cid) == mh
        assert trial.service.f.decode_cid(cid)[0] == codec
    assert trial.choose([],random.Random(1),'weighted') == []


def test_all_events(tmp_path):
    def write(name, rows):
        (tmp_path/name).write_text(''.join(json.dumps(r)+'\n' for r in rows))
    write('ads.jsonl', [dict(kind='page',mh=['a'], t=1)])
    rows = [dict(kind='chain', token=k, t0=10, uri_kind='root', mh=k) for k in 'abc']
    rows.append(dict(kind='probe', mh='a', t=2, warm_start=3, done=5, metadata_sha='m', logo_sha='l'))
    for arm, ms in [('base',400),('pool',100)]:
        for k in 'ab':
            rows.append(dict(kind='user', token=k, arm=arm, image='i', ok=True, logo_end=ms, logo_flight='local_root',
                             metadata_sha='m',logo_sha='l' if k=='a' else arm))
    write('events.jsonl', rows)
    result = score([tmp_path])
    assert result['counts']['verified_crossings'] == 1
    assert result['counts']['conflicts'] == 1
    assert result['groups']['all']['ad']['p50'] == 'inf'
    assert result['groups']['all']['ad']['ok'] == 1
    assert result['groups']['ready']['base']['n'] == 1
    assert not goal(result)
    assert distribution([200])['under200'] == 0



def test_mode_and_selector():
    from loop import strategy
    assert { (strategy(i)[0],strategy(i)[1] % 2) for i in range(1,9) } == {
        (a,b) for a in ('pure','blended') for b in (0,1)}
    for n, i in [(5,0),(30,29)]:
        assert trial.choose(list(range(n)),random.Random(1),'weighted')[0][0] == i


def test_goal_needs_ad_contribution():
    a = distribution([199]*48 + [330]*52)
    b = distribution([150]*52 + [330]*48)
    c = dict(verified_crossings=0, verified_preloads_saved_ms=34)
    s = dict(counts=c, groups={'all':dict(base=a,ad=b)})
    assert not goal(s)
    c['verified_crossings'] = 3
    assert goal(s)
    c['conflicts'] = 1
    assert not goal(s)


def test_temporary_blocks_are_isolated(tmp_path):
    import pytest
    root = tmp_path / 'demand'
    blocks = root / 'native-b-blocks'
    with trial.ephemeral_blocks(tmp_path):
        (root / 'peer.jsonl').touch()
        (blocks / 'block').touch()
        assert blocks.is_dir()
    assert not blocks.is_symlink() and (root / 'peer.jsonl').exists()
    blocks.mkdir()
    with pytest.raises(FileExistsError):
        with trial.ephemeral_blocks(tmp_path):
            pass
    assert blocks.is_dir()


def test_one_draw():
    from holdout import probability
    for n in [1, 2, 19, 20, 80, 1000]:
        u,v = zip(*(probability(i,n) for i in range(n)))
        assert abs(sum(u)-1)<1e-9 and abs(sum(v)-1)<1e-9
        assert v[0 if n<20 else -1] == max(v)
