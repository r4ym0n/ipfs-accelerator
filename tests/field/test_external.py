import queue
import time

import pytest
import service
import settings

def test_solana_source_names():
    assert service.Source.default_source_name == 'pumpdev'
    source = service.Source(None, None, 'wss://example.org', name='pumpdev-2')
    assert source.name == 'pumpdev-2' and source.source_name == 'pumpdev-2'


def test_local_config(monkeypatch):
    monkeypatch.setenv('IPFS_API','http://localhost:9951/')
    monkeypatch.setenv('IPFS_GATEWAY','http://127.0.0.1:9980')
    monkeypatch.setenv('API_PORT','18711')
    assert settings.config()==('http://127.0.0.1:9951','http://127.0.0.1:9980',18711)
    monkeypatch.setenv('API_PORT','9951')
    with pytest.raises(ValueError):
        settings.config()


@pytest.mark.parametrize('value',['http://0.0.0.0:5001','http://127.0.0.1:5001/path',
                                 'http://example.org:50','http://127.0.0.1:65536',
                                 'https://127.0.0.1:5001','http://127.0.0.1:0'])
def test_reject_external(value):
    with pytest.raises(ValueError):
        settings.endpoint(value)


def test_atomic_admission(tmp_path):
    store=service.FieldStore(str(tmp_path/'state.sqlite'))
    q=queue.Queue(1)
    def item(k):
        return service.f.Candidate('pumpdev','solana',k,k,'',seen_ms=1,received_ns=time.monotonic_ns())
    assert store.admit(q,item('one'))
    assert not store.admit(q,item('two'))
    assert q.get().queued_ns>0
    assert not store.admit(q,item('one'))
    assert store.admit(q,item('two'))
    assert store.snapshot()['counters']['pumpdev_emitted']==2
    assert store.db.execute('pragma synchronous').fetchone()[0] == 2
    store.db.close()


def test_fieldstore_metadata_cache_entries(tmp_path):
    store = service.FieldStore(str(tmp_path/'state.sqlite'), metadata_cache_entries=1)
    store.metadata_cached('a', 'cid-a', 'ipfs://a')
    store.metadata_cached('b', 'cid-b', 'ipfs://b')
    assert not store.metadata_image('a')
    assert store.metadata_image('b') == 'ipfs://b'
    store.db.close()
    disabled = service.FieldStore(str(tmp_path/'disabled.sqlite'), metadata_cache_entries=0)
    disabled.metadata_cached('a', 'cid-a', 'ipfs://a')
    assert not disabled.metadata_image('a')
    disabled.db.close()


def test_slot_taken_before_enqueue(tmp_path):
    class Busy(queue.Queue):
        def put_nowait(self,c):
            raise queue.Full
    store=service.FieldStore(str(tmp_path/'state.sqlite'))
    c=service.f.Candidate('pumpdev','solana','abc','abc','',seen_ms=1)
    assert not store.admit(Busy(),c)
    assert store.admit(queue.Queue(),c)
    assert store.snapshot()['counters']['pumpdev_emitted']==1
    store.db.close()


def test_heartbeat(tmp_path,monkeypatch,capsys):
    store=service.FieldStore(str(tmp_path/'state.sqlite'))
    def stop(*a):
        raise InterruptedError
    monkeypatch.setattr(time,'sleep',stop)
    with pytest.raises(InterruptedError):
        service.heartbeat(None,store,queue.Queue())
    assert '"event":"heartbeat"' in capsys.readouterr().out
    store.db.close()


def test_diagnostics_no_values(monkeypatch, capsys):
    import json
    import start
    for name, value in dict(IPFS_API='http://127.0.0.1:5001/api/v0',
                            IPFS_GATEWAY='http://localhost:8080', API_PORT='8080',
                            ENABLE_FEED='true',INTAKE_IPNI_ENABLED='bad_flag_value').items():
        monkeypatch.setenv(name,value)
    monkeypatch.setattr(start.os, 'umask', lambda _: None)
    assert start.run()==2
    raw=capsys.readouterr().out
    assert '/api/v0' not in raw and 'bad_flag_value' not in raw
    rows={x['field']:x for x in map(json.loads,raw.splitlines())}
    assert set(rows)=={'IPFS_API','API_PORT','ENABLE_FEED','INTAKE_IPNI_ENABLED'}
    assert rows['API_PORT']['conflicts_with']=='IPFS_GATEWAY'


def test_port_and_rpc_errors(monkeypatch):
    monkeypatch.setenv('IPFS_API','http://localhost:5001')
    monkeypatch.setenv('IPFS_GATEWAY','http://127.0.0.1:5001/')
    monkeypatch.setenv('API_PORT','not_a_port')
    with pytest.raises(settings.ConfigError) as err:
        settings.config()
    assert {x['reason'] for x in err.value.issues}=={'invalid_port','same_endpoint'}


def test_docker0_opt_in(monkeypatch):
    bridge = 'http://172.17.0.1:7002'
    monkeypatch.setattr(settings, 'docker0_ipv4', lambda: settings.ipaddress.IPv4Address('172.17.0.1'))
    monkeypatch.delenv('IPFS_ALLOW_DOCKER0', raising=False)
    with pytest.raises(ValueError):
        settings.endpoint(bridge)
    monkeypatch.setenv('IPFS_ALLOW_DOCKER0', '1')
    assert settings.endpoint(bridge) == bridge
    for host in ('172.17.0.2','172.18.0.1','10.0.0.1','0.0.0.0','169.254.169.254'):
        with pytest.raises(ValueError):
            settings.endpoint('http://'+host+':7002')
    def missing():
        raise OSError()
    monkeypatch.setattr(settings,'docker0_ipv4',missing)
    with pytest.raises(ValueError):
        settings.endpoint(bridge)
    assert settings.endpoint('http://localhost:5001')=='http://127.0.0.1:5001'


def test_gateway_settings(monkeypatch):
    for k,v in dict(IPFS_API='http://127.0.0.1:5001',IPFS_GATEWAY='http://127.0.0.1:8080',
                    API_PORT='18711',ENABLE_GATEWAY='1',GATEWAY_PORT='18080').items():
        monkeypatch.setenv(k,v)
    settings.config()
    for port in ('8080','18711','0','65536','bad'):
        monkeypatch.setenv('GATEWAY_PORT',port)
        with pytest.raises(settings.ConfigError) as err:
            settings.config()
        assert err.value.issues[0]['field']=='GATEWAY_PORT'
    monkeypatch.setenv('GATEWAY_PORT','4001')
    settings.config()
    monkeypatch.setenv('ENABLE_GATEWAY','0')
    settings.config()

def test_leaf_requires_filebase(monkeypatch):
    monkeypatch.setenv('IPFS_API','http://127.0.0.1:5001')
    monkeypatch.setenv('IPFS_GATEWAY','http://127.0.0.1:8080')
    monkeypatch.setenv('ENABLE_LEAF_FALLBACK','1')
    monkeypatch.setenv('ENABLE_FILEBASE_FALLBACK','0')
    with pytest.raises(settings.ConfigError) as exc:
        settings.config()
    assert any(x['reason']=='missing_filebase' for x in exc.value.issues)
    monkeypatch.setenv('ENABLE_FILEBASE_FALLBACK','1')
    settings.config()


def test_gateway_size(monkeypatch):
    monkeypatch.setenv('IPFS_API','http://127.0.0.1:9951')
    monkeypatch.setenv('IPFS_GATEWAY','http://127.0.0.1:9980')
    monkeypatch.setenv('ENABLE_GATEWAY','1')
    for value in ['1','4','16']:
        monkeypatch.setenv('GATEWAY_MAX_FILE_MB',value)
        settings.config()
    for value in ['0','17','-1','1.5','04','bad']:
        monkeypatch.setenv('GATEWAY_MAX_FILE_MB',value)
        with pytest.raises(settings.ConfigError,match='GATEWAY_MAX_FILE_MB'):
            settings.config()


def test_copycat_cache_settings(monkeypatch):
    monkeypatch.setenv('IPFS_API', 'http://127.0.0.1:5001')
    monkeypatch.setenv('IPFS_GATEWAY', 'http://127.0.0.1:8080')
    monkeypatch.setenv('ENGINE_COPYCAT_TTL_SECONDS', '301')
    monkeypatch.setenv('METADATA_CACHE_ENTRIES', '0')
    settings.config()
    monkeypatch.setenv('ENGINE_COPYCAT_TTL_SECONDS', '0')
    with pytest.raises(settings.ConfigError, match='ENGINE_COPYCAT_TTL_SECONDS'):
        settings.config()
    monkeypatch.setenv('ENGINE_COPYCAT_TTL_SECONDS', '300')
    monkeypatch.setenv('METADATA_CACHE_ENTRIES', '-1')
    with pytest.raises(settings.ConfigError, match='METADATA_CACHE_ENTRIES'):
        settings.config()
    monkeypatch.setenv('METADATA_CACHE_ENTRIES', '10000')
    monkeypatch.setenv('ENABLE_GATEWAY', '1')
    monkeypatch.setenv('ENABLE_FILEBASE_FALLBACK', '1')
    monkeypatch.setenv('GATEWAY_FILEBASE_FALLBACK_MS', '800')
    settings.config()
    assert settings.effective_features()['gateway']['filebase_delay_ms'] == 800
    monkeypatch.setenv('GATEWAY_FILEBASE_FALLBACK_MS', '4001')
    with pytest.raises(settings.ConfigError, match='GATEWAY_FILEBASE_FALLBACK_MS'):
        settings.config()
    monkeypatch.setenv('GATEWAY_FILEBASE_FALLBACK_MS', '1_500')
    with pytest.raises(settings.ConfigError, match='GATEWAY_FILEBASE_FALLBACK_MS'):
        settings.config()
    monkeypatch.setenv('GATEWAY_FILEBASE_FALLBACK_MS', '1500')
    monkeypatch.setenv('GATEWAY_READ_DEADLINE_MS', '5000')
    settings.config()
    assert settings.effective_features()['gateway']['read_deadline_ms'] == 5000
    monkeypatch.setenv('GATEWAY_READ_DEADLINE_MS', '499')
    with pytest.raises(settings.ConfigError, match='GATEWAY_READ_DEADLINE_MS'):
        settings.config()
    monkeypatch.setenv('GATEWAY_READ_DEADLINE_MS', '10001')
    with pytest.raises(settings.ConfigError, match='GATEWAY_READ_DEADLINE_MS'):
        settings.config()
    monkeypatch.setenv('GATEWAY_READ_DEADLINE_MS', '5_000')
    with pytest.raises(settings.ConfigError, match='GATEWAY_READ_DEADLINE_MS'):
        settings.config()


def test_gateway_bind(monkeypatch):
    monkeypatch.setenv('IPFS_API','http://127.0.0.1:5001')
    monkeypatch.setenv('IPFS_GATEWAY','http://127.0.0.1:8080')
    monkeypatch.setenv('ENABLE_GATEWAY','1')
    for value in ('127.0.0.1','0.0.0.0'):
        monkeypatch.setenv('GATEWAY_BIND',value)
        settings.config()
    for value in ('','*','localhost','::','0.0.0.0:8080'):
        monkeypatch.setenv('GATEWAY_BIND',value)
        with pytest.raises(settings.ConfigError,match='GATEWAY_BIND'):
            settings.config()
