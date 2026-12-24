import os
from unittest.mock import patch

import pytest

import settings
import start


def env(**extra):
    base = {'IPFS_API': 'http://127.0.0.1:5001', 'IPFS_GATEWAY': 'http://127.0.0.1:8080',
            'API_PORT': '18711'}
    base.update(extra)
    return patch.dict(os.environ, base, clear=True)


def test_control_plane_defaults_are_python_only():
    with env():
        planes = settings.control_plane_state()
    assert planes['python'] and not planes['go']
    assert planes['solana'] == {'python': True, 'go': False}
    assert planes['bsc'] == {'python': False, 'go': False}
    assert planes['shadow_chains'] == []


def test_shadow_overlap_and_chain_split():
    with env(ENABLE_BSC='1', ENABLE_GO_CONTROLPLANE='1'):
        planes = settings.control_plane_state()
        assert planes['shadow_chains'] == ['solana', 'bsc']
        assert not planes['go_required']
    with env(ENABLE_BSC='1', ENABLE_GO_CONTROLPLANE='1', PYTHON_ENABLE_SOLANA='0', GO_ENABLE_BSC='0'):
        planes = settings.control_plane_state()
        assert planes['solana'] == {'python': False, 'go': True}
        assert planes['bsc'] == {'python': True, 'go': False}
        assert planes['shadow_chains'] == []
        assert planes['go_required']


def test_go_control_env_is_isolated_and_shadow_scoped():
    with env(ENABLE_BSC='1', ENABLE_GO_CONTROLPLANE='1', PYTHON_ENABLE_BSC='0',
             UNIFIED_SOCKET='/run/acc/unified.sock'):
        planes = settings.control_plane_state()
        go = start.go_control_env(planes, 18711)
        py = start.control_env('python', planes)
    assert go['PORT'] == '18712'
    assert go['STATE_DB'] == '/data/state-go.sqlite'
    assert go['SHADOW_PYTHON_API'] == 'http://127.0.0.1:18711'
    assert go['SHADOW_CHAINS'] == 'solana'
    assert go['ENABLE_SOLANA'] == '1' and go['ENABLE_BSC'] == '1'
    assert py['ENABLE_SOLANA'] == '1' and py['ENABLE_BSC'] == '0'
    assert go['UNIFIED_SOCKET'] == '/run/acc/unified.sock'


def test_go_control_plane_settings_validation():
    with env(ENABLE_GO_CONTROLPLANE='1', GO_API_PORT='', GO_STATE_DB='',
             PYTHON_ENABLE_SOLANA='', PYTHON_ENABLE_BSC='', GO_ENABLE_SOLANA='', GO_ENABLE_BSC=''):
        settings.config()
    with env(ENABLE_GO_CONTROLPLANE='1', GO_API_PORT='18711'):
        with pytest.raises(settings.ConfigError) as err:
            settings.config()
        assert err.value.issues[0]['field'] == 'GO_API_PORT'
    with env(ENABLE_GO_CONTROLPLANE='1', GO_STATE_DB='/data/state.sqlite'):
        with pytest.raises(settings.ConfigError) as err:
            settings.config()
        assert err.value.issues[0]['field'] == 'GO_STATE_DB'
    with env(ENABLE_GO_CONTROLPLANE='1', ENABLE_PYTHON_CONTROLPLANE='0'):
        settings.config()
    with env(ENABLE_GO_CONTROLPLANE='0', ENABLE_PYTHON_CONTROLPLANE='0'):
        with pytest.raises(settings.ConfigError) as err:
            settings.config()
        assert err.value.issues[0]['field'] == 'ENABLE_PYTHON_CONTROLPLANE'


def test_effective_features_describe_cutover():
    with env(ENABLE_BSC='1', ENABLE_GO_CONTROLPLANE='1', PYTHON_ENABLE_SOLANA='0', GO_ENABLE_BSC='0'):
        settings.config()
        planes = settings.effective_features()['controlplane']
    assert planes['solana'] == {'python': False, 'go': True}
    assert planes['bsc'] == {'python': True, 'go': False}
    assert planes['shadow_chains'] == []


def test_required_control_planes_drive_health_ports():
    with env():
        assert settings.control_plane_health_ports(18711) == [18711]
    with env(ENABLE_GO_CONTROLPLANE='1'):
        assert settings.control_plane_health_ports(18711) == [18711]
    with env(ENABLE_GO_CONTROLPLANE='1', PYTHON_ENABLE_SOLANA='0'):
        assert settings.control_plane_health_ports(18711) == [18711, 18712]
    with env(ENABLE_GO_CONTROLPLANE='1', ENABLE_PYTHON_CONTROLPLANE='0'):
        assert settings.control_plane_health_ports(18711) == [18712]


def test_supervisor_wires_go_shadow_env_after_gateway_setup(monkeypatch):
    instances = []

    class FakePopen:
        def __init__(self, cmd, env=None):
            instances.append((cmd, env))
            start.stopping = True

        def poll(self):
            return None

        def terminate(self):
            pass

        def kill(self):
            pass

        def wait(self, timeout=None):
            return 0

    with env(ENABLE_BSC='1', ENABLE_GATEWAY='1', ENABLE_GO_CONTROLPLANE='1'):
        monkeypatch.setattr(start, 'probe', lambda api, gate: None)
        monkeypatch.setattr(start.subprocess, 'Popen', FakePopen)
        start.stopping = False
        try:
            assert start.run() == 0
        finally:
            start.stopping = False
    by_binary = {cmd[-1]: env for cmd, env in instances}
    assert 'service.py' in by_binary and '/app/controlplane' in by_binary
    go = by_binary['/app/controlplane']
    assert go['UNIFIED_SOCKET'] == '/run/acc/unified.sock'
    assert go['SHADOW_PYTHON_API'] == 'http://127.0.0.1:18711'
    assert go['SHADOW_CHAINS'] == 'solana,bsc'
    assert by_binary['service.py']['ENABLE_BSC'] == '1'
