import os
from unittest.mock import patch

import pytest
import service
import settings


@pytest.fixture
def configured():
    with patch.dict(os.environ, {'IPFS_API': 'http://127.0.0.1:5001',
                                 'IPFS_GATEWAY': 'http://127.0.0.1:8080'}, clear=True):
        def check(**kwargs):
            os.environ.update(kwargs)
            settings.config()
            return settings.effective_features()
        yield check


def test_default_and_shared(configured):
    x = configured(ENABLE_UNIXFS_PATHS='1')
    assert x['preheat']['sources'] == ['pumpdev']
    assert x['gateway']['mode'] == 'off'
    assert x['shared'] == dict(provider_race=True, provider_cancel=True, warm_http_race=True, unixfs_paths=True, dag_batch=True, image_prefetch_mib=8)
    assert not x['inactive']
    assert configured(ENABLE_UNIXFS_PATHS='1', ENABLE_DAG_BATCH='0')['shared']['dag_batch'] is False


def test_unified_without_feed(configured):
    x = configured(ENABLE_FEED='0', INTAKE_IPNI_ENABLED='1', ENABLE_GATEWAY='1',
                   ACQ_LOGO_PREWARM_ENABLED='1', ENABLE_PINATA='1', PINATA_HOST='example.mypinata.cloud',
                   PINATA_RPM='0')
    assert x['gateway']['ipfs_v2'] and not x['gateway']['pinata_http']
    assert x['preheat'] == dict(ads=True, sources=[], logo_target='off')
    assert set(x['inactive']) == {'ACQ_LOGO_PREWARM_ENABLED', 'ENABLE_PINATA'}
    assert 'mypinata' not in str(x)


def test_combined_routes(configured):
    x = configured(ENABLE_GATEWAY='1', INTAKE_BSC_ENABLED='1', INTAKE_BSC_FLAP_WSS_ENDPOINT='', ACQ_LOGO_PREWARM_ENABLED='1',
                   IPFS_ACCELERATION_MODE='aggressive', ENABLE_PINATA='1',
                   PINATA_HOST='example.mypinata.cloud', ENABLE_FILEBASE_FALLBACK='1')
    assert x['preheat'] == dict(sources=['pumpdev', 'flap_rpc'], ads=False, logo_target='unified')
    assert x['gateway'] == dict(mode='aggressive', pinata_raw=False, ipfs_v2=True, pinata_http=True,
                                filebase_http=True, read_deadline_ms=5000)
    assert not x['inactive']


def test_legacy_target(configured):
    x = configured(ACQ_LOGO_PREWARM_ENABLED='1', LOGO_METADATA='1', ENABLE_PINATA='1')
    assert x['preheat']['logo_target'] == 'legacy_target'
    assert x['inactive'] == {'ENABLE_PINATA': 'gateway_disabled'}


@pytest.mark.parametrize('name,value', [('IMAGE_PREFETCH_MB', '17'), ('IMAGE_PREFETCH_MB', '04'),
                                        ('ENABLE_DAG_BATCH', 'yes'),
                                        ('INTAKE_UNBOUND_RATE_PER_SEC', '1001'), ('INTAKE_UNBOUND_BURST', '0')])
def test_invalid_engine_config(configured, name, value):
    with pytest.raises(settings.ConfigError) as err:
        configured(**{name: value})
    assert [i['field'] for i in err.value.issues] == [name]


def test_legacy_intake_env_fails_fast(configured):
    with pytest.raises(settings.ConfigError) as err:
        configured(PREHEAT_SOLANA='0', BSC_WSS='wss://legacy.example')
    assert [i['field'] for i in err.value.issues] == ['PREHEAT_SOLANA', 'BSC_WSS']
    assert err.value.issues[0]['hint'] == 'rename to INTAKE_SOLANA_ENABLED and remove PREHEAT_SOLANA'
    assert err.value.issues[1]['hint'] == 'rename to INTAKE_BSC_FLAP_WSS_ENDPOINT and remove BSC_WSS'


def test_legacy_intake_compose_markers_fail_fast(configured):
    with pytest.raises(settings.ConfigError) as err:
        configured(LEGACY_INTAKE_KEYS='PREHEAT_ADS,ENABLE_WANT_FEED,')
    assert [i['field'] for i in err.value.issues] == ['PREHEAT_ADS', 'ENABLE_WANT_FEED']


def test_runtime_argv_is_explicit():
    argv = service.runtime_argv({'ENABLE_FEED': '1', 'INTAKE_BSC_ENABLED': '1', 'INTAKE_SOLANA_ENABLED': '0',
                                 'INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT': 'wss://one.example,wss://two.example'})
    assert argv[argv.index('--pumpportal-ws') + 1] == 'wss://one.example,wss://two.example'
    assert '--no-enable-solana' in argv and '--no-enable-robinhood' in argv
    assert '--enable-bsc' in argv
    assert service.runtime_argv({'ENABLE_FEED': '0'})[-1] == '--no-enable-fourmeme'
    custom = service.runtime_argv({'IPFS_FALLBACK_GATEWAYS': 'https://one.example,https://two.example'})
    assert custom[custom.index('--ipfs-fallback-gateways') + 1] == 'https://one.example,https://two.example'
    disabled = service.runtime_argv({'IPFS_FALLBACK_GATEWAYS': ''})
    assert disabled[disabled.index('--ipfs-fallback-gateways') + 1] == ''


def test_upload_hint_settings_and_factory(configured, monkeypatch):
    x = configured(INTAKE_UPLOAD_HINT_ENABLED='1')
    assert 'upload-hint' in x['preheat']['sources']
    monkeypatch.setenv('INTAKE_UPLOAD_HINT_ENABLED', '1')
    src, = service.upload_hint_sources(None, None, None)
    assert src.name == 'upload-hint'
    assert src.chain == 'solana'
    assert src.endpoint == 'http://127.0.0.1:16062/events'
    assert (service.f.KIND_METADATA, service.f.TRUST_SPECULATIVE) in src.source_spec.signals
    assert (service.f.KIND_UNKNOWN, service.f.TRUST_SPECULATIVE) not in src.source_spec.signals
    with pytest.raises(settings.ConfigError) as err:
        configured(INTAKE_UPLOAD_HINT_ENABLED='1', INTAKE_UPLOAD_HINT_ENDPOINT='http://192.0.2.1:16062/events')
    assert err.value.issues[0]['field'] == 'INTAKE_UPLOAD_HINT_ENDPOINT'
    x = configured(ENABLE_FEED='0', INTAKE_UPLOAD_HINT_ENABLED='1')
    assert 'upload-hint' not in x['preheat']['sources']
    assert x['inactive']['INTAKE_UPLOAD_HINT_ENABLED'] == 'feed_disabled'


def test_multiple_solana_websockets(configured):
    x = configured(INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT='wss://one.example,wss://two.example')
    assert x['preheat']['sources'] == ['pumpdev', 'pumpdev_2']
    with pytest.raises(settings.ConfigError) as err:
        configured(INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT='wss://one.example,,wss://two.example')
    assert err.value.issues[0]['field'] == 'INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT'


@pytest.mark.parametrize('mode,gw,sources,ads', [
    ('gateway', True, [], False),
    ('preheat', False, ['pumpdev'], True),
    ('full', True, ['pumpdev'], True),
    ('auto', False, [], True),
])
def test_app_mode(configured, mode, gw, sources, ads):
    x = configured(APP_MODE=mode, ENABLE_GATEWAY='0', ENABLE_FEED='0', INTAKE_IPNI_ENABLED='1')
    assert x['gateway']['ipfs_v2'] is gw
    assert x['preheat']['sources'] == sources
    assert x['preheat']['ads'] is ads
    assert x['app_mode'] == mode
    assert settings.effective_features() == x


def test_mode_error(configured):
    with pytest.raises(settings.ConfigError) as err:
        configured(APP_MODE='both')
    assert err.value.issues[0]['field'] == 'APP_MODE'


def test_compose_template_coverage():
    from pathlib import Path
    import re
    root = Path(__file__).resolve().parents[2]
    def keys(path):
        return re.findall(r'^([A-Z_0-9]+)=', (root / path).read_text(), re.M)
    common = keys('.env.example')
    advanced = keys('.env.advanced.example')
    assert len(common) == len(set(common)) == 21
    assert not set(common).intersection(advanced)
    compose_text = (root / 'compose.yaml').read_text()
    referenced = set(re.findall(r'\$\{([A-Z_0-9]+)', compose_text))
    assert set(common + advanced) - referenced == {'COMPOSE_PROJECT_NAME'}
    marker_keys = re.findall(r'\$\{([A-Z_0-9]+):\+', compose_text)
    assert marker_keys == list(settings.LEGACY_INTAKE_ENV)
    non_marker_lines = [line for line in compose_text.splitlines()
                        if not re.fullmatch(r'\s*(LEGACY_INTAKE_KEYS: >-|\$\{[A-Z_0-9]+:\+[A-Z_0-9]+,\})', line)]
    assert not re.search(r'PREHEAT_[A-Z0-9]', '\n'.join(non_marker_lines))
    example_text = (root / '.env.example').read_text()
    for key in ('INTAKE_BSC_NEWBLOCK_ENABLED', 'INTAKE_BSC_NEWBLOCK_TARGET', 'INTAKE_WANTFEED_ENABLED',
                'INTAKE_IPNI_ENABLED', 'INTAKE_BSC_SHRINE_ENABLED', 'INTAKE_BSC_FOURMEME_ENABLED',
                'INTAKE_UPLOAD_HINT_ENABLED', 'INTAKE_UPLOAD_HINT_ENDPOINT'):
        assert key in example_text
    assert not re.search(r'PREHEAT_[A-Z0-9]', example_text)
    assert not re.search(r'PREHEAT_[A-Z0-9]', (root / '.env.advanced.example').read_text())


def test_pinata_domain_required_for_traffic(configured):
    x = configured(APP_MODE='full', ENABLE_PINATA='1', PINATA_HOST='')
    assert not x['gateway']['pinata_http']
    assert x['inactive']['ENABLE_PINATA'] == 'missing_pinata_host'
    with pytest.raises(settings.ConfigError):
        configured(PINATA_HOST='https://example.org')


def test_compose_default_and_gateway_override(configured):
    x = configured(APP_MODE='auto', ENABLE_GATEWAY='', ENABLE_FEED='', INTAKE_IPNI_ENABLED='1')
    assert x['app_mode'] == 'full'
    assert x['gateway']['ipfs_v2'] and x['preheat']['ads']
    x = configured(APP_MODE='gateway')
    assert not x['preheat']['ads'] and not x['preheat']['sources']


def test_documented_defaults():
    from pathlib import Path
    root = Path(__file__).resolve().parents[2]
    for path in ['.env.example', '.env.advanced.example']:
        comments = []
        for line in (root / path).read_text().splitlines():
            if line.startswith('#'):
                comments.append(line)
            elif line:
                value = line.split('=', 1)[1]
                assert '默认 ' + value in ''.join(comments) if value else '默认留空' in ''.join(comments)
                comments = []


def test_solana_ws_sources_and_validation(configured):
    x = configured(INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT='wss://one.example,wss://two.example',
                   INTAKE_SOLANA_LOGS_WSS_ENDPOINT='wss://sol-one.example,wss://sol-two.example')
    assert x['preheat']['sources'] == ['pumpdev', 'pumpdev_2', 'solana_logs', 'solana_logs_2']
    with pytest.raises(settings.ConfigError) as err:
        configured(INTAKE_SOLANA_LOGS_WSS_ENDPOINT='wss://sol-one.example,,wss://sol-two.example')
    assert err.value.issues[0]['field'] == 'INTAKE_SOLANA_LOGS_WSS_ENDPOINT'
    with pytest.raises(settings.ConfigError) as err:
        configured(INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT='wss://user@sol.example', INTAKE_SOLANA_LOGS_WSS_ENDPOINT='wss://sol-one.example')
    assert err.value.issues[0]['field'] == 'INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT'


def test_solana_grpc_sources_and_validation(configured):
    x = configured(INTAKE_SOLANA_GRPC_ENDPOINT='https://grpc-one.example,https://grpc-two.example:443',
                   INTAKE_SOLANA_GRPC_TOKEN='token')
    assert x['preheat']['sources'][-2:] == ['solana_grpc', 'solana_grpc_2']
    assert 'token' not in str(x)
    with pytest.raises(settings.ConfigError) as err:
        configured(INTAKE_SOLANA_GRPC_ENDPOINT='https://grpc-one.example', INTAKE_SOLANA_GRPC_TOKEN='')
    assert err.value.issues[0]['field'] == 'INTAKE_SOLANA_GRPC_TOKEN'
    with pytest.raises(settings.ConfigError) as err:
        configured(INTAKE_SOLANA_GRPC_ENDPOINT='https://user@grpc-one.example', INTAKE_SOLANA_GRPC_TOKEN='token')
    assert err.value.issues[0]['field'] == 'INTAKE_SOLANA_GRPC_ENDPOINT'


def test_solana_preprocessed_sources_and_validation(configured):
    x = configured(INTAKE_SOLANA_PREPROCESSED_WSS_ENDPOINT='wss://beta-one.example/?api-key=secret,wss://beta-two.example')
    assert x['preheat']['sources'][-2:] == ['solana_preprocessed', 'solana_preprocessed_2']
    assert 'secret' not in str(x)
    with pytest.raises(settings.ConfigError) as err:
        configured(INTAKE_SOLANA_PREPROCESSED_WSS_ENDPOINT='wss://beta-one.example,,wss://beta-two.example')
    assert err.value.issues[0]['field'] == 'INTAKE_SOLANA_PREPROCESSED_WSS_ENDPOINT'
