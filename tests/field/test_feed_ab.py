import argparse

import pytest

import feed_ab


def test_parse_endpoint():
    assert feed_ab.parse_endpoint('ABC=wss://example.test/ws', 'rpc') == ('abc', 'wss://example.test/ws')
    with pytest.raises(ValueError):
        feed_ab.parse_endpoint('wss://example.test/ws', 'rpc')
    with pytest.raises(ValueError):
        feed_ab.parse_endpoint('bad name=wss://example.test/ws', 'rpc')
    with pytest.raises(ValueError):
        feed_ab.parse_endpoint('abc=https://example.test', 'rpc')


def test_endpoint_list_env_and_duplicates():
    got = feed_ab.endpoint_list([], 'abc=wss://a.test, public=wss://b.test', 'rpc')
    assert got == [('abc', 'wss://a.test'), ('public', 'wss://b.test')]
    with pytest.raises(ValueError):
        feed_ab.endpoint_list([], 'abc=wss://a.test,abc=wss://b.test', 'rpc')
    cli = feed_ab.endpoint_list(['one=wss://one.test'], 'ignored=wss://env.test', 'rpc')
    assert cli == [('one', 'wss://one.test')]


def test_configure_env(monkeypatch, tmp_path):
    monkeypatch.setenv('FEED_AB_RPC_ENDPOINTS', 'abc=wss://a.test')
    monkeypatch.setenv('FEED_AB_SECONDS', '180')
    monkeypatch.setenv('FEED_AB_WARMUP_SECONDS', '3')
    monkeypatch.setenv('FEED_AB_TIE_MS', '7')
    monkeypatch.setenv('FEED_AB_OUTDIR', str(tmp_path))
    args = feed_ab.configure(feed_ab.parse_args([]))
    assert args.rpc_endpoints == [('abc', 'wss://a.test')]
    assert args.shrine_endpoint[0] == 'shrine'
    assert (args.duration, args.warmup, args.tie_ms) == (180, 3, 7)
    assert args.outdir == str(tmp_path)


def test_configure_can_disable_shrine(monkeypatch):
    monkeypatch.setenv('FEED_AB_RPC_ENDPOINTS', 'abc=wss://a.test')
    monkeypatch.setenv('FEED_AB_ENABLE_SHRINE', '0')
    args = feed_ab.configure(feed_ab.parse_args([]))
    assert args.shrine_endpoint is None
    with pytest.raises(ValueError, match='duplicate source name'):
        feed_ab.configure(argparse.Namespace(duration=1800, warmup=20, tie_ms=20,
                                             rpc=['shrine=wss://a.test'], shrine='shrine=wss://b.test',
                                             no_shrine=False, outdir='x'))


def test_analyze_pair_sign_and_coverage():
    token = '0x' + '12' * 20
    events = {
        token: {
            'abc': {'mono_ns': 1_000_000_000, 'tx_hash': '0x1'},
            'shrine': {'mono_ns': 1_200_000_000, 'tx_hash': '0x1'},
        },
        '0x' + '34' * 20: {
            'abc': {'mono_ns': 2_000_000_000, 'tx_hash': '0x2'},
        },
    }
    result = feed_ab.analyze(events, {'abc': 2, 'shrine': 1}, {}, {'abc': 1, 'shrine': 1}, {}, 1, 2, 3, 20)
    pair = result['pairs']['abc vs shrine']
    assert pair['overlap'] == 1
    assert pair['first_win'] == 1 and pair['second_win'] == 0
    assert pair['delta_p50_ms'] == 200.0
    assert result['sources']['abc']['union_coverage'] == 1.0
    assert result['sources']['shrine']['union_coverage'] == 0.5
    assert result['sources']['abc']['leader_wins'] == 1
    assert result['tx_hash_mismatch_tokens'] == 0


def test_configure_rejects_result_reuse(monkeypatch, tmp_path):
    monkeypatch.setenv('FEED_AB_RPC_ENDPOINTS', 'abc=wss://a.test')
    monkeypatch.setenv('FEED_AB_OUTDIR', str(tmp_path))
    (tmp_path / 'events.jsonl').write_text('{}\n')
    with pytest.raises(ValueError, match='new directory'):
        feed_ab.configure(feed_ab.parse_args([]))


def test_configure_rejects_warmup_consuming_window(monkeypatch, tmp_path):
    monkeypatch.setenv('FEED_AB_RPC_ENDPOINTS', 'abc=wss://a.test')
    monkeypatch.setenv('FEED_AB_SECONDS', '30')
    monkeypatch.setenv('FEED_AB_WARMUP_SECONDS', '30')
    monkeypatch.setenv('FEED_AB_OUTDIR', str(tmp_path))
    with pytest.raises(ValueError, match='shorter than duration'):
        feed_ab.configure(feed_ab.parse_args([]))


def test_historical_feed_event_seconds_and_ms():
    start = 1_798_449_000.0
    assert feed_ab.historical_feed_event(start - 1, start)
    assert feed_ab.historical_feed_event((start - 1) * 1000, start)
    assert not feed_ab.historical_feed_event(start + 1, start)
    assert not feed_ab.historical_feed_event(None, start)
    assert not feed_ab.historical_feed_event('bad', start)


def test_ws_error_fields_includes_rejection_status():
    import websockets
    from websockets.datastructures import Headers
    from websockets.http11 import Response

    exc = websockets.InvalidStatus(Response(429, 'Too Many Requests', Headers(), b'rate limited'))
    fields = feed_ab.ws_error_fields(exc)
    assert fields['error'] == 'InvalidStatus'
    assert fields['http_status'] == 429
    assert fields['http_reason'] == 'Too Many Requests'
    assert fields['error_body'] == 'rate limited'
    assert feed_ab.ws_error_fields(ValueError('x')) == {'error': 'ValueError'}
