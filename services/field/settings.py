"""Linux host networking. Local Kubo endpoints with optional host docker0 support."""
import ipaddress
import os
import re
import socket
import json
import http.client


def docker0_ipv4():
    # Linux SIOCGIFADDR reads the primary address in our network namespace.
    import fcntl
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        data = fcntl.ioctl(sock, 0x8915, b'docker0'.ljust(256, bytes(1)))
    return ipaddress.IPv4Address(data[20:24])


def endpoint(value):
    m = re.fullmatch(r'http://(localhost|[0-9.]+):([0-9]{1,5})/?', value)
    if not m:
        raise ValueError('expected http://127.0.0.1:port')
    addr = ipaddress.IPv4Address('127.0.0.1' if m[1] == 'localhost' else m[1])
    if not 0 < int(m[2]) <= 65535:
        raise ValueError('invalid port')
    if not addr.is_loopback:
        if os.getenv('KUBO_ALLOW_DOCKER0', os.getenv('IPFS_ALLOW_DOCKER0')) != '1' or not any(
                addr in ipaddress.IPv4Network(cidr)
                for cidr in ('10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16')):
            raise ValueError('expected local endpoint')
        try:
            if addr != docker0_ipv4():
                raise ValueError('not docker0')
        except OSError:
            raise ValueError('docker0 unavailable') from None
    return f'http://{addr}:{int(m[2])}'


class ConfigError(ValueError):
    def __init__(self, issues):
        self.issues = issues
        super().__init__('invalid ' + ', '.join(i['field'] for i in issues))


LEGACY_INTAKE_ENV = {
    'PREHEAT_SOLANA': 'INTAKE_SOLANA_ENABLED',
    'ENABLE_SOLANA': 'INTAKE_SOLANA_ENABLED',
    'PREHEAT_PUMPDEV_WSS': 'INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT',
    'PUMPPORTAL_WS': 'INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT',
    'PREHEAT_SOLANA_WSS': 'INTAKE_SOLANA_LOGS_WSS_ENDPOINT',
    'SOLANA_WSS': 'INTAKE_SOLANA_LOGS_WSS_ENDPOINT',
    'PREHEAT_SOLANA_GRPC_ENDPOINT': 'INTAKE_SOLANA_GRPC_ENDPOINT',
    'SOLANA_GRPC_ENDPOINT': 'INTAKE_SOLANA_GRPC_ENDPOINT',
    'PREHEAT_SOLANA_GRPC_TOKEN': 'INTAKE_SOLANA_GRPC_TOKEN',
    'SOLANA_GRPC_TOKEN': 'INTAKE_SOLANA_GRPC_TOKEN',
    'PREHEAT_BSC': 'INTAKE_BSC_ENABLED',
    'ENABLE_BSC': 'INTAKE_BSC_ENABLED',
    'PREHEAT_FLAP': 'INTAKE_BSC_FLAP_ENABLED',
    'ENABLE_FLAP': 'INTAKE_BSC_FLAP_ENABLED',
    'PREHEAT_SHRINE': 'INTAKE_BSC_SHRINE_ENABLED',
    'ENABLE_SHRINE': 'INTAKE_BSC_SHRINE_ENABLED',
    'PREHEAT_FOURMEME': 'INTAKE_BSC_FOURMEME_ENABLED',
    'ENABLE_FOURMEME': 'INTAKE_BSC_FOURMEME_ENABLED',
    'PREHEAT_BSC_NEWBLOCK': 'INTAKE_BSC_NEWBLOCK_ENABLED',
    'ENABLE_BSC_NEWBLOCK': 'INTAKE_BSC_NEWBLOCK_ENABLED',
    'PREHEAT_BSC_NEWBLOCK_TARGET': 'INTAKE_BSC_NEWBLOCK_TARGET',
    'BSC_NEWBLOCK_TARGET': 'INTAKE_BSC_NEWBLOCK_TARGET',
    'PREHEAT_BSC_RPC': 'INTAKE_BSC_FLAP_RPC_ENDPOINT',
    'BSC_RPC': 'INTAKE_BSC_FLAP_RPC_ENDPOINT',
    'PREHEAT_BSC_WSS': 'INTAKE_BSC_FLAP_WSS_ENDPOINT',
    'BSC_WSS': 'INTAKE_BSC_FLAP_WSS_ENDPOINT',
    'BSC_FLAP_STALL_SECONDS': 'INTAKE_BSC_FLAP_STALL_SECONDS',
    'PREHEAT_LOGO': 'ACQ_LOGO_PREWARM_ENABLED',
    'LOGO_PREHEAT': 'ACQ_LOGO_PREWARM_ENABLED',
    'PREHEAT_ADS': 'INTAKE_IPNI_ENABLED',
    'ENABLE_ADS': 'INTAKE_IPNI_ENABLED',
    'PREHEAT_AD_IMAGES': 'ACQ_IPNI_IMAGE_WRITEBACK_ENABLED',
    'PREHEAT_WANT_FEED': 'INTAKE_WANTFEED_ENABLED',
    'ENABLE_WANT_FEED': 'INTAKE_WANTFEED_ENABLED',
}


def legacy_intake_issues():
    marked = {x.strip() for x in os.getenv('LEGACY_INTAKE_KEYS', '').split(',') if x.strip()}
    present = marked | {name for name in LEGACY_INTAKE_ENV if os.getenv(name)}
    return [dict(field=name, reason='renamed',
                 hint=f'rename to {LEGACY_INTAKE_ENV[name]} and remove {name}')
            for name in LEGACY_INTAKE_ENV if name in present]


# Compose still translates a few Kubo/Gateway aliases; Intake/Acquisition names
# are canonical end-to-end. Apply the same mode in start.py, the configuration
# check and the health probe.
def apply_mode():
    mode = os.getenv('APP_MODE', 'auto')
    if mode == 'auto':
        # Compose passes two empty switches only when neither legacy flag was set.
        if os.getenv('ENABLE_GATEWAY') == os.getenv('ENABLE_FEED') == '':
            mode = os.environ['APP_MODE'] = 'full'
        else:
            if os.getenv('ENABLE_GATEWAY') == '':
                os.environ['ENABLE_GATEWAY'] = '0'
            if os.getenv('ENABLE_FEED') == '':
                os.environ['ENABLE_FEED'] = '1'
            return
    if mode not in ('gateway', 'preheat', 'full'):
        raise ConfigError([dict(field='APP_MODE', reason='invalid_mode',
                                hint='use gateway, preheat or full')])
    os.environ['ENABLE_GATEWAY'] = '0' if mode == 'preheat' else '1'
    os.environ['ENABLE_FEED'] = '0' if mode == 'gateway' else '1'
    if mode == 'gateway':
        os.environ['INTAKE_IPNI_ENABLED'] = '0'


def config():
    apply_mode()
    issues = legacy_intake_issues()
    endpoints = {}
    for field in ('IPFS_API', 'IPFS_GATEWAY'):
        try:
            endpoints[field] = endpoint(os.getenv(field, ''))
        except ValueError:
            issues.append(dict(field=field, reason='invalid_endpoint',
                               hint='use HTTP loopback:port or set IPFS_ALLOW_DOCKER0=1 for the host docker0 private IPv4, no path'))
    try:
        port = int(os.getenv('API_PORT', '18711'))
        if not 1024 <= port <= 65535:
            raise ValueError
        endpoints['API_PORT'] = f'http://127.0.0.1:{port}'
    except ValueError:
        issues.append(dict(field='API_PORT', reason='invalid_port', hint='use 1024-65535'))
    if os.getenv('ENABLE_GATEWAY') == '1':
        if os.getenv('GATEWAY_BIND','127.0.0.1') not in ('127.0.0.1','0.0.0.0'):
            issues.append(dict(field='GATEWAY_BIND', reason='invalid_bind', hint='use 127.0.0.1 or 0.0.0.0'))
        if os.getenv('GATEWAY_MAX_FILE_MB', '4') not in {str(n) for n in range(1, 17)}:
            issues.append(dict(field='GATEWAY_MAX_FILE_MB', reason='invalid_file_limit', hint='use integer 1-16 MiB'))
        try:
            gateway_port = int(os.getenv('GATEWAY_PORT','18080'))
            if not 1024 <= gateway_port <= 65535 or any(
                    int(url.rsplit(':',1)[1]) == gateway_port for url in endpoints.values()):
                raise ValueError
        except ValueError:
            issues.append(dict(field='GATEWAY_PORT', reason='invalid_or_conflicting_port',
                               hint='use 1024-65535 distinct from API_PORT and both Kubo ports'))
    seen = {}
    for field, url in endpoints.items():
        if url in seen:
            issues.append(dict(field=field, reason='same_endpoint', conflicts_with=seen[url],
                               hint='use distinct RPC, gateway and accelerator endpoints'))
        else:
            seen[url] = field
    if os.getenv('IMAGE_PREFETCH_MB', '8') not in {str(n) for n in range(1, 17)}:
        issues.append(dict(field='IMAGE_PREFETCH_MB', reason='invalid_file_limit', hint='use integer 1-16 MiB'))
    for field, low, high, default in [
            ('ENGINE_COPYCAT_TTL_SECONDS', 1, 86400, 300),
            ('ENGINE_SPECULATIVE_CACHE_TTL_SECONDS', 1, 86400, 60),
            ('GATEWAY_COPYCAT_TTL_SECONDS', 1, 86400, 300),
            ('ENGINE_COPYCAT_ENTRIES', 1, 100000, 512),
            ('ENGINE_SPECULATIVE_CACHE_ENTRIES', 1, 100000, 128),
            ('GATEWAY_COPYCAT_ENTRIES', 1, 100000, 256),
            ('ENGINE_COPYCAT_MAX_MB', 1, 1024, 64),
            ('ENGINE_SPECULATIVE_CACHE_MAX_MB', 1, 1024, 16),
            ('GATEWAY_COPYCAT_MAX_MB', 1, 1024, 48),
            ('GATEWAY_READ_DEADLINE_MS', 500, 10000, 5000),
            ('INTAKE_BSC_FLAP_STALL_SECONDS', 10, 600, 120),
            ('METADATA_CACHE_ENTRIES', 0, 1000000, 10000),
            ('INTAKE_UNBOUND_DEDUPE_SECONDS', 0, 3600, 60),
            ('INTAKE_UNBOUND_DEDUPE_ENTRIES', 1, 100000, 10000),
            ('INTAKE_UNBOUND_RATE_PER_SEC', 0, 1000, 8),
            ('INTAKE_UNBOUND_BURST', 1, 1000, 16),
            ('INTAKE_IPNI_BACKFILL_ADS', 1, 2000, 400),
            ('INTAKE_IPNI_PROBE_WORKERS', 1, 64, 24),
            ('INTAKE_IPNI_PROBE_RATE_PER_SEC', 1, 100, 32),
            ('INTAKE_IPNI_PROBE_QUEUE_ENTRIES', 128, 100000, 32768),
            ('INTAKE_IPNI_ENTRY_CACHE_ENTRIES', 1024, 1000000, 100000),
            ('INTAKE_IPNI_CLASSIFY_DB_ENTRIES', 1024, 50000000, 500000)]:
        try:
            raw = os.getenv(field, str(default))
            if not re.fullmatch(r'[+-]?[0-9]+', raw):
                raise ValueError()
            if not low <= int(raw) <= high:
                raise ValueError()
        except ValueError:
            issues.append(dict(field=field, reason='invalid_range', hint=f'{low}..{high}'))
    for flag in ('ENGINE_PROVIDER_RACE','ENGINE_PROVIDER_CANCEL','ENGINE_WARM_HTTP_RACE','GATEWAY_PINATA_RAW', 'ENABLE_UNIXFS_PATHS','ENABLE_FILEBASE_FALLBACK', 'ENABLE_GATEWAY', 'ENABLE_FEED', 'INTAKE_IPNI_ENABLED', 'ACQ_IPNI_IMAGE_WRITEBACK_ENABLED', 'IPFS_ALLOW_DOCKER0', 'INTAKE_SOLANA_ENABLED', 'INTAKE_BSC_ENABLED',
                 'INTAKE_BSC_FLAP_ENABLED', 'INTAKE_BSC_SHRINE_ENABLED', 'INTAKE_BSC_FOURMEME_ENABLED', 'INTAKE_BSC_NEWBLOCK_ENABLED', 'INTAKE_WANTFEED_ENABLED',
                 'INTAKE_IPNI_BITSWAP_FALLBACK_ENABLED', 'INTAKE_UPLOAD_HINT_ENABLED'):
        if os.getenv(flag, '0') not in ('0', '1'):
            issues.append(dict(field=flag, reason='invalid_flag', hint='use 0 or 1'))
    if os.getenv('ENABLE_DAG_BATCH', 'auto') not in ('0', '1', 'auto'):
        issues.append(dict(field='ENABLE_DAG_BATCH', reason='invalid_flag', hint='use 0, 1 or auto'))
    if os.getenv('ENABLE_FEED','1') == '1' and os.getenv('INTAKE_SOLANA_ENABLED','1') == '1':
        from urllib.parse import urlsplit
        for name in ('INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT','INTAKE_SOLANA_LOGS_WSS_ENDPOINT','INTAKE_SOLANA_PREPROCESSED_WSS_ENDPOINT'):
            value = os.getenv(name, '')
            if not value:
                continue
            values = [x.strip() for x in value.split(',')]
            try:
                if not all(values):
                    raise ValueError
                for item in values:
                    u = urlsplit(item)
                    if (u.scheme != 'wss' or not u.hostname or u.username is not None
                            or u.fragment or u.port == 0 or any(ch.isspace() for ch in item)):
                        raise ValueError
            except ValueError:
                issues.append(dict(field=name, reason='invalid_endpoint',
                                   hint='expected comma-separated wss URLs without credentials'))
        grpc_value = os.getenv('INTAKE_SOLANA_GRPC_ENDPOINT', '')
        if grpc_value:
            values = [x.strip() for x in grpc_value.split(',')]
            try:
                if not all(values):
                    raise ValueError
                for item in values:
                    u = urlsplit(item if '://' in item else 'https://' + item)
                    if (u.scheme != 'https' or not u.hostname or u.username is not None
                            or u.password is not None or u.path not in ('', '/') or u.query
                            or u.fragment or u.port == 0 or any(ch.isspace() for ch in item)):
                        raise ValueError
            except ValueError:
                issues.append(dict(field='INTAKE_SOLANA_GRPC_ENDPOINT', reason='invalid_endpoint',
                                   hint='expected comma-separated https gRPC endpoints without credentials, path or query'))
            token = os.getenv('INTAKE_SOLANA_GRPC_TOKEN', '')
            if not token.strip() or any(ch.isspace() for ch in token):
                issues.append(dict(field='INTAKE_SOLANA_GRPC_TOKEN', reason='missing_or_invalid_token',
                                   hint='set the provider x-token/API key without whitespace'))
    if os.getenv('ENABLE_FEED','1') == '1' and os.getenv('INTAKE_UPLOAD_HINT_ENABLED') == '1':
        from urllib.parse import urlsplit
        value = os.getenv('INTAKE_UPLOAD_HINT_ENDPOINT', 'http://127.0.0.1:16062/events')
        try:
            u = urlsplit(value)
            if (u.scheme != 'http' or not u.hostname or u.username is not None or u.password is not None
                    or u.fragment or any(ch.isspace() for ch in value)):
                raise ValueError
            if u.hostname.lower() != 'localhost':
                if not ipaddress.ip_address(u.hostname).is_loopback:
                    raise ValueError
            if u.port is not None and not 1 <= u.port <= 65535:
                raise ValueError
        except ValueError:
            issues.append(dict(field='INTAKE_UPLOAD_HINT_ENDPOINT', reason='invalid_endpoint',
                               hint='expected loopback http URL without credentials'))
    if os.getenv('ENABLE_FEED','1') == '1' and os.getenv('INTAKE_BSC_ENABLED') == '1':
        if os.getenv('INTAKE_BSC_FLAP_ENABLED','1') == '1':
            from urllib.parse import urlsplit
            for name,scheme in [('INTAKE_BSC_FLAP_RPC_ENDPOINT','https'),('INTAKE_BSC_FLAP_WSS_ENDPOINT','wss')]:
                value = os.getenv(name, '')
                if not value and (name=='INTAKE_BSC_FLAP_WSS_ENDPOINT' or name not in os.environ):
                    continue
                values = [x.strip() for x in value.split(',')] if name == 'INTAKE_BSC_FLAP_WSS_ENDPOINT' else [value]
                try:
                    if not all(values):
                        raise ValueError
                    for item in values:
                        u = urlsplit(item)
                        if (u.scheme != scheme or not u.hostname or u.username is not None
                                or u.fragment or u.port==0 or any(ch.isspace() for ch in item)):
                            raise ValueError
                except ValueError:
                    hint = 'expected comma-separated wss URLs' if name == 'INTAKE_BSC_FLAP_WSS_ENDPOINT' else 'expected '+scheme+' URL'
                    issues.append(dict(field=name,reason='invalid_endpoint',hint=hint))
        elif not any(os.getenv(k)=='1' for k in ('INTAKE_BSC_SHRINE_ENABLED','INTAKE_BSC_FOURMEME_ENABLED','INTAKE_BSC_NEWBLOCK_ENABLED')):
            issues.append(dict(field='INTAKE_BSC_ENABLED',reason='no_source',hint='enable at least one BSC source'))
        if os.getenv('INTAKE_BSC_NEWBLOCK_ENABLED') == '1':
            from urllib.parse import urlsplit
            target = os.getenv('INTAKE_BSC_NEWBLOCK_TARGET', '')
            items = [x.strip() for x in target.split(',')]
            try:
                if not target or not all(items):
                    raise ValueError
                for item in items:
                    u = urlsplit(item)
                    if (u.scheme != 'enode' or not re.fullmatch(r'[0-9a-fA-F]{128}', u.username or '')
                            or u.password is not None or not u.hostname or not u.port
                            or not 1 <= u.port <= 65535 or u.path not in ('', '/') or u.fragment
                            or any(ch.isspace() for ch in item)):
                        raise ValueError
            except ValueError:
                issues.append(dict(field='INTAKE_BSC_NEWBLOCK_TARGET', reason='invalid_endpoint',
                                   hint='expected comma-separated enode://128hex@host:port URLs without spaces'))
    if os.getenv('ENABLE_GATEWAY')=='1':
        if os.getenv('IPFS_ACCELERATION_MODE','standard') not in ('standard','aggressive'):
            issues.append(dict(field='IPFS_ACCELERATION_MODE',reason='use_standard_or_aggressive'))
        for field in ('ENABLE_PINATA','ACQ_LOGO_PREWARM_ENABLED'):
            if os.getenv(field,'0') not in ('0','1'):
                issues.append(dict(field=field,reason='invalid_flag'))
        if os.getenv('ENABLE_PINATA')=='1' and os.getenv('PINATA_HOST') and not re.fullmatch(r'[a-z0-9-]+\.mypinata\.cloud',os.getenv('PINATA_HOST','')):
            issues.append(dict(field='PINATA_HOST',reason='expected_dedicated_pinata_host'))
        for field,low,high,default in [('LOGO_SIZE',32,512,240),('LOGO_QUALITY',1,100,80),
                ('PINATA_RPM',0,10000,60),('METADATA_DELAY_MS',0,300,25),('LOGO_DELAY_MS',0,300,50)]:
            try:
                if not low<=int(os.getenv(field,str(default)))<=high:
                    raise ValueError()
            except ValueError:
                issues.append(dict(field=field,reason='invalid_range',hint=f'{low}..{high}'))
    if issues:
        raise ConfigError(issues)
    return endpoints['IPFS_API'], endpoints['IPFS_GATEWAY'], port


def effective_features():
    """Describe configured routes without exposing endpoint values or probing services."""
    def on(key, default='0'):
        return os.getenv(key, default) == '1'

    gateway = on('ENABLE_GATEWAY')
    feed = on('ENABLE_FEED', '1')
    bsc = feed and on('INTAKE_BSC_ENABLED')
    sources = []
    if feed and on('INTAKE_SOLANA_ENABLED', '1'):
        raw_pump = os.getenv('INTAKE_SOLANA_PUMPDEV_WSS_ENDPOINT', 'default')
        pump_urls = [x.strip() for x in raw_pump.split(',') if x.strip()]
        if raw_pump == 'default' or pump_urls:
            count = max(1, len(pump_urls))
            sources.append('pumpdev')
            sources.extend('pumpdev_' + str(i) for i in range(2, count + 1))
        solana_urls = [x.strip() for x in os.getenv('INTAKE_SOLANA_LOGS_WSS_ENDPOINT', '').split(',') if x.strip()]
        if solana_urls:
            sources.append('solana_logs')
            sources.extend('solana_logs_' + str(i) for i in range(2, len(solana_urls) + 1))
        grpc_urls = [x.strip() for x in os.getenv('INTAKE_SOLANA_GRPC_ENDPOINT', '').split(',') if x.strip()]
        if grpc_urls:
            sources.append('solana_grpc')
            sources.extend('solana_grpc_' + str(i) for i in range(2, len(grpc_urls) + 1))
        preprocessed_urls = [x.strip() for x in os.getenv('INTAKE_SOLANA_PREPROCESSED_WSS_ENDPOINT', '').split(',') if x.strip()]
        if preprocessed_urls:
            sources.append('solana_preprocessed')
            sources.extend('solana_preprocessed_' + str(i) for i in range(2, len(preprocessed_urls) + 1))
    if bsc:
        if on('INTAKE_BSC_FLAP_ENABLED', '1'):
            raw_ws = os.getenv('INTAKE_BSC_FLAP_WSS_ENDPOINT', 'default')
            urls = [x.strip() for x in raw_ws.split(',') if x.strip()]
            if urls:
                sources.append('flap_ws')
                sources.extend('flap_ws_' + str(i) for i in range(2, len(urls)+1))
            else:
                sources.append('flap_rpc')
        if on('INTAKE_BSC_SHRINE_ENABLED'):
            sources.append('shrine')
        if on('INTAKE_BSC_FOURMEME_ENABLED'):
            sources.append('fourmeme')
        if on('INTAKE_BSC_NEWBLOCK_ENABLED'):
            sources.append('newblock')
    upload_hint = feed and on('INTAKE_UPLOAD_HINT_ENABLED')
    want_have = feed and on('INTAKE_WANTFEED_ENABLED')
    filebase = gateway and on('ENABLE_FILEBASE_FALLBACK')
    pinata = gateway and on('ENABLE_PINATA') and bool(os.getenv('PINATA_HOST')) and int(os.getenv('PINATA_RPM', '60')) > 0
    logo = 'off'
    if on('ACQ_LOGO_PREWARM_ENABLED') and sources:
        if gateway:
            logo = 'unified'
        elif on('LOGO_METADATA'):
            logo = 'legacy_target'
    inactive = {}
    if not gateway:
        for key in ('ENABLE_PINATA', 'ENABLE_FILEBASE_FALLBACK'):
            if on(key):
                inactive[key] = 'gateway_disabled'
        if os.getenv('IPFS_ACCELERATION_MODE') == 'aggressive':
            inactive['IPFS_ACCELERATION_MODE'] = 'gateway_disabled'
    elif on('ENABLE_PINATA') and not pinata:
        inactive['ENABLE_PINATA'] = 'zero_budget' if os.getenv('PINATA_HOST') else 'missing_pinata_host'
    if on('ACQ_LOGO_PREWARM_ENABLED') and logo == 'off':
        inactive['ACQ_LOGO_PREWARM_ENABLED'] = 'no_event_source' if not sources else 'no_logo_target'
    if not feed and on('INTAKE_BSC_ENABLED'):
        inactive['INTAKE_BSC_ENABLED'] = 'feed_disabled'
    if on('INTAKE_UPLOAD_HINT_ENABLED') and not feed:
        inactive['INTAKE_UPLOAD_HINT_ENABLED'] = 'feed_disabled'
    if on('INTAKE_WANTFEED_ENABLED') and not feed:
        inactive['INTAKE_WANTFEED_ENABLED'] = 'feed_disabled'
    if on('INTAKE_BSC_NEWBLOCK_ENABLED') and not bsc:
        inactive['INTAKE_BSC_NEWBLOCK_ENABLED'] = 'feed_disabled' if not feed else 'bsc_disabled'
    preheat_sources = list(sources)
    if upload_hint:
        preheat_sources.append('upload-hint')
    if want_have:
        preheat_sources.append('want-have')
    return dict(
        app_mode=os.getenv('APP_MODE', 'auto'),
        gateway=dict(mode=os.getenv('IPFS_ACCELERATION_MODE', 'standard') if gateway else 'off',
                     ipfs_v2=gateway, pinata_raw=pinata and on("GATEWAY_PINATA_RAW"), pinata_http=pinata, filebase_http=filebase,
                     read_deadline_ms=int(os.getenv('GATEWAY_READ_DEADLINE_MS', '5000')) if gateway else None),
        preheat=dict(sources=preheat_sources, ads=on('INTAKE_IPNI_ENABLED'), logo_target=logo),
        shared=dict(provider_race=os.getenv("ENGINE_PROVIDER_RACE","1")=="1", provider_cancel=os.getenv("ENGINE_PROVIDER_CANCEL","1")=="1", warm_http_race=on("ENGINE_WARM_HTTP_RACE", "1"), dag_batch=os.getenv('ENABLE_DAG_BATCH','auto')!='0', unixfs_paths=on('ENABLE_UNIXFS_PATHS'),
                    image_prefetch_mib=int(os.getenv('IMAGE_PREFETCH_MB', '8'))),
        inactive=inactive)


if __name__ == '__main__':
    from telemetry import emit
    try:
        config()
    except ConfigError as exc:
        for issue in exc.issues:
            emit('invalid_configuration', 'ERROR', **issue)
        raise SystemExit(2)
    print(json.dumps(dict(event='effective_features', **effective_features())))
    print('configuration OK')


def probe(api, gate):
    c = http.client.HTTPConnection(api[7:],timeout=1.5)
    try:
        c.request('POST','/api/v0/id',body=b'')
        r = c.getresponse()
        if r.status != 200 or not json.loads(r.read(1<<20)).get('ID'):
            raise ValueError('ipfs_api')
    finally:
        c.close()
    host,port = gate[7:].split(':')
    with socket.create_connection((host,int(port)),timeout=1.5):
        pass
