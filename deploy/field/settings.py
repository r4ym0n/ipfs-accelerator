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
        if os.getenv('IPFS_ALLOW_DOCKER0') != '1' or not any(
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


def config():
    issues = []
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
    for flag in ('ENABLE_UNIXFS_PATHS','ENABLE_LEAF_FALLBACK','ENABLE_FILEBASE_FALLBACK', 'ENABLE_GATEWAY', 'ENABLE_FEED', 'ENABLE_ADS', 'IPFS_ALLOW_DOCKER0', 'ENABLE_SOLANA', 'ENABLE_BSC',
                 'ENABLE_FLAP', 'ENABLE_SHRINE', 'ENABLE_FOURMEME'):
        if os.getenv(flag, '0') not in ('0', '1'):
            issues.append(dict(field=flag, reason='invalid_flag', hint='use 0 or 1'))
    if os.getenv('ENABLE_LEAF_FALLBACK')=='1' and os.getenv('ENABLE_FILEBASE_FALLBACK')!='1':
        issues.append(dict(field='ENABLE_LEAF_FALLBACK',reason='missing_filebase',hint='enable Filebase or disable leaf fallback'))
    if os.getenv('ENABLE_FEED','1') == '1' and os.getenv('ENABLE_BSC') == '1':
        if os.getenv('ENABLE_FLAP','1') == '1':
            from urllib.parse import urlsplit
            for name,scheme in [('BSC_RPC','https'),('BSC_WSS','wss')]:
                value = os.getenv(name, '')
                if not value and (name=='BSC_WSS' or name not in os.environ):
                    continue
                try:
                    u = urlsplit(value)
                    if (u.scheme != scheme or not u.hostname or u.username is not None
                            or u.fragment or u.port==0 or any(ch.isspace() for ch in value)):
                        raise ValueError
                except ValueError:
                    issues.append(dict(field=name,reason='invalid_endpoint',hint='expected '+scheme+' URL'))
        elif not any(os.getenv(k)=='1' for k in ('ENABLE_SHRINE','ENABLE_FOURMEME')):
            issues.append(dict(field='ENABLE_BSC',reason='no_source',hint='enable at least one BSC source'))
    if os.getenv('ENABLE_GATEWAY')=='1':
        if os.getenv('IPFS_ACCELERATION_MODE','standard') not in ('standard','aggressive'):
            issues.append(dict(field='IPFS_ACCELERATION_MODE',reason='use_standard_or_aggressive'))
        for field in ('ENABLE_PINATA','LOGO_PREHEAT'):
            if os.getenv(field,'0') not in ('0','1'):
                issues.append(dict(field=field,reason='invalid_flag'))
        if os.getenv('ENABLE_PINATA')=='1' and not re.fullmatch(r'[a-z0-9-]+\.mypinata\.cloud',os.getenv('PINATA_HOST','')):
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


if __name__ == '__main__':
    from telemetry import emit
    try:
        config()
    except ConfigError as exc:
        for issue in exc.issues:
            emit('invalid_configuration', 'ERROR', **issue)
        raise SystemExit(2)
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
