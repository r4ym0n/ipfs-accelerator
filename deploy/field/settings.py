"""Linux host networking. Require separate loopback endpoints."""
import ipaddress
import os
import re
import socket
import json
import http.client


def endpoint(value):
    m = re.fullmatch(r'http://(localhost|[0-9.]+):([0-9]{1,5})/?', value)
    if not m:
        raise ValueError('expected http://127.0.0.1:port')
    addr = ipaddress.IPv4Address('127.0.0.1' if m[1] == 'localhost' else m[1])
    if not addr.is_loopback or not 0 < int(m[2]) <= 65535:
        raise ValueError('expected loopback')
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
                               hint='use http://127.0.0.1:PORT or localhost with HTTP, no path, port 1-65535'))
    try:
        port = int(os.getenv('API_PORT', '18711'))
        if not 1024 <= port <= 65535:
            raise ValueError
        endpoints['API_PORT'] = f'http://127.0.0.1:{port}'
    except ValueError:
        issues.append(dict(field='API_PORT', reason='invalid_port', hint='use 1024-65535'))
    seen = {}
    for field, url in endpoints.items():
        if url in seen:
            issues.append(dict(field=field, reason='same_endpoint', conflicts_with=seen[url],
                               hint='use distinct RPC, gateway and accelerator endpoints'))
        else:
            seen[url] = field
    for flag in ('ENABLE_FEED', 'ENABLE_ADS'):
        if os.getenv(flag, '0') not in ('0', '1'):
            issues.append(dict(field=flag, reason='invalid_flag', hint='use 0 or 1'))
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
