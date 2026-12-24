import os
import signal
import subprocess
import sys
import time
from urllib.parse import urlsplit
from settings import ConfigError, config, control_plane_state, effective_features, go_api_port, go_state_db, probe
from telemetry import emit

stopping = False


def stop(*args):
    global stopping
    stopping = True


def control_env(role, planes):
    env = os.environ.copy()
    for chain in ('solana', 'bsc'):
        env['ENABLE_' + chain.upper()] = '1' if planes[chain][role] else '0'
    return env


def go_control_env(planes, python_port):
    env = control_env('go', planes)
    env['PORT'] = str(go_api_port(python_port))
    env['STATE_DB'] = go_state_db()
    if planes['shadow_chains']:
        env['SHADOW_PYTHON_API'] = f'http://127.0.0.1:{python_port}'
        env['SHADOW_CHAINS'] = ','.join(planes['shadow_chains'])
    else:
        env.pop('SHADOW_PYTHON_API', None)
        env.pop('SHADOW_CHAINS', None)
    return env


def run():
    os.umask(0o077)
    signal.signal(signal.SIGTERM,stop)
    signal.signal(signal.SIGINT,stop)
    try:
        api,gate,port = config()
    except ConfigError as exc:
        for issue in exc.issues:
            emit('invalid_configuration', 'ERROR', **issue)
        return 2
    bypass = ','.join(dict.fromkeys(('127.0.0.1', 'localhost', urlsplit(api).hostname, urlsplit(gate).hostname)))
    os.environ.update(IPFS_API=api,IPFS_GATEWAY=gate,PUBLIC_GATEWAY=gate,
                      BIND='127.0.0.1',PORT=str(port),STATE_DB='/data/state.sqlite',
                      ACCELERATOR_SOCKET='/run/acc/engine.sock',NO_PROXY=bypass,no_proxy=bypass)
    emit('starting',version='0.4.0-rc.4',api=api,gateway=gate,port=port,
         feed=os.getenv('ENABLE_FEED')=='1',ads=os.getenv('ENABLE_ADS')=='1')
    features = effective_features()
    emit('effective_features', 'WARNING' if features['inactive'] else 'INFO', **features)
    while not stopping:
        try:
            probe(api,gate)
            break
        except Exception as exc:
            emit('waiting_for_kubo','WARNING',reason=type(exc).__name__,retry_s=5)
            time.sleep(5)
    if stopping:
        return 0
    if os.getenv('ENABLE_GATEWAY') == '1':
        os.environ['UNIFIED_SOCKET']='/run/acc/unified.sock'
    planes = control_plane_state()
    children = {}
    child_env = {}
    commands = {'engine':['/app/acceleratord','-socket',os.environ['ACCELERATOR_SOCKET'],'-kubo',api]}
    if planes['python']:
        commands['fetchd'] = [sys.executable,'service.py']
        child_env['fetchd'] = control_env('python', planes)
    if planes['go']:
        commands['controlplane-go'] = ['/app/controlplane']
        child_env['controlplane-go'] = go_control_env(planes, port)
        emit('go_controlplane_enabled', port=go_api_port(port), shadow_chains=planes['shadow_chains'],
             required=planes['go_required'])
    if os.getenv('ENABLE_GATEWAY') == '1':
        commands={'unified':[sys.executable,'unified.py'],**commands}
        emit('unified_enabled',mode=os.getenv('IPFS_ACCELERATION_MODE','standard'),
             pinata=features['gateway']['pinata_http'],preheat=features['preheat']['logo_target']=='unified')
        read_port = int(os.getenv('GATEWAY_PORT','18080'))
        commands['engine'].extend(['-gateway',gate,'-gateway-port',str(read_port)])
        emit('gateway_enabled',max_file_mib=int(os.getenv('GATEWAY_MAX_FILE_MB','4')),leaf_fallback=os.getenv('ENABLE_LEAF_FALLBACK')=='1' and os.getenv('ENABLE_FILEBASE_FALLBACK')=='1',filebase_fallback=os.getenv('ENABLE_FILEBASE_FALLBACK')=='1',bind=os.getenv('GATEWAY_BIND','127.0.0.1'),port=read_port)
    if os.getenv('ENABLE_ADS') == '1':
        commands['ads'] = [sys.executable,'ads.py']
    try:
        for name,cmd in commands.items():
            children[name] = subprocess.Popen(cmd, env=child_env.get(name))
        while not stopping:
            for name,p in list(children.items()):
                if p.poll() is not None:
                    emit('process_exit','ERROR',component=name,code=p.returncode)
                    optional_shadow = name == 'controlplane-go' and not planes['go_required']
                    if name != 'ads' and not optional_shadow:
                        return 1
                    del children[name]
            time.sleep(.5)
        return 0
    finally:
        for p in reversed(list(children.values())):
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(5)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
        emit('stopped')


if __name__ == '__main__':
    sys.exit(run())
