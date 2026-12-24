import os
import signal
import subprocess
import sys
import time
from urllib.parse import urlsplit
from settings import ConfigError, config, effective_features, probe
from telemetry import emit

stopping = False


def stop(*args):
    global stopping
    stopping = True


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
    children = {}
    commands = {'engine':['/app/acceleratord','-socket',os.environ['ACCELERATOR_SOCKET'],'-kubo',api],
                'fetchd':[sys.executable,'service.py']}
    if os.getenv('ENABLE_GATEWAY') == '1':
        os.environ['UNIFIED_SOCKET']='/run/acc/unified.sock'
        commands={'unified':[sys.executable,'unified.py'],**commands}
        emit('unified_enabled',mode=os.getenv('IPFS_ACCELERATION_MODE','standard'),
             pinata=features['gateway']['pinata_http'],preheat=features['preheat']['logo_target']=='unified')
        read_port = int(os.getenv('GATEWAY_PORT','18080'))
        commands['engine'].extend(['-gateway',gate,'-gateway-port',str(read_port)])
        emit('gateway_enabled',max_file_mib=int(os.getenv('GATEWAY_MAX_FILE_MB','4')),leaf_fallback=os.getenv('ENABLE_LEAF_FALLBACK')=='1' and os.getenv('ENABLE_FILEBASE_FALLBACK')=='1',filebase_fallback=os.getenv('ENABLE_FILEBASE_FALLBACK')=='1',bind=os.getenv('GATEWAY_BIND','127.0.0.1'),port=read_port)
    if (os.getenv('ENABLE_FEED') == '1' and os.getenv('ENABLE_BSC') == '1'
            and os.getenv('ENABLE_BSC_NEWBLOCK') == '1'):
        commands['blockfeed'] = ['/app/bsc-blockfeed', '--target', os.environ['BSC_NEWBLOCK_TARGET'],
                                 '--nodekey', '/data/bsc-blockfeed.key',
                                 '--listen', '127.0.0.1:0', '--http', '127.0.0.1:16061']
        emit('newblock_enabled', platforms='flap,fourmeme,grafun', http='127.0.0.1:16061')
    if os.getenv('ENABLE_ADS') == '1':
        commands['ads'] = [sys.executable,'ads.py']
    try:
        for name,cmd in commands.items():
            children[name] = subprocess.Popen(cmd)
        while not stopping:
            for name,p in list(children.items()):
                if p.poll() is not None:
                    emit('process_exit','ERROR',component=name,code=p.returncode)
                    if name != 'ads':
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
