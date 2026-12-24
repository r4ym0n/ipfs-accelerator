"""Bounded sequential P0 comparison. Fresh nodes per round, one set of subscriptions."""
import argparse,json,os,subprocess,sys,tempfile
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--rounds',type=int,default=2)
    p.add_argument('--seconds',type=int,default=90)
    p.add_argument('--chord-delta',action='store_true')
    a=p.parse_args()
    if a.rounds<1 or a.seconds<1:p.error('positive rounds and seconds required')
    os.umask(0o077)
    os.chdir(ROOT)
    (ROOT/'runs').mkdir(exist_ok=True)
    summary=Path(tempfile.mkdtemp(dir=ROOT/'runs',prefix='hint-series-'))
    print(summary,flush=True)
    os.environ.update(LAB_P0='1',LAB_HINT='1')
    for i in range(a.rounds):
        args=[sys.executable,'research/experiments/ws_user.py',str(a.seconds)]
        if i%2:args.append('--swap')
        if a.chord_delta:args.append('--chord-delta')
        with (summary/f'round-{i}.log').open('x') as log:
            result=subprocess.run(args,stdout=log,stderr=subprocess.STDOUT)
        result.check_returncode()
        first=(summary/f'round-{i}.log').read_text().splitlines()[0]
        folder=Path(first).resolve()
        if folder.parent!=ROOT/'runs' or not folder.name.startswith('ws-'):raise RuntimeError('run directory')
        data=folder/'events.jsonl'
        print(data,flush=True)
        with (summary/f'round-{i}.txt').open('x') as out:
            for metric in ('p0_metrics','hint_metrics'):
                subprocess.run([sys.executable,'research/experiments/'+metric+'.py',data],stdout=out,check=True)
        with data.open() as stream:
            errors=[x for x in map(json.loads,stream) if x['kind']=='feed_error']
        if errors:
            print('Feed error observed. Stopping series to avoid repeated reconnects.',flush=True)
            break

if __name__=='__main__':main()
