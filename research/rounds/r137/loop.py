"""Bounded, unattended Hong Kong experiment supervisor. No production writes."""
import datetime
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
from score import read, score, goal

ROOT = Path.cwd()
BLOCKED = (401,403,429)


def stop():
    return (ROOT/'STOP').exists() or shutil.disk_usage(ROOT).free < 10 * 2**30


def restricted(d):
    for r in read(d/'ads.jsonl'):
        if r.get('stopped') or r.get('reason') in ('401','403','429'):
            return True
    for r in read(d/'events.jsonl'):
        if r.get('status') in BLOCKED:
            return True
    for peer in d.glob('*/demand/peer.jsonl'):
        if any(r.get('code') in BLOCKED for r in read(peer)):
            return True
    return False


def atomic(path, obj):
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2))
    tmp.replace(path)


def report(d, label, summary=None):
    stamp = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')
    print(stamp, d.name, label, flush=True)
    with open('REPORT.md', 'a') as out:
        print(f'\n## {stamp} {d.name} {label}\n', file=out)
        if summary:
            for k,v in summary['groups'].get('all', {}).items():
                print(f"- {k} 完成 {v['ok']}/{v['n']}，低于 200 ms 有 {v['under200']}，P50/P95/P99 为 {v['p50']}/{v['p95']}/{v['p99']} ms", file=out)
            print('- 计数', json.dumps(summary['counts']), file=out)
            atomic(ROOT/'latest.json', dict(at=stamp, trial=d.name, state=label, **summary))


def wait_for_data():
    d = Path('/opt/lab133/w08')
    deadline = time.monotonic() + 2400
    while not stop() and time.monotonic() < deadline:
        if (any(r.get('kind') == 'end' for r in read(d/'ads.jsonl'))
                and any('end' in r for r in read(d/'live.jsonl'))
                and any(r.get('kind') == 'finished' for r in read(ROOT/'pilot/events.jsonl'))):
            return not (restricted(d) or restricted(ROOT/'pilot') or
                        any(r.get('halted') for r in read(d/'live.jsonl')))
        time.sleep(5)
    return False


def strategy(seed):
    # One pure-ad window for every three blended windows, alternate filters per mode.
    mode = 'pure' if (seed - 1) % 4 == 0 else 'blended'
    index = (seed + 3) // 4 if mode == 'pure' else seed - (seed + 3) // 4
    return mode, 2 * seed + index % 2


def trial(d, seed):
    d.mkdir(mode=0o700)
    report(d, '启动')
    mode, trial_seed = strategy(seed)
    child = subprocess.Popen([sys.executable, '-B', str(ROOT/'trial.py'), '900', str(trial_seed), mode],
                             cwd=d, start_new_session=True)
    end = time.monotonic() + 1120
    tick = time.monotonic() + 75
    try:
        while child.poll() is None:
            if stop() or time.monotonic() > end or restricted(d):
                return False
            if time.monotonic() > tick:
                report(d, '本窗采集中，含未完成请求', score([d]))
                tick += 120
            time.sleep(5)
        return (child.returncode == 0 and not restricted(d) and
                any(r.get('kind') == 'finished' and r['count'] for r in read(d/'events.jsonl')))
    finally:
        if child.poll() is None:
            os.killpg(child.pid, signal.SIGTERM)
            try:
                child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait()


def main():
    os.umask(0o077)
    report(ROOT, '等待 R133 末窗及试运行完成')
    if not wait_for_data():
        report(ROOT, '前置检查失败或停止')
        return 1
    completed = sorted(ROOT.glob('cycle-*/result.json'))
    dirs = [p.parent for p in completed]
    for seed in range(len(dirs)+1, 100000):
        if stop():
            report(ROOT, '停止标记或磁盘保留')
            return 0
        d = ROOT/f'cycle-{seed:05d}'
        if d.exists() or not trial(d, seed):
            report(d, '未完成，保留原始数据并停止')
            return 1
        dirs.append(d)
        current = score([d])
        atomic(d/'result.json', current)
        report(d, '本窗完成', current)
        mode = strategy(seed)[0]
        same = [p for p in dirs if strategy(int(p.name.split('-')[1]))[0] == mode]
        combined = score(same)
        atomic(ROOT/f'cumulative-{mode}.json', combined)
        report(d, mode + ' 累计', combined)
        if combined['counts'].get('conflicts'):
            report(d, '发现摘要冲突，等待核验')
            return 1
        if len(same) >= 2 and goal(combined):
            report(d, '达到候选门槛，继续独立复核', combined)
            other = [score([p]) for p in same[-2:]]
            if all(goal(s) for s in other):
                report(d, '连续两窗通过预设门槛，停止采样供复查', combined)
                return 0
        time.sleep(30)


if __name__ == '__main__':
    sys.exit(main())

