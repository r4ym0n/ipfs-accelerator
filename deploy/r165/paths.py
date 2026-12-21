"""R161 exact sample paths. Fixed fixtures, not inferred caller identities."""
import subprocess, json, tempfile, time, socket, hashlib, http.client, concurrent.futures
from pathlib import Path
cases=[
  {
    "i": 2,
    "root": "QmaRZ3WHfgPi5TYwtAaE1v8NmTzggQZTBkDz7AcTqP13Jj",
    "name": "4676",
    "meta_sha": "09a43e9da7dc26a7a376b70c5f8ccaa4ffeac93993e1eff41e298d25f232d166",
    "image": "bafkreidnnlv7pvwyfneyv577jllky7h6kxs5r7r6lqo6vqu3osyaqepxiu",
    "path": "",
    "sha": "6d6aebf7d6d82b498af7ff4ad6ac7cfe55e5d8fe3e5c1deac29b74b00811f745"
  },
  {
    "i": 4,
    "root": "QmTMHjh6J7aLoCUotayBgYAMMyPo4PLxBJkCgiYeWnczpo",
    "name": "1",
    "meta_sha": "088452b005612a4a523b042fdbe5b5d2fe644d46f2a62243bbd42642f1b4927d",
    "image": "bafkreihhtppxqcyli5lysfdusj5hqipow3n5vv7ft572hhqxfniq6edloe",
    "path": "",
    "sha": "e79bdf780b0b4757891474927a7821eeb6dbdad7e59f7fa39e172b510f106b71"
  },
  {
    "i": 6,
    "root": "QmYy721wqFKaKtQmbvW6kNw4xbpMR2b4CHoFHkMP362XAo",
    "name": "1",
    "meta_sha": "091aa82b39b4ae41f6c72edf603dea337c34d5cd310adce8897ee5cc172d1348",
    "image": "bafybeihsksutrrlpqtmrl6hmwrmflqrsillbm5ry6pqu766gsarfavpu3e",
    "path": "",
    "sha": "064d38e26d4534ee52b36478e0e45d221b857ffb4a8bc7e6bf44411906aac2cd"
  },
  {
    "i": 7,
    "root": "QmVu2noy8xgJ319UQxvCokuQ1MnwHv9uv8YkfACDiABDmP",
    "name": "1",
    "meta_sha": "80b25096b22f3a8f09ebd87fbe9fcaa4a05eb30032902129205d63cbaac0486d",
    "image": "bafybeiaov4syymobbok2qny5a6v7asglbuf7bvcy2kt2ja3fmqb36i3nwi",
    "path": "",
    "sha": "5c255f6bfe997b84166297e2550c7f378b8b7e25ab7719841fab0ab416e7b502"
  },
  {
    "i": 8,
    "root": "bafybeid5hrycwpdnjvoahidkmkasio4x6pomzdl63iktix3qbmwkvnidhq",
    "name": "13970.json",
    "meta_sha": "b448790fbc977b5038b555a0dd38efcc972aee2cb58a41364bd3d8f47839962f",
    "image": "bafybeidv5bwawo4fjb5p4nzlemfioqrwi3gafwwppx3mwh3nwzoeyp33we",
    "path": "/13970.png",
    "sha": "38b4ed82ad1dfe8fe6618eeb142e4fdd93892fd1d062208e2e8a6fa50e516879"
  }
]
def read(path,sha):
    h=http.client.HTTPConnection("127.0.0.1",29881,timeout=34)
    try:
        h.request("GET","/ipfs/"+path)
        r=h.getresponse()
        b=r.read(2<<20)
        if r.status!=200 or hashlib.sha256(b).hexdigest()!=sha:
            raise ValueError(r.status)
        return b
    finally:h.close()

def trial(r):
    start=time.monotonic()
    def ms():return round((time.monotonic()-start)*1000)
    x={'i':r['i']}
    try:
        obj=json.loads(read(r['root']+'/'+r['name'],r['meta_sha']))
        x['meta']=ms()
        target=r['image']+r['path']
        ref=obj['image'].split('?')[0]
        if ref!=target and not ref.endswith('/'+target):
            raise ValueError('binding')
        read(target,r['sha'])
        x['ok']=True
    except Exception as e:
        x['error']=type(e).__name__
        if isinstance(e,ValueError):x['reason']=str(e)[:16]
    x['ms']=ms()
    print(json.dumps(x),flush=True)

if __name__=='__main__':
    for port in (29502,29881):
        with socket.socket() as s:s.bind(('127.0.0.1',port))
    wd=tempfile.mkdtemp(dir='runs/r165')
    with open(wd+'/lab.log','w') as log:
        p=subprocess.Popen([str(Path('runs/r165/seeded').resolve()),'control'],cwd=wd,stdout=log,stderr=log)
        try:
            time.sleep(12)
            if p.poll() is not None:raise RuntimeError('node')
            with concurrent.futures.ThreadPoolExecutor(5) as pool:list(pool.map(trial,cases))
        finally:
            p.terminate()
            p.wait(10)
