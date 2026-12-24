from pathlib import Path
s=Path('research/rounds/r114/httpsleg.py').read_text()
s=s.replace("META={'meta.", "META={'pub-7f44ca74ee814c7e8b057d3c8cf44474.r2.dev','meta.")
s=s.replace('    if not isinstance(ref,str)',r"""    if isinstance(ref,str) and 'pbs.twimg.com' in hosts and re.fullmatch(r'https://pbs[.]twimg[.]com/media/[A-Za-z0-9_-]{1,100}(?:[.](?:jpg|png|webp))?[?](?:format=(?:jpg|png|webp)&name=(?:small|medium|large|orig|[0-9]{1,4}x[0-9]{1,4})|name=(?:small|medium|large|orig|[0-9]{1,4}x[0-9]{1,4})&format=(?:jpg|png|webp))',ref):
        return urllib.parse.urlsplit(ref)
    if not isinstance(ref,str)""")
s=s.replace("c.request('GET',u.path,", "c.request('GET',u.path+('?' + u.query if u.query else ''),")
s=s.replace("        u=target(r['ref'],META)","""        h=urllib.parse.urlsplit(r['ref']).hostname or ''
        if re.fullmatch('[a-z0-9.-]{1,100}',h):x['host']=h
        u=target(r['ref'],META)""")
Path('research/rounds/r115/httpsleg.py').write_text(s)
