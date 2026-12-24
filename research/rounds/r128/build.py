from pathlib import Path
s=Path('research/rounds/r124/watch.py').read_text()
s=s.replace('obj,n=get(key)',"""try:obj,n=get(key)
            except (http.client.RemoteDisconnected,ConnectionResetError):
                obj,n=get(key)""")
s=s.replace("log('ad',key=key", """ctx=base64.b64decode(a['ContextID']['/']['bytes']+'===')
                    meta=base64.b64decode(a['Metadata']['/']['bytes']+'===')
                    log('ad',ctx_entry=ctx==a['Entries']['/'].encode(),protocol=meta.hex() if len(meta)<8 else 'other',fields=sorted(a),key=key""")
Path('research/rounds/r128/watch.py').write_text(s)
s=Path('research/rounds/r70/chain.py').read_text().replace("    uri=full.split('?')[0]", """    if not full:shape='zero_length'
    elif full.startswith('?'):shape='query_only'
    else:shape='present'
    uri=full.split('?')[0]""").replace('event=dict(token=key','event=dict(uri_shape=shape,token=key')
Path('research/rounds/r128/chain128.py').write_text(s)
s=Path('research/rounds/r119/run.py').read_text().replace('import service,chain,reader','import service,chain128 as chain,reader').replace("uri_kind=r['uri_kind']", "uri_kind=r['uri_kind'],uri_shape=r['uri_shape']")
Path('research/rounds/r128/run.py').write_text(s)
