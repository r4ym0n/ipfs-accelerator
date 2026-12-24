from ad_replay import links, batches, filters


def test_order_window_and_negative_control():
    cid = 'bafkreidpf4ofw46fskiley6t4yjautjjwj2mugljph4gjlwtfqppdgi7gu'
    from fetchd import decode_cid
    key = '1220' + decode_cid(cid)[2].hex()
    pages = [dict(window=w, t=t, ad=a, more=False, mh=[key])
             for w, t, a in [('a', 1, 'p'), ('a', 3, 'q'), ('b', 4, 'r')]]
    ads = {(p['window'], p['ad']): dict(prev='p' if i else None, protocol='8012', ctx_entry=True)
           for i, p in enumerate(pages)}
    rows = [dict(window=p['window'], i=i, done=10, image=cid, lead=1,
                 t=p['t'], n=1, group='small') for i, p in enumerate(pages)]
    index = {('a', key): [0, 1], ('b', key): [2]}
    stats = links(rows, pages, ads, index)
    assert stats['actual']['prior_5s'] == 1
    assert stats['actual']['previous_ad'] == 1
    assert stats['same_window_control']['total'] == 2
    assert batches(rows, pages, ads, index)['pairs'] == {'SS': 1}
    assert filters(rows, pages, ads, index)['all/total']['early'] == 3
