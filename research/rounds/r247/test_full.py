import hashlib,queue,unittest
from unittest import mock
import analyze_full,full_shadow as f,multichain_shadow as base

class TestFull(unittest.TestCase):
    def mh(self,seed):
        return '1220'+hashlib.sha256(seed).hexdigest()

    def test_content_key_distinguishes_codec(self):
        mh=self.mh(b'x')
        raw=f.probe.rawcid(mh)
        pb=base.metadata_cid('pb_token_ipfs',mh)
        self.assertNotEqual(f.content_key(raw),f.content_key(pb))
        self.assertTrue(f.content_key(raw).startswith('85:'))
        self.assertTrue(f.content_key(pb).startswith('112:'))

    def test_fractional_rate_limiter_grants_tokens(self):
        limiter=f.RateLimiter(.5)
        limiter.acquire()
        limiter.updated-=4
        limiter.acquire()

    def test_consider_enqueues_every_eligible_hash_once(self):
        state=f.State();q=queue.Queue(maxsize=4);mh=self.mh(b'x')
        info={'mh':mh,'t':1,'ad':'a','entries':'e','page':0,'last_modified':''}
        state.consider(mh,info,q);state.consider(mh,info,q)
        self.assertEqual(q.qsize(),1)
        self.assertEqual(state.counts['entry_duplicates'],1)
        self.assertEqual(state.counts['probe_enqueued'],1)

    def test_probe_retries_transient_500_once(self):
        mh=self.mh(b'meta');state=f.State();q=queue.Queue()
        item={'mh':mh,'t':1,'ad':'a','page':0,'last_modified':''}
        def response(status):
            r=mock.Mock();r.status_code=status;r.raw=mock.Mock();r.raw.read.return_value=b'';return r
        session=mock.Mock();session.get.side_effect=[response(500),response(206)]
        with mock.patch.object(f.time,'sleep'):
            f.probe_one(item,'http://kubo',state,q,mock.Mock(),session)
        row=state.probes[mh]
        self.assertEqual(row['attempts'],2)
        self.assertEqual(row['status'],206)
        self.assertEqual(session.get.call_count,2)

    def test_probe_404_is_delayed_retry_not_immediate_retry(self):
        mh=self.mh(b'meta');state=f.State();imageq=queue.Queue();retryq=queue.Queue()
        item={'mh':mh,'t':1,'ad':'a','page':0,'last_modified':''}
        r=mock.Mock();r.status_code=404;r.raw=mock.Mock();r.raw.read.return_value=b''
        session=mock.Mock();session.get.return_value=r
        with mock.patch.object(f,'fetch_bitswap_block',return_value={'error':'missing'}):
            f.probe_one(item,'http://kubo',state,imageq,mock.Mock(),session,retryq)
        row=state.probes[mh]
        self.assertEqual(row['attempts'],1)
        self.assertEqual(row['retry_scheduled'],1)
        self.assertEqual(session.get.call_count,1)
        self.assertEqual(state.retry_pending,1)
        self.assertTrue(retryq.empty())

    def test_probe_404_bitswap_fallback_can_validate_block(self):
        data=b'meta';mh=self.mh(data);state=f.State();imageq=queue.Queue();retryq=queue.Queue()
        item={'mh':mh,'t':1,'ad':'a','page':0,'last_modified':''}
        r=mock.Mock();r.status_code=404;r.raw=mock.Mock();r.raw.read.return_value=b''
        session=mock.Mock();session.get.return_value=r
        with mock.patch.object(f,'fetch_bitswap_block',return_value={'status':200,'data':data,'verified':True}):
            f.probe_one(item,'http://kubo',state,imageq,mock.Mock(),session,retryq)
        row=state.probes[mh]
        self.assertTrue(row['verified'])
        self.assertEqual(row['transport'],'bitswap_fallback')
        self.assertTrue(retryq.empty())

    def test_retry_shutdown_drains_cascading_retry(self):
        state=f.State();retryq=queue.Queue();imageq=queue.Queue();item={'mh':self.mh(b'meta'),'t':1,'ad':'a','page':0,'retry_round':1}
        def cascading(item,api,state,imageq,limiter,session,retryq):
            if item.get('retry_round')==1:
                retry=dict(item);retry['retry_round']=2
                f.schedule_retry(retry,0,retryq,state)
        with mock.patch.object(f,'probe_one',side_effect=cascading):
            workers=f.retry_workers(1,retryq,'http://kubo',state,imageq,mock.Mock())
            f.schedule_retry(item,.01,retryq,state)
            alive,pending,inflight=f.join_retry_workers(retryq,workers,2,state)
        self.assertEqual((alive,pending,inflight),(0,0,0))

    def test_rate_limiter_cooldown_blocks_immediate_retry(self):
        limiter=f.RateLimiter(100);limiter.backoff(.03)
        start=f.time.monotonic();limiter.acquire()
        self.assertGreaterEqual(f.time.monotonic()-start,.025)

    def test_bitswap_baseline_transport_does_not_use_gateway(self):
        mh=self.mh(b'meta');cid=f.probe.rawcid(mh);state=f.State();q=queue.Queue()
        job={'cid':cid,'mh':mh,'mint':'m','event_t':1.0}
        with mock.patch.object(f,'fetch_bitswap_block',return_value={'error':'missing'}) as bitswap,\
             mock.patch.object(f,'fetch_exact_block') as gateway:
            f.baseline_one(job,'http://kubo',state,q,mock.Mock(),'bitswap')
        self.assertEqual(bitswap.call_count,3)
        gateway.assert_not_called()
        self.assertEqual(state.baseline_meta[mh]['transport'],'bitswap')

    def test_repeat_metrics_stay_empty_without_repeat_events(self):
        mh=self.mh(b'meta')
        rows=[{'kind':'create','t':2.0,'mint':'a','cid':'cid','mh':mh,'repeat':False}]
        result=analyze_full.summarize(rows)
        self.assertEqual(result['repeat_combined_within_3s'],0)

    def test_shared_image_waits_for_metadata_binding(self):
        mh1=self.mh(b'meta1');mh2=self.mh(b'meta2');image=f.probe.rawcid(self.mh(b'image'))
        rows=[
            {'kind':'probe_result','t':1.0,'mh':mh1,'validated_t':1.1,'done_t':1.2,'content_kind':'raw_token_ipfs','metadata_write':'written','image':image},
            {'kind':'image_result','t':1.2,'meta_mh':mh1,'image':image,'complete':True,'done_t':2.0},
            {'kind':'baseline_image_result','t':1.2,'meta_mh':mh1,'image':image,'complete':True,'done_t':2.0},
            {'kind':'probe_result','t':8.5,'mh':mh2,'validated_t':9.0,'done_t':9.2,'content_kind':'raw_token_ipfs','metadata_write':'written','image':image},
            {'kind':'baseline_metadata_result','t':8.0,'event_t':8.0,'mint':'b','cid':'cid','mh':mh2,'validated_t':10.0,'done_t':10.1,'content_kind':'raw_token_ipfs','metadata_write':'written','image':image},
            {'kind':'create','t':8.0,'mint':'b','cid':'cid','mh':mh2,'repeat':False},
        ]
        row=analyze_full.summarize(rows)['correlated'][0]
        self.assertEqual(row['shadow_image_delay_ms'],1000.0)
        self.assertEqual(row['baseline_image_delay_ms'],2000.0)
        self.assertFalse(row.get('shadow_image_ready_before'))
        self.assertFalse(row.get('baseline_image_ready_before'))

    def test_analyze_shadow_baseline_and_copycat(self):
        mh=self.mh(b'meta');image=f.probe.rawcid(self.mh(b'image'))
        rows=[
            {'kind':'scan_page','t':1.0,'ad':'a','entries':'e','page':0,'mh':[mh],'last_modified':''},
            {'kind':'probe_result','t':1.1,'mh':mh,'validated_t':1.2,'done_t':1.3,'content_kind':'raw_token_ipfs','metadata_write':'written','image':image,'ms':100,'scan_to_probe_ms':100},
            {'kind':'image_result','t':1.2,'meta_mh':mh,'image':image,'complete':True,'done_t':1.5,'bytes':1000},
            {'kind':'create','t':2.0,'mint':'a','cid':'cid','mh':mh,'repeat':False},
            {'kind':'create','t':4.0,'mint':'b','cid':'cid','mh':mh,'repeat':True},
            {'kind':'baseline_metadata_result','t':2.0,'event_t':2.0,'mint':'a','cid':'cid','mh':mh,'validated_t':2.2,'done_t':2.3,'content_kind':'raw_token_ipfs','metadata_write':'written','image':image},
            {'kind':'baseline_image_result','t':2.1,'meta_mh':mh,'image':image,'complete':True,'done_t':3.5,'bytes':1000},
        ]
        result=analyze_full.summarize(rows)
        self.assertEqual(result['first_events_shadow_image_before'],1)
        self.assertEqual(result['all_events_shadow_image_before'],2)
        self.assertEqual(result['baseline_within_1s'],1)
        self.assertEqual(result['baseline_within_3s'],2)
        self.assertEqual(result['baseline_within_5s'],2)
        self.assertEqual(result['combined_within_1s'],2)
        self.assertEqual(result['repeat_baseline_cache_before'],1)
        row=result['correlated'][0]
        self.assertEqual(row['baseline_image_delay_ms'],1500.0)
        self.assertEqual(row['combined_image_delay_ms'],0)

if __name__=='__main__':unittest.main()
