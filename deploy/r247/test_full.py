import hashlib,queue,unittest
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

    def test_repeat_metrics_stay_empty_without_repeat_events(self):
        mh=self.mh(b'meta')
        rows=[{'kind':'create','t':2.0,'mint':'a','cid':'cid','mh':mh,'repeat':False}]
        result=analyze_full.summarize(rows)
        self.assertEqual(result['repeat_combined_within_3s'],0)

    def test_analyze_shadow_baseline_and_copycat(self):
        mh=self.mh(b'meta');image=f.probe.rawcid(self.mh(b'image'))
        rows=[
            {'kind':'scan_page','t':1.0,'ad':'a','entries':'e','page':0,'mh':[mh],'last_modified':''},
            {'kind':'probe_result','t':1.1,'mh':mh,'validated_t':1.2,'done_t':1.3,'content_kind':'raw_token_ipfs','metadata_write':'written','image':image,'ms':100,'scan_to_probe_ms':100},
            {'kind':'image_result','t':1.2,'meta_mh':mh,'image':image,'complete':True,'done_t':1.5,'bytes':1000},
            {'kind':'create','t':2.0,'mint':'a','cid':'cid','mh':mh,'repeat':False},
            {'kind':'create','t':4.0,'mint':'b','cid':'cid','mh':mh,'repeat':True},
            {'kind':'baseline_metadata_result','t':2.0,'event_t':2.0,'mint':'a','cid':'cid','mh':mh,'content_kind':'raw_token_ipfs','metadata_write':'written','image':image},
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
