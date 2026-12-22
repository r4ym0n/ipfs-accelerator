import email.utils,hashlib,queue,unittest
from unittest import mock
import analyze_shadow,chain_check,multichain_shadow as m,oracle_check

class TestShadow(unittest.TestCase):
    def test_metadata_cid_raw(self):
        digest=hashlib.sha256(b'x').digest()
        mh=(b'\x12\x20'+digest).hex()
        self.assertEqual(m.metadata_cid('raw_token_ipfs',mh),m.probe.rawcid(mh))

    def test_consider_deduplicates_and_budgets(self):
        state=m.State(1.0,1)
        q=queue.Queue(maxsize=2)
        key=(b'\x12\x20'+hashlib.sha256(b'x').digest()).hex()
        info={'mh':key,'t':1,'ad':'a','entries':'e','page':0,'last_modified':''}
        state.consider(key,info,q)
        state.consider(key,info,q)
        self.assertEqual(q.qsize(),1)
        self.assertEqual(state.counts['entry_duplicates'],1)
        other=(b'\x12\x20'+hashlib.sha256(b'y').digest()).hex()
        state.consider(other,{**info,'mh':other},q)
        self.assertEqual(q.qsize(),1)

    def test_pre_state(self):
        state=m.State(0,0)
        mh='1220'+hashlib.sha256(b'x').hexdigest()
        state.entries[mh]={'t':9.0}
        state.probes[mh]={'validated_t':9.5,'content_kind':'raw_token_ipfs','metadata_write':'written','done_t':9.6}
        state.images[mh]={'complete':True,'done_t':9.8}
        row=m.pre_state(state,mh,10.0)
        self.assertTrue(row['entry_before'])
        self.assertEqual(row['metadata_lead_ms'],400.0)
        self.assertEqual(row['image_lead_ms'],200.0)

    def test_analyze_metadata_and_image_prehit(self):
        mh='1220'+hashlib.sha256(b'x').hexdigest()
        rows=[
            {'kind':'scan_page','t':1.0,'ad':'a','entries':'e','page':0,'mh':[mh],'last_modified':''},
            {'kind':'probe_result','t':1.1,'mh':mh,'validated_t':1.2,'done_t':1.3,'content_kind':'raw_token_ipfs','verified':True,'metadata_write':'written'},
            {'kind':'image_result','t':1.2,'meta_mh':mh,'complete':True,'done_t':1.4},
            {'kind':'create','t':2.0,'mint':'mint','cid':'cid','mh':mh,'signature':'sig'},
        ]
        result=analyze_shadow.summarize(rows)
        self.assertEqual(result['events_metadata_ready_before'],1)
        self.assertEqual(result['events_image_ready_before'],1)
        self.assertEqual(result['metadata_lead_ms_p50'],700.0)

    def test_analyze_failed_write_is_not_ready(self):
        mh='1220'+hashlib.sha256(b'x').hexdigest()
        rows=[{'kind':'probe_result','mh':mh,'validated_t':1.2,'done_t':1.3,'content_kind':'raw_token_ipfs','metadata_write':'failed'},
              {'kind':'create','t':2.0,'mint':'mint','cid':'cid','mh':mh}]
        self.assertEqual(analyze_shadow.summarize(rows)['events_metadata_ready_before'],0)

    def test_analyze_shared_image_alias(self):
        meta1='1220'+hashlib.sha256(b'meta1').hexdigest()
        meta2='1220'+hashlib.sha256(b'meta2').hexdigest()
        image_mh='1220'+hashlib.sha256(b'image').hexdigest()
        image_cid=m.probe.rawcid(image_mh)
        rows=[
            {'kind':'probe_result','mh':meta2,'validated_t':1.1,'done_t':1.2,'content_kind':'raw_token_ipfs','metadata_write':'written','image':image_cid},
            {'kind':'image_result','meta_mh':meta1,'image':image_cid,'complete':True,'done_t':1.5},
            {'kind':'create','t':2.0,'mint':'mint','cid':'cid','mh':meta2},
        ]
        result=analyze_shadow.summarize(rows)
        self.assertEqual(result['events_image_ready_before'],1)

    def test_analyze_shared_image_requires_same_codec(self):
        meta1='1220'+hashlib.sha256(b'meta1').hexdigest()
        meta2='1220'+hashlib.sha256(b'meta2').hexdigest()
        image_mh='1220'+hashlib.sha256(b'image').hexdigest()
        raw_image=m.probe.rawcid(image_mh)
        pb_image=m.metadata_cid('pb_token_ipfs',image_mh)
        rows=[
            {'kind':'probe_result','mh':meta2,'validated_t':1.1,'done_t':1.2,'content_kind':'raw_token_ipfs','metadata_write':'written','image':pb_image},
            {'kind':'image_result','meta_mh':meta1,'image':raw_image,'complete':True,'done_t':1.5},
            {'kind':'create','t':2.0,'mint':'mint','cid':'cid','mh':meta2},
        ]
        self.assertEqual(analyze_shadow.summarize(rows)['events_image_ready_before'],0)

    def test_analyze_keeps_earliest_publication(self):
        mh='1220'+hashlib.sha256(b'x').hexdigest()
        rows=[
            {'kind':'scan_page','t':4.0,'ad':'new','entries':'e','page':0,'mh':[mh],'last_modified':email.utils.formatdate(4.0)},
            {'kind':'scan_page','t':4.5,'ad':'old','entries':'e','page':0,'mh':[mh],'last_modified':email.utils.formatdate(1.0)},
            {'kind':'create','t':3.0,'mint':'mint','cid':'cid','mh':mh},
        ]
        row=analyze_shadow.summarize(rows)['correlated'][0]
        self.assertFalse(row['entry_before_scan'])
        self.assertTrue(row['entry_before_publish'])

    def test_depth_limited_ad_backfills_when_rediscovered(self):
        state=m.State(0,0);probeq=queue.Queue();rows=[]
        objects={
            'limit':({'PreviousID':{'/':'prev'},'Entries':{'/':''}},''),
            'prev':({'Entries':{'/':''}},''),
        }
        with mock.patch.object(m,'get_json',lambda session,key:objects[key]),mock.patch.object(m,'emit',rows.append):
            m.scan_ad('limit',1.0,'test',state,probeq,depth=1,max_backfill=1)
            m.scan_ad('limit',2.0,'test',state,probeq,depth=0,max_backfill=1)
        ads=[r['ad'] for r in rows if r['kind']=='scan_ad']
        self.assertEqual(ads,['limit','prev'])

    def test_oracle_keeps_reused_metadata_events(self):
        rows=[{'mh':'same','entry_before_scan':True,'mint':'a'},{'mh':'same','entry_before_scan':True,'mint':'b'}]
        self.assertEqual([r['mint'] for r in oracle_check.selected_rows(rows)],['a','b'])

    def test_base58_roundtrip_empty_one(self):
        self.assertEqual(chain_check.b58decode('1'),b'\0')
        self.assertEqual(chain_check.b58decode('2'),b'\x01')

if __name__=='__main__':unittest.main()
