import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '../..'))
sys.path.insert(0, os.path.join(ROOT, 'research/rounds/r272'))

import analyze_intake_lead


def test_image_cid_lead_analysis():
    rows = [
        {'kind': 'start', 't': 900},
        {'kind': 'probe_result', 'mh': 'a', 'content_kind': 'raw_token_ipfs', 'verified': True,
         'image': 'bafyimage', 'validated_t': 999.5, 'done_t': 999.6, 'status': 200},
        {'kind': 'create', 't': 1000.0, 'mh': 'a', 'mint': 'mint', 'cid': 'bafymeta'},
        {'kind': 'baseline_metadata_result', 'mh': 'a', 'content_kind': 'raw_token_ipfs', 'verified': True,
         'image': 'bafyimage', 'validated_t': 1000.2, 'done_t': 1000.3, 'status': 200},
    ]
    out = analyze_intake_lead.summarize(rows)
    assert out['all_events'] == 1
    assert out['all_image_cid_before_event'] == 1
    assert out['all_accelerated_lead_ms_p50'] == 500.0
    assert out['all_baseline_ws_to_image_cid_ms_p50'] == 200.0
    assert out['all_paired_net_lead_ms_p50'] == 700.0
    assert out['all_paired_net_positive'] == 1
