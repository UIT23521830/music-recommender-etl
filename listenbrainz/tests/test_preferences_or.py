"""Positive feedback OR high repetition, explicit flags, raw-history activity."""

from argparse import Namespace
from io import BytesIO
import json
import tarfile
from unittest import mock
import zstandard

import pipeline
from lb_etl import policy,export,metadata,profiles,scan
from test_pipeline import Isolated,SONG1,SONG2,event
import test_pipeline as fixtures


class PreferencesOrTests(Isolated):
    def dataset(self,counts=(10,501),loves=(SONG1,)):
        fixtures.ExportTests.fixture_dataset(self)
        with self.state.db:
            self.state.set('plan',{'policy':policy.make_policy('interactions')})
            self.state.db.execute('DELETE FROM listens')
            self.state.db.execute('DELETE FROM batches')
            self.state.db.execute('DELETE FROM feedback WHERE recording_mbid NOT IN ('+','.join('?' for _ in loves)+')' if loves else 'DELETE FROM feedback',tuple(loves))
            self.state.db.execute("UPDATE users SET data=json_remove(data,'$.age','$.gender','$.country')")
            self.state.set('listens_stored_count',0)
        rows=[]
        for mid,n in zip((SONG1,SONG2),counts):
            start=len(rows)
            rows.extend(event(1500000000+(start+i)*86400,mid=mid) for i in range(n))
        if rows:
            scan.commit_batch(self.state,{'header_offset':0,'name':'fixture'},0,0,rows,{2:'fixture-user'},
                              {'tar_offset':100,'group':0,'batch':1})

    def result(self,force=False):
        manifest=export.publish(self.state,force=force)
        folder=(self.root/self.state.get('published_manifest')).parent
        tables={name:[json.loads(s) for s in (folder/(name+'.jsonl')).read_text().splitlines()]
                for name in ('preferences','users','listens','feedback','users-all-candidates')}
        return manifest,tables

    def test_love_only_and_frequent_only_both_retained_with_distinct_flags(self):
        self.dataset()
        manifest,t=self.result()
        self.assertEqual(manifest['version'],3)
        self.assertEqual(manifest['users_qualified'],1)
        p={r['recording_mbid']:r for r in t['preferences']}
        self.assertEqual(p[SONG1]['selection_reason'],'love_only')
        self.assertEqual(p[SONG2]['selection_reason'],'high_frequency_only')
        self.assertTrue(p[SONG1]['is_loved']);self.assertFalse(p[SONG1]['is_high_frequency'])
        self.assertFalse(p[SONG2]['is_loved']);self.assertTrue(p[SONG2]['is_high_frequency'])
        self.assertIsNone(p[SONG2]['observed_feedback_score'])
        self.assertEqual(p[SONG2]['feedback_status'],'no_positive_feedback_observed')
        self.assertEqual(len(t['listens']),511)
        self.assertEqual(len(t['feedback']),1)
        self.assertTrue(all(r['selection_reason'] in ('love_only','high_frequency_only') for r in t['listens']))

    def test_both_flag_and_500_boundary(self):
        self.dataset(counts=(501,500),loves=(SONG1,))
        _,t=self.result()
        self.assertEqual(len(t['preferences']),1)
        self.assertEqual(t['preferences'][0]['selection_reason'],'both')
        self.assertEqual(t['preferences'][0]['user_recording_listen_count'],501)
        self.assertEqual(len(t['listens']),501)
        self.assertEqual(t['feedback'][0]['selection_reason'],'both')

    def test_500_with_love_is_retained(self):
        self.dataset(counts=(500,0),loves=(SONG1,))
        _,t=self.result()
        self.assertEqual(t['preferences'][0]['selection_reason'],'love_only')
        self.assertEqual(len(t['listens']),500)

    def test_user_with_no_loves_can_qualify_by_frequent_item(self):
        self.dataset(counts=(501,0),loves=())
        manifest,t=self.result()
        self.assertEqual(manifest['users_qualified'],1)
        self.assertEqual(t['users'][0]['distinct_retained_loved_recordings'],0)
        self.assertEqual(t['preferences'][0]['selection_reason'],'high_frequency_only')
        self.assertEqual(t['feedback'],[])

    def test_zero_listen_love_gets_preference_row_without_fake_events(self):
        self.dataset(counts=(0,501),loves=(SONG1,))
        _,t=self.result()
        p={r['recording_mbid']:r for r in t['preferences']}
        self.assertEqual(p[SONG1]['user_recording_listen_count'],0)
        self.assertEqual(p[SONG1]['selection_reason'],'love_only')
        self.assertEqual(len(t['listens']),501)
        self.assertFalse(any(r['recording_mbid']==SONG1 for r in t['listens']))

    def test_activity_includes_unmapped_old_listen_before_filtering(self):
        self.dataset(counts=(1,0),loves=(SONG1,))
        raw=event(1500000000-100*86400);raw['recording_mbid']=None
        scan.commit_batch(self.state,{'header_offset':0,'name':'fixture'},0,1,[raw],{2:'fixture-user'},
                          {'tar_offset':100,'group':0,'batch':2})
        manifest,t=self.result()
        self.assertEqual(manifest['users_qualified'],1)
        self.assertEqual(t['users'][0]['history_span_days'],100)
        self.assertEqual(t['users'][0]['retained_history_span_days'],0)
        self.assertEqual(len(t['listens']),1)

    def test_exactly_60_raw_days_fails(self):
        self.dataset(counts=(1,0),loves=(SONG1,))
        raw=event(1500000000-60*86400);raw['recording_mbid']=None
        scan.commit_batch(self.state,{'header_offset':0,'name':'fixture'},0,1,[raw],{2:'fixture-user'},
                          {'tar_offset':100,'group':0,'batch':2})
        manifest,_=self.result()
        self.assertEqual(manifest['users_qualified'],0)

    def test_loved_item_still_needs_mapping_metadata(self):
        self.dataset()
        with self.state.db:
            self.state.db.execute("UPDATE recordings SET data=json_set(data,'$.title','Wrong remix') WHERE mbid=?",(SONG1,))
            self.state.db.execute("UPDATE artists SET data=json_remove(data,'$.name')")
        manifest,t=self.result()
        self.assertEqual(manifest['users_qualified'],0)
        self.assertEqual(t['preferences'],[])

    def test_complete_metadata_option_does_not_silently_accept_missing_genre(self):
        self.dataset(counts=(501,0),loves=(SONG1,))
        with self.state.db:
            self.state.set('plan',{'policy':policy.make_policy('interactions',metadata_policy='complete')})
            self.state.db.execute("UPDATE recordings SET data=json_set(data,'$.metadata_complete',0,'$.genres',json('[]'))")
        self.assertEqual(self.result()[0]['users_qualified'],0)

    def test_repeat_export_and_rebuild_preserve_preference_counts(self):
        self.dataset()
        first,t=self.result()
        again=export.publish(self.state)
        self.assertEqual(first['input_signature'],again['input_signature'])
        self.assertEqual(self.result(force=True)[1]['preferences'],t['preferences'])
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM user_preferences').fetchone()[0],2)

    def test_old_checkpoint_rule_cannot_silently_change(self):
        for version in (1,2):
            old=policy.make_policy('interactions',version=version)
            self.assertFalse(policy.preference_or(old))
            self.assertEqual(policy.requested(Namespace(),old),old)
            with self.assertRaises(ValueError):policy.requested(Namespace(selection_rule='love-or-frequent'),old)

    def test_low_count_and_zero_love_candidate_is_not_rejected_early(self):
        p=policy.make_policy('interactions')
        source={'url':'offline','fetched_at_utc':'2026-01-01'}
        http=mock.Mock()
        http.cached.side_effect=[({'payload':{'count':2}},source),({'user':{'name':'fixture-user','id':2}},source),
                                 ({'total_count':0,'feedback':[]},source)]
        with self.state.db:
            self.state.set('plan',{'policy':p})
            self.state.db.execute("INSERT INTO users(name,seed_count) VALUES ('fixture-user',1)")
        self.assertTrue(profiles.prepare_profiles(self.state,http))
        self.assertEqual(self.state.db.execute('SELECT status FROM users').fetchone()[0],'eligible')

    def test_prefilter_counts_old_unmapped_event_for_raw_span(self):
        self.dataset(counts=(1,0),loves=(SONG1,))
        raw=event(1500000000-100*86400);raw['recording_mbid']=None
        scan.commit_batch(self.state,{'header_offset':0,'name':'fixture'},0,1,[raw],{2:'fixture-user'},
                          {'tar_offset':100,'group':0,'batch':2})
        with self.state.db:
            self.state.db.execute("UPDATE recordings SET status='pending'")
        metadata.select_metadata_candidates(self.state)
        self.assertEqual(self.state.db.execute('SELECT passes FROM candidate_metrics').fetchone()[0],1)
        self.assertEqual(self.state.db.execute('SELECT status FROM recordings WHERE mbid=?',(SONG1,)).fetchone()[0],'pending')

    def test_portable_documentation_is_published_and_checked(self):
        self.dataset()
        manifest,_=self.result()
        folder=(self.root/self.state.get('published_manifest')).parent
        self.assertIn('love_only',(folder/'README.md').read_text(encoding='utf-8'))
        self.assertIn('selection_reason',manifest['field_definitions'])
        export.check_manifest(folder/'manifest.json')
        (folder/'README.md').write_text('corrupted glossary',encoding='utf-8')
        with self.assertRaisesRegex(ValueError,'README checksum'):export.check_manifest(folder/'manifest.json')

    def test_discovery_does_not_require_a_positive_feedback_seed(self):
        with self.state.db:
            self.state.set('plan',{'policy':policy.make_policy('interactions')})
        line=json.dumps({'user_name':'no-loved-items','feedback':-1}).encode()+b'\n'
        body=BytesIO()
        with tarfile.open(fileobj=body,mode='w') as archive:
            member=tarfile.TarInfo('fixture/data.json');member.size=len(line)
            archive.addfile(member,BytesIO(line))
        p=self.root/'feedback-source.tar.zst'
        p.write_bytes(zstandard.ZstdCompressor().compress(body.getvalue()))
        with mock.patch.object(profiles,'download_feedback',return_value=(p,'fixture-checksum')):
            self.assertTrue(profiles.seed_users(self.state,None,{}))
        self.assertEqual(self.state.db.execute('SELECT name,seed_count FROM users').fetchone()[0],'no-loved-items')
        self.assertFalse(p.exists())
