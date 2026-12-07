"""Every retained user-recording pair must have >500 clean canonical listens."""

from argparse import Namespace
import json
from unittest import mock

import pipeline
from lb_etl import export,metadata,policy,scan
from test_pipeline import Isolated,SONG1,SONG2,event
import test_interaction_policy as interaction_fixtures


class PairThresholdTests(Isolated):
    def dataset(self, first=501, second=0):
        interaction_fixtures.InteractionExportTests.fixture(self,listen_scope='user-recording')
        with self.state.db:
            self.state.db.execute('DELETE FROM listens')
            self.state.db.execute('DELETE FROM batches')
            self.state.set('listens_stored_count',0)
        self.add_events(2,'fixture-user',{SONG1:first,SONG2:second},0)

    def add_events(self,uid,name,counts,batch):
        rows=[]
        for mid,n in counts.items():
            for _ in range(n):
                rows.append(event(1500000000+len(rows)*86400,mid=mid,user=uid))
        scan.commit_batch(self.state,{'header_offset':0,'name':'fixture'},0,batch,rows,{uid:name},
                          {'tar_offset':100,'group':0,'batch':batch+1})

    def output(self):
        manifest=export.publish(self.state)
        folder=(self.root/self.state.get('published_manifest')).parent
        tables={name:[json.loads(line) for line in (folder/(name+'.jsonl')).read_text().splitlines()]
                for name in ('users','users-all-candidates','listens','listens-all-mapped')}
        return manifest,tables

    def test_500_is_excluded_but_501_is_included(self):
        self.dataset(first=500)
        result,_=self.output()
        self.assertEqual(result['users_qualified'],0)
        # Use rebuild after an actual new event/revision, never mutate the policy.
        scan.commit_batch(self.state,{'header_offset':0,'name':'fixture'},0,1,
            [event(1500000000+500*86400)],{2:'fixture-user'},{'tar_offset':100,'group':0,'batch':2})
        result=export.publish(self.state,force=True)
        self.assertEqual(result['users_qualified'],1)
        self.assertEqual(result['files']['listens.jsonl']['rows'],501)

    def test_700_plays_keeps_all_700_without_a_500_row_cap(self):
        self.dataset(first=700)
        result,tables=self.output()
        self.assertEqual(result['files']['listens.jsonl']['rows'],700)
        self.assertTrue(all(r['user_recording_listen_count']==700 for r in tables['listens']))

    def test_total_600_split_between_two_songs_does_not_pass(self):
        self.dataset(first=300,second=300)
        result,tables=self.output()
        self.assertEqual(result['users_qualified'],0)
        self.assertEqual(result['listen_quality_counts']['below_user_recording_threshold'],600)
        self.assertEqual(tables['users-all-candidates'][0]['mapped_listens_before_pair_filter'],600)

    def test_only_passing_song_keeps_events_for_the_same_user(self):
        self.dataset(first=501,second=500)
        result,tables=self.output()
        self.assertEqual(result['files']['listens.jsonl']['rows'],501)
        self.assertEqual({r['recording_mbid'] for r in tables['listens']},{SONG1})
        self.assertEqual(tables['users'][0]['retained_user_recording_pairs'],1)
        self.assertEqual(result['listen_quality_counts']['below_user_recording_threshold'],500)

    def test_popularity_of_one_user_does_not_qualify_another_users_pair(self):
        self.dataset(first=600)
        with self.state.db:
            data={'user_id':'other-user','listenbrainz_numeric_id':3,'sources':[]}
            self.state.db.execute('INSERT INTO users VALUES (?,?,?,?,?)',('other-user',2,'eligible',3,json.dumps(data)))
            self.state.db.execute("INSERT INTO feedback SELECT 'other-user',ident,recording_mbid,recording_msid,score,created,data FROM feedback WHERE name='fixture-user'")
        self.add_events(3,'other-user',{SONG1:100,SONG2:501},1)
        result,tables=self.output()
        self.assertEqual(result['users_qualified'],2)
        self.assertEqual(result['files']['listens.jsonl']['rows'],1101)
        self.assertFalse(any(r['user_id']=='other-user' and r['recording_mbid']==SONG1 for r in tables['listens']))

    def test_one_invalid_mapping_reduces_501_to_500_and_excludes_pair(self):
        self.dataset(first=501)
        with self.state.db:
            self.state.db.execute("UPDATE listens SET data=json_set(data,'$.track_name','Song A (wrong remix)') WHERE event_key=(SELECT event_key FROM listens LIMIT 1)")
        result,tables=self.output()
        self.assertEqual(result['users_qualified'],0)
        self.assertEqual(result['listen_quality_counts']['mapping_metadata_conflict'],1)
        self.assertEqual(result['listen_quality_counts']['below_user_recording_threshold'],500)

    def test_canonical_redirects_are_merged_before_the_pair_threshold(self):
        self.dataset(first=501)
        alias='eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee'
        with self.state.db:
            self.state.db.execute("UPDATE listens SET recording_mbid=?,data=json_set(data,'$.recording_mbid',?,'$.source_recording_mbid',?) WHERE event_key IN (SELECT event_key FROM listens LIMIT 250)",(alias,alias,alias))
            self.state.db.execute('INSERT INTO recordings(mbid) VALUES (?)',(alias,))
            self.state.set('metadata_done',False)
        canonical=json.loads(self.state.db.execute('SELECT data FROM recordings WHERE mbid=?',(SONG1,)).fetchone()[0])
        with mock.patch.object(metadata,'recording',return_value=canonical):
            self.assertTrue(metadata.enrich(self.state,mock.Mock(),wikidata=False))
        result,tables=self.output()
        self.assertEqual(result['files']['listens.jsonl']['rows'],501)
        self.assertEqual(sum(r['source_recording_mbid']==alias for r in tables['listens']),250)
        self.assertEqual({r['recording_mbid'] for r in tables['listens']},{SONG1})

    def test_v1_checkpoint_keeps_its_old_scope_without_silent_conversion(self):
        old=policy.make_policy('interactions',version=1)
        with self.state.db:
            self.state.set('plan',{'pipeline_version':'2.1.0','batch_size':scan.BATCH_SIZE,'policy':old,'sources':{}})
            self.state.set('scan_cursor',{'tar_offset':123,'group':1,'batch':2})
        self.assertFalse(policy.per_user_recording(policy.current(self.state)))
        self.assertEqual(policy.requested(Namespace(),old),old)
        with self.assertRaises(ValueError):
            pipeline.ensure_plan(self.state,mock.Mock(),Namespace(listen_scope='user-recording'))
        self.assertEqual(self.state.get('scan_cursor')['tar_offset'],123)

    def test_pair_count_output_is_idempotent_on_repeated_export(self):
        self.dataset(first=600,second=501)
        first,tables=self.output()
        again=export.publish(self.state)
        self.assertEqual(first['input_signature'],again['input_signature'])
        self.assertEqual(self.state.db.execute('SELECT SUM(listen_count) FROM retained_pairs').fetchone()[0],1101)
        self.assertEqual(first['files']['listens.jsonl']['rows'],1101)
