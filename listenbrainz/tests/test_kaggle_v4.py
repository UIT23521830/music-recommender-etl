"""Fresh/resume Kaggle paths and signed feedback; all observations are fixtures."""
from argparse import Namespace
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import mock

import requests
import cloud
import kaggle_workflow
import pipeline
from lb_etl import policy, profiles, export, metadata, scan
from test_pipeline import Isolated, ARTIST, SONG1, SONG2, MSID, event
import test_pipeline as fixtures


SOURCE = {'url': 'https://offline-test.invalid/feedback', 'fetched_at_utc': '2026-01-01T00:00:00+00:00'}


def feedback(mid=SONG1, score=1, created=100, owner='fixture-user'):
    return {'user_id': owner, 'recording_mbid': mid, 'recording_msid': MSID, 'score': score, 'created': created}


class LoveHatePolicyTests(Isolated):
    def configure(self, mode='interactions'):
        p = policy.make_policy(mode, include_hates=True)
        with self.state.db:
            self.state.set('plan', {'policy': p})
        return p

    def test_two_modes_only_differ_by_demographic_requirement(self):
        a = self.configure(); b = policy.make_policy('demographic', include_hates=True)
        self.assertEqual({k:v for k,v in a.items() if k!='mode'}, {k:v for k,v in b.items() if k!='mode'})
        self.assertEqual(policy.current(self.state), a)
        self.assertEqual(a['feedback_scores'], [1,-1])
        for mode in ('interactions','demographic'):
            old = policy.make_policy(mode)
            self.assertEqual(policy.requested(Namespace(), old), old)
            with self.assertRaises(ValueError):
                policy.requested(Namespace(include_hates=True), old)

    def test_hate_failure_resumes_its_cursor_without_repeating_love_or_duplicates(self):
        self.configure()
        # A v2.4.0 account already using score-specific cursors keeps that method.
        with self.state.db:
            self.state.set('feedback_cursor:fixture-user',{'offset':0,'total':None,'sources':[]})
        http = mock.Mock()
        http.cached.side_effect = [({'total_count':1,'feedback':[feedback()]},SOURCE),
                                   ({'total_count':2,'feedback':[feedback(score=-1)]},SOURCE),
                                   requests.Timeout('fixture interruption in negative page')]
        with self.assertRaises(requests.Timeout):
            profiles.collect_feedback(self.state,http,'fixture-user',2,{'sources':[]})
        self.assertEqual(self.state.get('feedback_cursor:-1:fixture-user')['offset'],1)
        self.assertEqual(self.state.get('feedback_loves_stored'),1)
        self.assertEqual(self.state.get('feedback_hates_stored'),1)
        http.cached.side_effect = [({'total_count':2,'feedback':[feedback(SONG2,score=-1)]},SOURCE)]
        data={'sources':[]}
        profiles.collect_feedback(self.state,http,'fixture-user',2,data)
        self.assertEqual(http.cached.call_args.args[1]['offset'],1)
        self.assertEqual(http.cached.call_args.args[1]['score'],-1)
        self.assertEqual(http.cached.call_args.args[1]['count'],200)
        self.assertEqual(http.cached.call_args.args[1]['metadata'],'true')
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0],3)
        self.assertEqual(data['distinct_loved_recordings_with_mbid'],1)
        self.assertEqual(self.state.get('feedback_hates_stored'),2)
        http.cached.reset_mock()
        profiles.collect_feedback(self.state,http,'fixture-user',2,{'sources':[]})
        http.cached.assert_not_called()

    def test_wrong_owner_rolls_back_entire_hate_page_and_cursor(self):
        self.configure(); http=mock.Mock()
        http.cached.return_value=({'total_count':2,'feedback':[feedback(score=-1),feedback(SONG2,-1,owner='other-user')]},SOURCE)
        with self.assertRaisesRegex(ValueError,'owner'):
            profiles.collect_feedback_score(self.state,http,'fixture-user',2,{'sources':[]},-1,modern=True)
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0],0)
        self.assertIsNone(self.state.get('feedback_cursor:-1:fixture-user'))
        self.assertIsNone(self.state.get('feedback_hates_stored'))

    def test_changed_page_total_never_marks_hate_complete(self):
        self.configure(); http=mock.Mock()
        http.cached.side_effect=[({'total_count':2,'feedback':[feedback(score=-1)]},SOURCE),
                                 ({'total_count':3,'feedback':[feedback(SONG2,-1)]},SOURCE)]
        with self.assertRaisesRegex(ValueError,'total changed'):
            profiles.collect_feedback_score(self.state,http,'fixture-user',2,{'sources':[]},-1,modern=True)
        self.assertEqual(self.state.get('feedback_cursor:-1:fixture-user')['offset'],1)

    def test_small_user_is_not_rejected_by_500_in_either_mode(self):
        for mode in ('interactions','demographic'):
            with self.subTest(mode=mode):
                p=policy.make_policy(mode,include_hates=True); http=mock.Mock(); calls=[]
                html=f'<table class="profileinfo"><tr><th>Age:</th><td>21</td></tr><tr><th>Gender:</th><td>Male</td></tr><tr><th>Location:</th><td><a href="https://musicbrainz.org/area/{ARTIST}">Place</a></td></tr></table>'
                def cached(url,params=None,**kwargs):
                    calls.append(url)
                    if '/user/fixture-user' in url and url.startswith('https://musicbrainz.org/user/'):
                        return html,SOURCE
                    if '/area/' in url:return {'id':ARTIST,'iso-3166-1-codes':['VN']},SOURCE
                    if url.endswith('/listen-count'):return {'payload':{'count':2}},SOURCE
                    if url.endswith('/stats/'):return {'user':{'name':'fixture-user','id':2}},SOURCE
                    raise AssertionError(url)
                http.cached.side_effect=cached;data={'sources':[]}
                status,numeric=(profiles.modern_profile_basics(http,'fixture-user',data,p) if mode=='demographic' else
                                profiles.interaction_basics(http,'fixture-user',data,p))
                self.assertEqual((status,numeric),('eligible',2))
                self.assertEqual(data['demographics_requested'],mode=='demographic')
                self.assertEqual(any('musicbrainz.org/user/' in u for u in calls),mode=='demographic')
                self.assertFalse(any(u.endswith('/listen-count') for u in calls))

    def dataset(self, mode='interactions'):
        fixtures.ExportTests.fixture_dataset(self)
        with self.state.db:
            self.state.set('plan',{'policy':policy.make_policy(mode,include_hates=True)})
            self.state.db.execute('DELETE FROM feedback WHERE recording_mbid=?',(SONG2,))
            item=feedback(SONG2,-1,created=1500000001)
            self.state.db.execute('INSERT INTO feedback VALUES (?,?,?,?,?,?,?)',
                ('fixture-user','-1:mbid:'+SONG2,SONG2,MSID,-1,item['created'],json.dumps({**item,'source':SOURCE})))

    def result(self):
        m=export.publish(self.state)
        folder=(self.root/self.state.get('published_manifest')).parent
        return m,{name:[json.loads(s) for s in (folder/(name+'.jsonl')).read_text(encoding='utf-8').splitlines()]
                  for name in export.HATE_TABLES}

    def test_export_keeps_hates_separate_and_does_not_turn_them_into_positive_preferences(self):
        self.dataset();m,t=self.result()
        self.assertEqual(m['version'],4)
        self.assertEqual(m['users_qualified'],1)
        self.assertEqual(len(t['hates']),1)
        self.assertEqual([r['recording_mbid'] for r in t['preferences']],[SONG1])
        self.assertEqual(len(t['listens']),251)
        self.assertEqual(len(t['listens-hated']),250)
        self.assertEqual({r['score'] for r in t['feedback']},{1,-1})
        self.assertTrue(t['hates'][0]['is_hated'])
        self.assertEqual(t['hates'][0]['user_recording_listen_count'],250)
        self.assertEqual(t['hate-user-coverage'][0]['observed_hate_rows'],1)
        self.assertEqual(export.publish(self.state)['input_signature'],m['input_signature'])

    def test_unmapped_hate_is_not_lost_or_exported_as_verified_metadata(self):
        self.dataset();missing='aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
        with self.state.db:
            self.state.db.execute('UPDATE feedback SET recording_mbid=? WHERE score=-1',(missing,))
        _,t=self.result()
        self.assertEqual(t['hates'],[])
        self.assertEqual(t['listens-hated'],[])
        self.assertEqual(len(t['hate-audit']),1)
        self.assertNotEqual(t['hate-audit'][0]['mapping_status'],'mapped')

    def test_hate_without_observed_listens_has_zero_count_not_fake_events(self):
        self.dataset()
        with self.state.db:self.state.db.execute('DELETE FROM listens WHERE recording_mbid=?',(SONG2,))
        _,t=self.result()
        self.assertEqual(t['hates'][0]['user_recording_listen_count'],0)
        self.assertEqual(t['listens-hated'],[])

    def test_positive_and_hate_observations_are_not_overwritten_or_assumed_contemporaneous(self):
        self.dataset()
        with self.state.db:
            self.state.db.execute('UPDATE feedback SET recording_mbid=? WHERE score=-1',(SONG1,))
        _,t=self.result()
        self.assertTrue(t['hates'][0]['also_in_positive_preferences'])
        self.assertEqual({r['score'] for r in t['feedback']},{1,-1})
        self.assertEqual(t['listens-hated'][0]['feedback_status'],'hate_observed')
        self.assertEqual(t['listens-hated'][0]['selection_rule'],'explicit-hate')
        self.assertEqual(t['listens-hated'][0]['feedback_applies_at_listen_time'],'not_assumed')

    def test_demographic_mode_requires_demographics_but_same_or_rules(self):
        self.dataset('demographic');m,t=self.result()
        self.assertEqual(m['users_qualified'],1)
        self.assertTrue(t['users'][0]['demographics_required'])
        self.assertEqual(len(t['listens']),251)  # not the legacy >500 total gate
        with self.state.db:self.state.db.execute("UPDATE users SET data=json_remove(data,'$.age')")
        self.assertEqual(export.publish(self.state,force=True)['users_qualified'],0)

    def test_hate_metadata_is_not_pruned_when_it_has_no_listens(self):
        self.dataset()
        with self.state.db:
            self.state.db.execute('DELETE FROM listens WHERE recording_mbid=?',(SONG2,))
            self.state.db.execute("UPDATE recordings SET status='pending' WHERE mbid=?",(SONG2,))
        metadata.select_metadata_candidates(self.state)
        self.assertEqual(self.state.db.execute('SELECT status FROM recordings WHERE mbid=?',(SONG2,)).fetchone()[0],'pending')


class FreshKaggleTests(Isolated):
    def setUp(self):
        super().setUp()
        self.inputs=self.root/'inputs'
        self.active=self.root/'vm'
        self.backups=TemporaryDirectory(prefix='v4-kaggle-backups-');self.addCleanup(self.backups.cleanup)
        self.store=Path(self.backups.name)/'checkpoints'

    def initializer(self,args):
        expected=policy.make_policy('demographic' if args[args.index('--mode')+1]=='demographic' else 'interactions',include_hates=True)
        database=self.active/'state.sqlite3';database.parent.mkdir(parents=True,exist_ok=True)
        from lb_etl.io import Budget,MIB
        from lb_etl.state import State
        s=State(self.active,Budget(self.active,64*MIB,0))
        with s.db:s.set('plan',{'policy':expected,'fixture':True});s.set('scan_cursor',{'tar_offset':1234,'group':2,'batch':3})
        s.close();return 0

    def test_first_run_without_input_initializes_backs_up_and_rerun_never_reinitializes(self):
        with mock.patch.object(pipeline,'main',side_effect=self.initializer) as init:
            p=kaggle_workflow.prepare(self.active,self.store,self.inputs,first_run=True)
            self.assertEqual(p['version'],4)
            init.assert_called_once()
        self.assertTrue(cloud.records(self.store))
        with mock.patch.object(pipeline,'main') as init:
            kaggle_workflow.prepare(self.active,self.store,self.inputs,first_run=False)
            init.assert_not_called()

    def test_second_vm_resumes_private_dataset_and_keeps_cursor_without_init(self):
        with mock.patch.object(pipeline,'main',side_effect=self.initializer):
            kaggle_workflow.prepare(self.active,self.store,self.inputs,first_run=True)
        bundle=self.inputs/'dataset/checkpoint-latest.zip';bundle.parent.mkdir(parents=True)
        cloud.bundle(self.store,bundle)
        next_state=self.root/'next-vm';next_store=Path(self.backups.name)/'next/checkpoints'
        with mock.patch.object(pipeline,'main') as init:
            kaggle_workflow.prepare(next_state,next_store,self.inputs,first_run=False)
            init.assert_not_called()
        with closing(sqlite3.connect(next_state/'state.sqlite3')) as db:
            self.assertEqual(json.loads(db.execute("SELECT value FROM meta WHERE key='scan_cursor'").fetchone()[0]),{'tar_offset':1234,'group':2,'batch':3})

    def test_resume_missing_input_and_corrupt_checkpoint_never_initialize(self):
        with mock.patch.object(pipeline,'main') as init:
            with self.assertRaisesRegex(ValueError,'FIRST_RUN=False'):
                kaggle_workflow.prepare(self.active,self.store,self.inputs,first_run=False)
            self.inputs.mkdir();(self.inputs/'checkpoint-broken.zip').write_bytes(b'broken')
            with self.assertRaisesRegex(ValueError,'không hợp lệ'):
                kaggle_workflow.prepare(self.active,self.store,self.inputs,first_run=True)
            init.assert_not_called()
        self.assertFalse((self.active/'state.sqlite3').exists())

    def test_mode_change_does_not_reset_existing_checkpoint(self):
        with mock.patch.object(pipeline,'main',side_effect=self.initializer):
            kaggle_workflow.prepare(self.active,self.store,self.inputs,first_run=True)
        before=cloud.digest(self.active/'state.sqlite3')
        with self.assertRaisesRegex(ValueError,'khác chế độ'):
            kaggle_workflow.prepare(self.active,self.store,self.inputs,with_demographics=True,first_run=True)
        self.assertEqual(before,cloud.digest(self.active/'state.sqlite3'))

    def test_v4_notebooks_compile_and_only_configuration_differs(self):
        notebooks=cloud.ROOT/'notebooks'
        parsed=[]
        for mode in ('with','without'):
            n=json.loads((notebooks/f'music_kaggle_{mode}_demographics.ipynb').read_text(encoding='utf-8'))
            code=[''.join(c['source']) for c in n['cells'] if c['cell_type']=='code']
            self.assertEqual(len(code),3)
            for body in code:compile(body,'kaggle-v4','exec')
            self.assertIn('FIRST_RUN = True',code[0])
            self.assertNotIn('google.colab',''.join(code))
            self.assertNotIn('ck_live_',''.join(code))
            parsed.append(code)
        self.assertEqual(parsed[0][1:],parsed[1][1:])
