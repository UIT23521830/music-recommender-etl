"""Call reduction, old-cursor compatibility and bounded representation recovery."""
from argparse import Namespace
from collections import Counter
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from unittest import mock
import uuid

import requests
import cloud
import pipeline
from lb_etl import policy, profiles, scan
from lb_etl.io import Budget,Http,MIB,UnexpectedResponse
from lb_etl.state import State
from test_pipeline import Isolated,SONG1,SONG2,MSID


SOURCE={'url':'https://offline-test.invalid/feedback','fetched_at_utc':'2026-01-01T00:00:00+00:00'}


def row(mid=SONG1,score=1,owner='fixture-user',created=100):
    return {'user_id':owner,'recording_mbid':mid,'recording_msid':MSID,'score':score,'created':created,
            'track_metadata':{'track_name':'Fixture','artist_name':'Fixture Artist'}}


class CombinedFeedbackTests(Isolated):
    def setUp(self):
        super().setUp()
        with self.state.db:self.state.set('plan',{'policy':policy.make_policy('interactions',include_hates=True)})

    def test_one_combined_page_preserves_both_scores_and_source_names(self):
        http=mock.Mock();http.cached.return_value=({'feedback':[row(),row(SONG2,-1)],'total_count':2},SOURCE)
        data={'sources':[]};profiles.collect_feedback(self.state,http,'fixture-user',2,data)
        http.cached.assert_called_once()
        params=http.cached.call_args.args[1]
        self.assertNotIn('score',params)
        self.assertEqual(params,{'count':1000,'offset':0,'metadata':'true'})
        self.assertEqual(data['feedback_collection_method'],'combined-scores-v1')
        self.assertEqual(dict(self.state.db.execute('SELECT score,COUNT(*) FROM feedback GROUP BY score')),{1:1,-1:1})
        self.assertEqual(self.state.get('feedback_loves_stored'),1)
        self.assertEqual(self.state.get('feedback_hates_stored'),1)
        self.assertTrue(all(json.loads(r[0])['track_metadata'] for r in self.state.db.execute('SELECT data FROM feedback')))

    def test_combined_interrupt_resumes_own_offset_without_repeating_or_switching_method(self):
        http=mock.Mock();http.cached.side_effect=[({'feedback':[row()],'total_count':2},SOURCE),requests.Timeout('fixture drop')]
        with self.assertRaises(requests.Timeout):profiles.collect_feedback(self.state,http,'fixture-user',2,{'sources':[]})
        self.assertEqual(self.state.get('feedback_cursor:all:fixture-user')['offset'],1)
        http.cached.reset_mock(side_effect=True)
        http.cached.return_value=({'feedback':[row(SONG2,-1)],'total_count':2},SOURCE)
        profiles.collect_feedback(self.state,http,'fixture-user',2,{'sources':[]})
        self.assertEqual(http.cached.call_args.args[1]['offset'],1)
        self.assertNotIn('score',http.cached.call_args.args[1])
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0],2)
        http.cached.reset_mock()
        profiles.collect_feedback(self.state,http,'fixture-user',2,{'sources':[]})
        http.cached.assert_not_called()

    def test_huge_metadata_page_falls_back_at_same_offset_and_keeps_all_rows(self):
        http=mock.Mock();http.cached.side_effect=[ValueError('Refusing response larger than 4000000 bytes'),
                                                ({'feedback':[row(),row(SONG2,-1)],'total_count':2},SOURCE)]
        profiles.collect_feedback(self.state,http,'fixture-user',2,{'sources':[]})
        self.assertEqual([c.args[1]['offset'] for c in http.cached.call_args_list],[0,0])
        self.assertEqual([c.args[1]['count'] for c in http.cached.call_args_list],[1000,200])
        self.assertEqual(self.state.get('feedback_cursor:all:fixture-user')['page_size'],200)
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0],2)

    def test_wrong_owner_or_unknown_score_rolls_back_mixed_page(self):
        for bad in (row(SONG2,-1,owner='another-user'),row(SONG2,2)):
            with self.subTest(bad=bad):
                http=mock.Mock();http.cached.return_value=({'feedback':[row(),bad],'total_count':2},SOURCE)
                with self.assertRaises(ValueError):profiles.collect_feedback(self.state,http,'fixture-user',2,{'sources':[]})
                self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0],0)
                self.assertIsNone(self.state.get('feedback_cursor:all:fixture-user'))
                self.assertIsNone(self.state.get('feedback_hates_stored'))

    def test_neutral_is_not_turned_into_hate(self):
        http=mock.Mock();http.cached.return_value=({'feedback':[row(score=0)],'total_count':1},SOURCE)
        profiles.collect_feedback(self.state,http,'fixture-user',2,{'sources':[]})
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0],0)
        self.assertEqual(self.state.get('feedback_cursor:all:fixture-user')['offset'],1)

    def test_live_total_change_preserves_last_committed_combined_page(self):
        http=mock.Mock();http.cached.side_effect=[({'feedback':[row()],'total_count':2},SOURCE),
                                                 ({'feedback':[row(SONG2,-1)],'total_count':3},SOURCE)]
        with self.assertRaisesRegex(ValueError,'total changed'):
            profiles.collect_feedback(self.state,http,'fixture-user',2,{'sources':[]})
        self.assertEqual(self.state.get('feedback_cursor:all:fixture-user')['offset'],1)
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0],1)

    def test_new_vm_restores_mixed_cursor_and_finishes_without_duplicate_events(self):
        http=mock.Mock();http.cached.side_effect=[({'feedback':[row()],'total_count':2},SOURCE),requests.Timeout('fixture VM loss')]
        with self.assertRaises(requests.Timeout):profiles.collect_feedback(self.state,http,'fixture-user',2,{'sources':[]})
        with TemporaryDirectory(prefix='mixed-feedback-backup-') as temporary:
            folder=Path(temporary);store=folder/'checkpoints';active=folder/'next-vm'
            cloud.snapshot(self.root,store)
            cloud.restore(store,active,require_plan=True,expected_policy=policy.current(self.state))
            next_state=State(active,Budget(active,128*MIB,0))
            try:
                fresh=mock.Mock();fresh.cached.return_value=({'feedback':[row(SONG2,-1)],'total_count':2},SOURCE)
                profiles.collect_feedback(next_state,fresh,'fixture-user',2,{'sources':[]})
                fresh.cached.assert_called_once()
                self.assertEqual(fresh.cached.call_args.args[1]['offset'],1)
                self.assertNotIn('score',fresh.cached.call_args.args[1])
                self.assertEqual(dict(next_state.db.execute('SELECT score,COUNT(*) FROM feedback GROUP BY score')),{1:1,-1:1})
            finally:next_state.close()

    def test_completed_account_keeps_old_evidence_and_only_pending_account_uses_fast_method(self):
        with self.state.db:
            self.state.db.execute('INSERT INTO users(name,seed_count,status,numeric_id,data) VALUES (?,?,?,?,?)',
                ('already-done',1,'eligible',3,json.dumps({'user_id':'already-done','sources':[]})))
            self.state.db.execute("INSERT INTO users(name,seed_count) VALUES ('fixture-user',1)")
        http=mock.Mock()
        def cached(url,params=None,**kwargs):
            self.assertNotIn('already-done',url)
            self.assertNotIn('listen-count',url)
            if url.endswith('/stats/'):return {'user':{'name':'fixture-user','id':2}},SOURCE
            self.assertNotIn('score',params)
            return {'feedback':[row(),row(SONG2,-1)],'total_count':2},SOURCE
        http.cached.side_effect=cached
        self.assertTrue(profiles.prepare_profiles(self.state,http))
        self.assertEqual(http.cached.call_count,2)
        self.assertEqual(self.state.db.execute("SELECT status FROM users WHERE name='already-done'").fetchone()[0],'eligible')

    def test_old_v240_plan_is_accepted_without_changing_sources_policy_or_scan_cursor(self):
        p=policy.current(self.state)
        plan={'pipeline_version':'2.4.0','batch_size':scan.BATCH_SIZE,'policy':p,'sources':{},'release_checks':10,'wikidata':False}
        with self.state.db:self.state.set('plan',plan);self.state.set('scan_cursor',{'tar_offset':123,'group':2,'batch':3})
        before=self.state.input_signature()
        self.assertEqual(pipeline.ensure_plan(self.state,mock.Mock(),Namespace()),plan)
        self.assertEqual(self.state.input_signature(),before)
        self.assertEqual(self.state.get('scan_cursor')['tar_offset'],123)


class RepresentationRetryTests(Isolated):
    def http(self):
        h=Http(self.root,self.budget);self.addCleanup(h.session.close);return h

    def test_exhausted_bad_json_is_not_cached_and_has_short_classified_cooldown(self):
        h=self.http()
        with mock.patch('lb_etl.io.pause') as wait,mock.patch.object(h,'bytes',return_value=(b'<html>Temporary upstream error</html>',SOURCE)) as get:
            with self.assertRaises(UnexpectedResponse) as error:h.cached(SOURCE['url'])
        self.assertEqual(get.call_count,3)
        self.assertEqual([c.args[0] for c in wait.call_args_list],[5,15])
        self.assertEqual(error.exception.retry_after_seconds,30)
        self.assertEqual(error.exception.diagnostic['response_class'],'invalid_representation')
        self.assertEqual(list((self.root/'http-cache').glob('*.json')),[])
        self.assertEqual(pipeline.failure(error.exception,self.state),2)
        view=json.loads((self.root/'progress.json').read_text(encoding='utf-8'))
        self.assertEqual(view['retry_after_seconds'],30)

    def test_verification_page_has_no_fast_retries_and_long_cooldown(self):
        h=self.http();body=b'<html><title>Verifying your browser</title>private-body-text</html>'
        with mock.patch('lb_etl.io.pause') as wait,mock.patch.object(h,'bytes',return_value=(body,SOURCE)) as get:
            with self.assertRaises(UnexpectedResponse) as error:h.cached(SOURCE['url'])
        get.assert_called_once();wait.assert_not_called()
        self.assertEqual(error.exception.retry_after_seconds,300)
        self.assertNotIn('private-body-text',str(error.exception))

    def test_server_requested_cooldown_is_never_shortened(self):
        h=self.http();info={**SOURCE,'retry_after_seconds':600}
        with mock.patch('lb_etl.io.pause') as wait,mock.patch.object(h,'bytes',return_value=(b'upstream unavailable',info)) as get:
            with self.assertRaises(UnexpectedResponse) as error:h.cached(SOURCE['url'])
        get.assert_called_once();wait.assert_not_called()
        self.assertEqual(error.exception.retry_after_seconds,600)


class CallEquivalenceTests(Isolated):
    def test_new_candidate_halves_calls_and_preserves_feedback_on_single_page(self):
        source_rows=[row(),row(SONG2,-1)]
        states=[];results=[];calls=[]
        for legacy in (True,False):
            temp=TemporaryDirectory(prefix='api-equivalence-');self.addCleanup(temp.cleanup)
            root=Path(temp.name);s=State(root,Budget(root,128*MIB,0));self.addCleanup(s.close)
            with s.db:
                s.set('plan',{'policy':policy.make_policy('interactions',include_hates=True)})
                s.db.execute("INSERT INTO users(name,seed_count) VALUES ('fixture-user',1)")
                if legacy:s.set('feedback_cursor:fixture-user',{'offset':0,'total':None,'sources':[]})
            http=mock.Mock();seen=[]
            def cached(url,params=None,**kwargs):
                seen.append((url,params))
                if url.endswith('/listen-count'):return {'payload':{'count':2}},SOURCE
                if url.endswith('/stats/'):return {'user':{'name':'fixture-user','id':2}},SOURCE
                filtered=[r for r in source_rows if not params.get('score') or r['score']==params['score']]
                return {'feedback':filtered,'total_count':len(filtered)},SOURCE
            http.cached.side_effect=cached
            if legacy:http.cached('https://api.listenbrainz.org/1/user/fixture-user/listen-count')
            profiles.prepare_profiles(s,http)
            results.append([tuple(r) for r in s.db.execute('SELECT ident,recording_mbid,recording_msid,score,created FROM feedback ORDER BY ident')])
            calls.append(http.cached.call_count)
        self.assertEqual(results[0],results[1])
        self.assertEqual(calls,[4,2])
