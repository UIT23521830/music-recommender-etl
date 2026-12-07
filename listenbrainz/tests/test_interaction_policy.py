"""Policy isolation, real transaction resume and post-mapping quality contracts."""

from argparse import Namespace
from contextlib import closing
import json
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

import cloud
import interactions_ui
import pipeline
from lb_etl import policy, profiles, metadata, export, scan
from test_pipeline import Isolated, SONG1, SONG2, ARTIST, RELEASE, MSID, event
import test_pipeline as fixtures


class InteractionPolicyTests(Isolated):
    def store(self):
        folder = TemporaryDirectory(prefix='lb-policy-backups-')
        self.addCleanup(folder.cleanup)
        return Path(folder.name)

    def configure(self, **kwargs):
        contract = policy.make_policy('interactions', **kwargs)
        with self.state.db:
            self.state.set('plan', {'pipeline_version': '2.0.0', 'batch_size': scan.BATCH_SIZE,
                                   'policy': contract, 'sources': {}, 'release_checks': 10, 'wikidata': False})
        return contract

    def test_legacy_plan_without_policy_keeps_original_contract(self):
        with self.state.db:
            self.state.set('plan', {'pipeline_version': '2.0.0', 'batch_size': scan.BATCH_SIZE})
        self.assertEqual(policy.current(self.state), policy.make_policy('demographic'))
        self.assertEqual(pipeline.ensure_plan(self.state, mock.Mock(), Namespace(mode=None))['pipeline_version'], '2.0.0')

    def test_mode_threshold_or_completeness_cannot_change_existing_cursor(self):
        self.configure()
        with self.state.db:
            self.state.set('scan_cursor', {'tar_offset': 123, 'group': 2, 'batch': 1})
        before = self.state.input_signature()
        for args in (Namespace(mode='demographic'), Namespace(min_listens=100),
                     Namespace(metadata_policy='complete'), Namespace(activity_metric='active-days')):
            with self.subTest(args=args), self.assertRaises(ValueError):
                pipeline.ensure_plan(self.state, mock.Mock(), args)
            self.assertEqual(self.state.input_signature(), before)
            self.assertEqual(self.state.get('scan_cursor')['tar_offset'], 123)

    def test_interaction_candidate_never_requests_public_demographic_html(self):
        self.configure()
        with self.state.db:
            self.state.db.execute("INSERT INTO users(name,seed_count) VALUES ('fixture-user',1)")
        calls = []
        source = {'url': 'offline fixture', 'fetched_at_utc': '2026-12-07T00:00:00+00:00'}
        def cached(url, params=None, **kwargs):
            calls.append(url)
            if url.endswith('listen-count'):
                return {'payload': {'count': 1000}}, source
            if url.endswith('/stats/'):
                self.assertEqual(kwargs.get('method'), 'POST')
                return {'user': {'name': 'fixture-user', 'id': 2}}, source
            self.assertIn('/get-feedback', url)
            return {'total_count': 2, 'feedback': [{'user_id': 'fixture-user', 'score': 1, 'created': 100,
                    'recording_mbid': mid, 'recording_msid': None} for mid in (SONG1, SONG2)]}, source
        http = mock.Mock()
        http.cached.side_effect = cached
        self.assertTrue(profiles.prepare_profiles(self.state, http))
        row = self.state.db.execute('SELECT * FROM users').fetchone()
        self.assertEqual(row['status'], 'eligible')
        self.assertFalse(json.loads(row['data'])['demographics_requested'])
        self.assertTrue(all('musicbrainz.org' not in url for url in calls))
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0], 2)

    def test_feedback_page_failure_resumes_at_committed_offset_without_duplicates(self):
        self.configure()
        data = {'sources': []}
        source = {'url': 'offline fixture'}
        first = {'total_count': 3, 'feedback': [{'user_id': 2, 'recording_mbid': mid, 'score': 1, 'created': 100} for mid in (SONG1, SONG2)]}
        http = mock.Mock()
        import requests
        http.cached.side_effect = [(first, source), requests.Timeout('fixture disconnect')]
        with self.assertRaises(requests.Timeout):
            profiles.collect_feedback(self.state, http, 'fixture-user', 2, data)
        self.assertEqual(self.state.get('feedback_cursor:fixture-user')['offset'], 2)
        http.cached.side_effect = [({'total_count': 3, 'feedback': [first['feedback'][0]]}, source)]
        self.assertEqual(profiles.collect_feedback(self.state, http, 'fixture-user', 2, data), 2)
        self.assertEqual(http.cached.call_args.args[1]['offset'], 2)
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0], 2)

    def test_recording_relation_fast_path_preserves_partial_date_and_missing_fields(self):
        self.configure()
        http = mock.Mock()
        http.cached.return_value = ({'id': SONG1, 'title': 'Song A', 'length': 200000,
            'artist-credit': [{'name': 'Fixture Artist', 'artist': {'id': ARTIST}}],
            'releases': [{'id': RELEASE, 'title': 'Fixture Album', 'date': '2020'}]}, {'url': 'offline recording'})
        row = metadata.recording(http, self.state, SONG1, release_validation='recording')
        http.cached.assert_called_once()
        self.assertEqual(row['release_date'], '2020')
        self.assertEqual(row['release_date_precision'], 'year')
        self.assertTrue(row['release_relation_verified'])
        self.assertFalse(row['release_tracklist_verified'])
        self.assertFalse(row['metadata_complete'])
        self.assertEqual(row['genres'], [])
        self.assertIn('release_date_full_day_precision', row['missing_fields'])

    def test_history_prefilter_saves_metadata_calls_without_deleting_events(self):
        self.configure()
        self.eligible()
        scan.commit_batch(self.state, {'header_offset': 0, 'name': 'fixture'}, 0, 0,
                          [event()], {2: 'fixture-user'}, {'tar_offset': 100, 'group': 0, 'batch': 1})
        with self.state.db:
            self.state.set('scan_done', True)
        http = mock.Mock()
        self.assertTrue(metadata.enrich(self.state, http, wikidata=False))
        http.cached.assert_not_called()
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0], 1)
        self.assertEqual(self.state.db.execute('SELECT status FROM recordings').fetchone()[0], 'deferred_history')
        metadata.select_metadata_candidates(self.state)
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM candidate_metrics').fetchone()[0], 1)

    def test_same_user_unique_msid_recovers_missing_id_and_preserves_source(self):
        self.configure()
        self.eligible()
        raw = event(1500000001)
        raw['recording_mbid'] = None
        scan.commit_batch(self.state, {'header_offset': 0,'name': 'fixture'}, 0, 0,
                          [event(), raw], {2: 'fixture-user'}, {'tar_offset':100,'group':0,'batch':1})
        with self.state.db:
            self.state.db.execute('INSERT INTO feedback VALUES (?,?,?,?,?,?,?)',
                ('fixture-user','msid:'+MSID,None,MSID,1,100,json.dumps({'recording_mbid':None,'source':{'fixture':True}})))
        metadata.resolve_local_msids(self.state)
        row = json.loads(self.state.db.execute('SELECT data FROM listens WHERE listened_at=1500000001').fetchone()[0])
        self.assertEqual(row['recording_mbid'], SONG1)
        self.assertIsNone(row['source_recording_mbid'])
        self.assertEqual(row['mapping_source'], 'same_user_unique_msid')
        feedback = self.state.db.execute('SELECT recording_mbid,data FROM feedback').fetchone()
        self.assertEqual(feedback['recording_mbid'], SONG1)
        self.assertIsNone(json.loads(feedback['data'])['recording_mbid'])
        metadata.resolve_local_msids(self.state)
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0], 2)

    def test_ambiguous_msid_is_not_resolved_or_shared_across_users(self):
        self.configure()
        self.eligible()
        raw = event(1500000002)
        raw['recording_mbid'] = None
        scan.commit_batch(self.state, {'header_offset':0,'name':'fixture'}, 0, 0,
                          [event(),event(1500000001,mid=SONG2),raw], {2:'fixture-user'}, {'tar_offset':100,'group':0,'batch':1})
        metadata.resolve_local_msids(self.state)
        self.assertIsNone(self.state.db.execute('SELECT recording_mbid FROM listens WHERE listened_at=1500000002').fetchone()[0])

    def test_restore_wrong_mode_is_rejected_before_database_publication(self):
        # A complete legacy source stays untouched; wrong-mode input never becomes
        # the active interactions DB, even temporarily.
        self.eligible()
        with self.state.db:
            self.state.set('plan', {'legacy': True})
        store = self.store()
        cloud.snapshot(self.root, store)
        dest = self.root / 'new-state'
        with self.assertRaises(ValueError):
            cloud.restore(store, dest, expected_policy=policy.make_policy('interactions'))
        self.assertFalse((dest / 'state.sqlite3').exists())
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM users').fetchone()[0], 1)

    def test_resume_ui_does_not_create_new_plan_on_empty_or_invalid_input(self):
        dest, store, inputs = self.root/'new', self.root/'store', self.root/'inputs'
        inputs.mkdir()
        with mock.patch.object(pipeline, 'main') as init:
            with self.assertRaisesRegex(ValueError, 'checkpoint interactions'):
                interactions_ui.prepare(dest, store, inputs=inputs)
            (inputs/'checkpoint-broken.json').write_text('{}')
            with self.assertRaises(ValueError):
                interactions_ui.prepare(dest, store, inputs=inputs, start_new=True)
            init.assert_not_called()

    def test_interaction_ui_restores_matching_checkpoint_and_keeps_cursor(self):
        contract = self.configure()
        with self.state.db:
            self.state.set('scan_cursor', {'tar_offset': 999, 'group': 2, 'batch': 7})
        store, dest = self.store(), self.root/'new'
        cloud.snapshot(self.root, store)
        self.assertEqual(interactions_ui.prepare(dest, store), contract)
        with closing(sqlite3.connect(dest/'state.sqlite3')) as db:
            self.assertEqual(json.loads(db.execute("SELECT value FROM meta WHERE key='scan_cursor'").fetchone()[0])['batch'], 7)

    def test_kaggle_ui_uses_matching_input_and_does_not_modify_source(self):
        self.configure()
        with self.state.db:
            self.state.set('scan_cursor', {'tar_offset': 123, 'group': 1, 'batch': 8})
        source = self.store()
        marker = cloud.snapshot(self.root, source)
        before = cloud.digest(source/marker['file'])
        dest, store = self.root/'vm', self.root/'new-store'
        interactions_ui.prepare(dest, store, inputs=source)
        self.assertEqual(cloud.digest(source/marker['file']), before)
        with closing(sqlite3.connect(dest/'state.sqlite3')) as db:
            self.assertEqual(json.loads(db.execute("SELECT value FROM meta WHERE key='scan_cursor'").fetchone()[0])['batch'], 8)

    def test_explicit_first_start_initializes_once_without_running_collection(self):
        dest, store = self.root/'vm', self.root/'new-store'
        def init(args):
            from lb_etl.state import State
            from lb_etl.io import Budget, MIB
            self.assertEqual(args[0], 'init')
            state = State(dest, Budget(dest, 128*MIB, 0))
            with state.db:
                state.set('plan', {'policy':policy.make_policy('interactions')})
            state.close()
            return 0
        with mock.patch.object(pipeline, 'main', side_effect=init) as initialize:
            interactions_ui.prepare(dest, store, start_new=True)
            interactions_ui.prepare(dest, store, start_new=False)
            initialize.assert_called_once()
        with closing(sqlite3.connect(dest/'state.sqlite3')) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM listens').fetchone()[0], 0)

    def test_failed_initial_source_lookup_can_retry_empty_schema_without_reset(self):
        dest, store = self.root/'vm', self.root/'new-store'
        from lb_etl.state import State
        from lb_etl.io import Budget, MIB
        attempts = []
        def init(args):
            attempts.append(args)
            state = State(dest, Budget(dest,128*MIB,0))
            try:
                if len(attempts)==1:
                    return 2
                with state.db:
                    state.set('plan', {'policy':policy.make_policy('interactions')})
                return 0
            finally:
                state.close()
        with mock.patch.object(pipeline, 'main', side_effect=init):
            with self.assertRaises(RuntimeError):
                interactions_ui.prepare(dest, store, start_new=True)
            interactions_ui.prepare(dest, store, start_new=True)
        self.assertEqual(len(attempts), 2)
        self.assertTrue(cloud.records(store))


class InteractionExportTests(Isolated):
    def fixture(self, metadata_policy='available', **policy_args):
        policy_args.setdefault('listen_scope','user')
        policy_args.setdefault('version',2)
        fixtures.ExportTests.fixture_dataset(self)
        with self.state.db:
            self.state.set('plan', {'policy': policy.make_policy('interactions', metadata_policy=metadata_policy, **policy_args)})
            self.state.db.execute("UPDATE users SET data=json_remove(data,'$.age','$.gender','$.country')")
            self.state.db.execute("UPDATE artists SET data=json_set(data,'$.country',NULL,'$.core_complete',0)")
            self.state.db.execute("UPDATE recordings SET data=json_set(data,'$.genres',json('[]'),'$.tags',json('[]'),'$.metadata_complete',0)")
            self.state.db.execute("UPDATE feedback SET recording_msid=NULL")
            self.state.db.execute("UPDATE listens SET data=json_set(data,'$.recording_msid',NULL,'$.release_name',NULL)")

    def test_available_policy_qualifies_without_demographics_or_optional_fields(self):
        self.fixture()
        manifest = export.publish(self.state)
        self.assertEqual(manifest['users_qualified'], 1)
        self.assertEqual(manifest['files']['listens.jsonl']['rows'], 501)
        self.assertEqual(manifest['files']['feedback.jsonl']['rows'], 2)
        folder = (self.root / self.state.get('published_manifest')).parent
        listeners = [json.loads(s) for s in (folder/'users.jsonl').read_text().splitlines()]
        self.assertFalse(any(k in listeners[0] for k in ('age','gender','country')))
        feedback = [json.loads(s) for s in (folder/'feedback.jsonl').read_text().splitlines()]
        self.assertTrue(all(r['recording_msid'] is None and r['score']==1 for r in feedback))
        self.assertEqual(export.publish(self.state)['input_signature'], manifest['input_signature'])

    def test_complete_metadata_option_still_rejects_missing_descriptors(self):
        self.fixture(metadata_policy='complete')
        self.assertEqual(export.publish(self.state)['users_qualified'], 0)

    def test_wrong_version_title_is_not_accepted_as_mapped(self):
        self.fixture()
        with self.state.db:
            self.state.db.execute("UPDATE recordings SET data=json_set(data,'$.title','Song A (Remix)') WHERE mbid=?", (SONG1,))
        result = export.publish(self.state)
        self.assertEqual(result['users_qualified'], 0)
        self.assertGreater(result['listen_quality_counts']['mapping_metadata_conflict'], 0)

    def test_exactly_500_listens_does_not_pass_exclusive_threshold(self):
        self.fixture()
        with self.state.db:
            self.state.db.execute('DELETE FROM listens WHERE event_key=(SELECT event_key FROM listens LIMIT 1)')
        self.assertEqual(export.publish(self.state)['users_qualified'], 0)

    def test_two_love_rows_for_one_canonical_recording_count_as_one(self):
        self.fixture()
        with self.state.db:
            self.state.db.execute('UPDATE feedback SET recording_mbid=?', (SONG1,))
        self.assertEqual(export.publish(self.state)['users_qualified'], 0)

    def test_derived_feedback_without_verified_source_listen_does_not_count(self):
        self.fixture()
        with self.state.db:
            self.state.db.execute("UPDATE feedback SET recording_msid=?,data=json_set(data,'$.mapping_resolution','same_user_unique_msid') WHERE recording_mbid=?", (MSID,SONG2))
            self.state.db.execute("UPDATE listens SET data=json_set(data,'$.source_recording_mbid',NULL) WHERE recording_mbid=?", (SONG2,))
        self.assertEqual(export.publish(self.state)['users_qualified'], 0)

    def test_derived_feedback_with_verified_source_listen_counts(self):
        self.fixture()
        with self.state.db:
            self.state.db.execute("UPDATE feedback SET recording_msid=?,data=json_set(data,'$.mapping_resolution','same_user_unique_msid') WHERE recording_mbid=?", (MSID,SONG2))
            self.state.db.execute("UPDATE listens SET data=json_set(data,'$.recording_msid',?) WHERE recording_mbid=?", (MSID,SONG2))
        self.assertEqual(export.publish(self.state)['users_qualified'], 1)

    def test_span_and_distinct_active_days_are_separate_policies(self):
        self.fixture(activity_metric='active-days')
        with self.state.db:
            self.state.db.execute("UPDATE listens SET listened_at=1500000000+(CAST((listened_at-1500000000)/86400 AS INTEGER)%2)*86400*70,data=json_set(data,'$.listened_at',1500000000+(CAST((listened_at-1500000000)/86400 AS INTEGER)%2)*86400*70)")
        result = export.publish(self.state)
        self.assertEqual(result['users_qualified'], 0)
        folder = (self.root/self.state.get('published_manifest')).parent
        user = json.loads((folder/'users-all-candidates.jsonl').read_text().strip())
        self.assertEqual(user['retained_history_span_days'], 70)
        self.assertEqual(user['retained_active_days_utc'], 2)
