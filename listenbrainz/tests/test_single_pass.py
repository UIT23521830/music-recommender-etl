"""One remote history pass, directory checkpoints and interruption invariants."""
from contextlib import closing
import gzip
import json
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from unittest import mock
import zipfile

import requests

import single_pass
from lb_etl import shared_history as history,single_checkpoint as cp,scan,policy
from lb_etl.io import Budget,MIB,CapacityError
from lb_etl.shards import Catalog,migrate_database,digest
from lb_etl.state import State
from test_pipeline import Isolated,SONG1,SONG2,MSID,ARTIST,RELEASE,event,tar_fixture
import test_sharded as sharded_fixtures


class SinglePassTests(Isolated):
    source=sharded_fixtures.ShardedTests.source
    def setUp(self):
        super().setUp();self.extra=TemporaryDirectory(prefix='lb-single-test-');self.addCleanup(self.extra.cleanup)
        self.space=Path(self.extra.name);self.base=self.space/'output';self.base.mkdir()
    def catalog(self,*,finish=True):
        self.source();dest=self.base/'workspace';migrate_database(self.root/'state.sqlite3',dest)
        cat=Catalog(dest,min_free=0);self.addCleanup(cat.close);history.enable(cat)
        if finish:
            with cat.transaction():
                cat.db.execute("UPDATE users SET status='eligible',numeric_id=3,data=? WHERE name='pending'",(json.dumps({'user_id':'pending','sources':[]}),))
                cat.db.execute("DELETE FROM meta WHERE key='feedback_cursor:pending'")
            cat.seal_jobs(max_users=1)
        return cat
    def remote_rows(self,cat,rows):
        body,_=tar_fixture(rows);http,pinned=self.remote(body)
        with cat.transaction():
            plan=cat.get('plan');plan['sources']['listens']=pinned;cat.set('plan',plan)
        def cached(url,params=None,**kw):
            if '/recording/' in url:
                mid=url.rsplit('/',1)[-1]
                return {'id':mid,'title':'Song A' if mid==SONG1 else 'Song B','length':200000,
                        'artist-credit':[{'name':'Fixture Artist','artist':{'id':ARTIST}}],
                        'genres':[],'tags':[],'releases':[{'id':RELEASE,'title':'Fixture Album','date':'2020-01-01'}]}, {'url':'fixture-recording'}
            if '/artist/' in url:return {'id':ARTIST,'name':'Fixture Artist','type':'Person','life-span':{}}, {'url':'fixture-artist'}
            raise AssertionError(url)
        http.cached=mock.Mock(side_effect=cached);http.prune_cache=mock.Mock()
        return http,pinned
    def rows(self):
        return [event(1500000000,user=2),event(1510000000,user=2),event(1500000000,user=3),event(1510000000,user=3),event(1500000000,user=2)]
    def test_enable_preserves_every_feedback_value_and_pending_cursor(self):
        cat=self.catalog(finish=False)
        self.assertEqual(cat.get('feedback_cursor:pending'),self.state.get('feedback_cursor:pending'))
        raw=[r for p in cat.db.execute('SELECT * FROM parts') for r in cat.iter_part(dict(p))]
        self.assertEqual(sorted(raw),sorted(list(r) for r in self.state.db.execute('SELECT * FROM feedback')))
        with self.assertRaisesRegex(ValueError,'Finish candidate'):history.freeze_users(cat)
        self.assertFalse(cat.get('shared_scan:scan_done',False))
    def test_one_scan_serves_two_cohorts_without_additional_source_ranges(self):
        cat=self.catalog();http,_=self.remote_rows(cat,self.rows())
        self.assertTrue(history.scan_all(cat,http,lambda **kw:None,buffer_bytes=1))
        calls=http.session.get.call_count
        self.assertEqual(cat.get('shared_scan:listens_stored_count'),5)
        self.assertTrue(single_pass.process_job(cat,http,lambda **kw:None))
        self.assertTrue(single_pass.process_job(cat,http,lambda **kw:None))
        self.assertFalse(single_pass.process_job(cat,http,lambda **kw:None))
        self.assertEqual(http.session.get.call_count,calls)
        counts=[]
        for row in cat.db.execute("SELECT completed_file FROM jobs WHERE status='complete'"):
            with zipfile.ZipFile(cat.root/row[0]) as z:
                manifest=json.loads(z.read('dataset/manifest.json'));counts.append(manifest['files']['listens.jsonl']['rows'])
                self.assertEqual(manifest['users_qualified'],1)
        self.assertEqual(sorted(counts),[2,2])
    def test_mid_scan_checkpoint_on_second_vm_continues_cursor_and_deduplicates(self):
        cat=self.catalog();http,pinned=self.remote_rows(cat,self.rows())
        self.assertFalse(history.scan_all(cat,http,lambda **kw:None,max_batches=1,buffer_bytes=1))
        cursor=cat.get('shared_scan:scan_cursor');self.assertIsNotNone(cursor)
        marker=cp.snapshot(cat,self.base/'checkpoints')
        target=self.space/'vm2'/'workspace';cp.restore(marker,target,expected_policy=cat.get('plan')['policy'])
        other=Catalog(target,min_free=0);self.addCleanup(other.close)
        other_http,_=self.remote_rows(other,self.rows())
        self.assertEqual(other.get('shared_scan:scan_cursor'),cursor)
        self.assertEqual((other.root/'MIGRATION.json').read_bytes(),(cat.root/'MIGRATION.json').read_bytes())
        self.assertTrue(history.scan_all(other,other_http,lambda **kw:None,buffer_bytes=1))
        self.assertEqual(other.get('shared_scan:listens_stored_count'),5)
        for row in other.db.execute('SELECT data FROM jobs'):
            job=json.loads(row[0]);root=self.space/job['id'];state=State(root,Budget(root,128*MIB,0));self.addCleanup(state.close)
            single_pass.cohorts.materialize_job(other,job,state)
            history.materialize_history(other,job,state,lambda **kw:None)
            history.materialize_history(other,job,state,lambda **kw:None)
            self.assertEqual(state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0],2)
    def test_publication_before_commit_leaves_inert_reusable_history_part(self):
        cat=self.catalog();http,_=self.remote_rows(cat,self.rows());history.freeze_users(cat)
        state=history.ScanState(cat,lambda **kw:None);sink=history.HistorySink(cat,state)
        member={'header_offset':0,'name':'fixture.parquet'}
        sink.commit_batch(state,member,0,0,self.rows()[:2],sink.users,{'tar_offset':0,'group':0,'batch':1})
        with mock.patch.object(cat,'transaction',side_effect=OSError('fixture power loss')):
            with self.assertRaises(OSError):sink.flush()
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM history_parts').fetchone()[0],0)
        self.assertIsNone(cat.get('shared_scan:scan_cursor'))
        files=list((cat.root/'history-parts').glob('*.parquet'));self.assertEqual(len(files),1)
        sink.flush();self.assertEqual(list((cat.root/'history-parts').glob('*.parquet')),files)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM history_parts').fetchone()[0],1)
        sink.commit_batch(state,member,0,0,self.rows()[:2],sink.users,{'tar_offset':0,'group':0,'batch':1});sink.flush()
        self.assertEqual(cat.get('shared_scan:listens_stored_count'),2)
    def test_unflushed_buffer_never_advances_the_saved_cursor(self):
        cat=self.catalog();self.remote_rows(cat,self.rows());history.freeze_users(cat)
        state=history.ScanState(cat,lambda **kw:None);sink=history.HistorySink(cat,state)
        sink.commit_batch(state,{'header_offset':0,'name':'part'},0,0,self.rows()[:1],sink.users,{'tar_offset':0,'group':0,'batch':1})
        marker=cp.snapshot(cat,self.base/'checkpoints');out=self.space/'vm2'/'workspace'
        cp.restore(marker,out,expected_policy=cat.get('plan')['policy'])
        other=Catalog(out,min_free=0);self.addCleanup(other.close)
        self.assertIsNone(other.get('shared_scan:scan_cursor'))
        self.assertEqual(other.db.execute('SELECT COUNT(*) FROM history_parts').fetchone()[0],0)
    def test_frozen_universe_rejects_new_or_changed_users(self):
        cat=self.catalog();history.freeze_users(cat)
        with cat.transaction():cat.db.execute("UPDATE users SET numeric_id=99 WHERE name='pending'")
        with self.assertRaisesRegex(ValueError,'universe changed'):history.freeze_users(cat)
    def test_incomplete_scan_cannot_produce_preferences_or_complete_worker(self):
        cat=self.catalog();http,_=self.remote_rows(cat,self.rows())
        history.scan_all(cat,http,lambda **kw:None,max_batches=1,buffer_bytes=1)
        with self.assertRaisesRegex(ValueError,'Global scan must finish'):single_pass.process_job(cat,http,lambda **kw:None)
        self.assertEqual(cat.db.execute("SELECT COUNT(*) FROM jobs WHERE status='complete'").fetchone()[0],0)
    def test_directory_snapshot_shares_history_files_and_has_no_full_dataset_zip(self):
        cat=self.catalog();http,_=self.remote_rows(cat,self.rows());history.scan_all(cat,http,lambda **kw:None)
        first=cp.snapshot(cat,self.base/'checkpoints');second=cp.snapshot(cat,self.base/'checkpoints')
        a=json.loads(first.read_text());b=json.loads(second.read_text())
        history_keys=[k for k in a['files'] if '/history-parts/' in k]
        self.assertTrue(history_keys)
        for key in history_keys:self.assertEqual(a['files'][key],b['files'][key])
        self.assertFalse(list((self.base/'checkpoints').rglob('*.parquet')))
        self.assertFalse(list((self.base/'checkpoints').rglob('*.zip')))
        cp.inspect(second)
    def test_corrupt_latest_history_falls_back_to_prior_snapshot_without_reset(self):
        cat=self.catalog();http,_=self.remote_rows(cat,self.rows())
        first=cp.snapshot(cat,self.base/'checkpoints')
        history.scan_all(cat,http,lambda **kw:None);latest=cp.snapshot(cat,self.base/'checkpoints')
        part=cat.db.execute('SELECT file FROM history_parts LIMIT 1').fetchone()[0]
        path=cat.root/part;path.write_bytes(b'x'*path.stat().st_size)
        with self.assertRaisesRegex(ValueError,'checksum'):cp.inspect(latest)
        target=self.space/'new-output'/'workspace';store=target.parent/'checkpoints'
        summary=single_pass.prepare(target,store,self.base)
        self.assertEqual(summary['users_checked'],2)
        other=Catalog(target,min_free=0);self.addCleanup(other.close)
        self.assertFalse(other.get('shared_scan:scan_done',False));self.assertEqual(other.db.execute('SELECT SUM(rows) FROM parts').fetchone()[0],3)
    def test_active_worker_import_restores_and_deduplicates_without_source_network(self):
        cat=self.catalog();http,_=self.remote_rows(cat,self.rows());history.scan_all(cat,http,lambda **kw:None)
        job=json.loads(cat.db.execute('SELECT data FROM jobs ORDER BY id LIMIT 1').fetchone()[0])
        with cat.transaction():cat.set('active_job',job['id'])
        root=cat.root/'workers'/job['id'];state=State(root,Budget(root,128*MIB,0))
        single_pass.cohorts.materialize_job(cat,job,state);history.materialize_history(cat,job,state,lambda **kw:None);state.close()
        marker=cp.snapshot(cat,self.base/'checkpoints');target=self.space/'restored-output'/'workspace'
        cp.restore(marker,target,expected_policy=cat.get('plan')['policy'])
        other=Catalog(target,min_free=0);self.addCleanup(other.close)
        forbidden=mock.Mock();forbidden.cached=http.cached;forbidden.prune_cache=mock.Mock()
        self.assertTrue(single_pass.process_job(other,forbidden,lambda **kw:None))
        forbidden.bytes.assert_not_called()
        row=other.db.execute("SELECT completed_file FROM jobs WHERE status='complete'").fetchone()
        with zipfile.ZipFile(other.root/row[0]) as z:self.assertEqual(json.loads(z.read('dataset/manifest.json'))['files']['listens.jsonl']['rows'],2)
    def test_shared_metadata_response_survives_restore_without_second_api_call(self):
        cat=self.catalog();client=single_pass.MetadataHttp(cat,lambda **kw:None);self.addCleanup(client.session.close)
        url='https://musicbrainz.org/ws/2/recording/'+SONG1
        with mock.patch('lb_etl.io.Http.cached',return_value=({'id':SONG1},{'url':url,'fetched_at_utc':'original'})) as call:
            self.assertEqual(client.cached(url),client.cached(url));self.assertEqual(call.call_count,1)
        marker=cp.snapshot(cat,self.base/'checkpoints');target=self.space/'cache-restored'/'workspace';cp.restore(marker,target,expected_policy=cat.get('plan')['policy'])
        other=Catalog(target,min_free=0);self.addCleanup(other.close);next_http=single_pass.MetadataHttp(other,lambda **kw:None);self.addCleanup(next_http.session.close)
        with mock.patch('lb_etl.io.Http.cached',side_effect=AssertionError('No repeated metadata API request')):
            self.assertEqual(next_http.cached(url)[0]['id'],SONG1)
    def test_runner_resumes_phases_and_never_scans_source_again_after_scan_done(self):
        cat=self.catalog();http,pinned=self.remote_rows(cat,self.rows());cat.close()
        with mock.patch.object(single_pass,'MetadataHttp',return_value=http),mock.patch.object(single_pass,'pin',return_value=pinned):
            code=single_pass.run(self.base/'workspace',self.base/'checkpoints',max_batches=1,checkpoint_seconds=99999,progress_seconds=99999)
        self.assertEqual(code,0)
        # Fixture Http close is a mock; range behavior remains available.
        with mock.patch.object(single_pass,'MetadataHttp',return_value=http),mock.patch.object(single_pass,'pin',return_value=pinned):
            code=single_pass.run(self.base/'workspace',self.base/'checkpoints',checkpoint_seconds=99999,progress_seconds=99999)
        self.assertEqual(code,0)
        calls=http.session.get.call_count
        with mock.patch.object(single_pass,'MetadataHttp',return_value=http),mock.patch.object(single_pass,'pin',side_effect=AssertionError('No second source pin/scan')):
            self.assertEqual(single_pass.run(self.base/'workspace',self.base/'checkpoints',checkpoint_seconds=99999,progress_seconds=99999),0)
        self.assertEqual(http.session.get.call_count,calls)
        summary=json.loads((self.base/'checkpoints'/'SINGLE_PASS_SESSION.json').read_text())
        self.assertTrue(summary['dataset_complete'])

    def test_real_threshold_uses_clean_user_recording_count_and_keeps_love_and_hate(self):
        cat=self.catalog()
        frequent='66666666-6666-4666-8666-666666666666'
        boundary='77777777-7777-4777-8777-777777777777'
        rows=[event(1500000000+i*20000,mid=frequent) for i in range(501)]
        rows += [event(1500000000+i*20000,mid=boundary) for i in range(500)]
        rows += [event(1500000000,mid=boundary),event(1500000000),event(1510000000)]
        http,_=self.remote_rows(cat,rows);history.scan_all(cat,http,lambda **kw:None)
        self.assertGreater(cat.get('shared_scan:listens_stored_count'),1000)
        while single_pass.process_job(cat,http,lambda **kw:None):pass
        preferences=[];hates=[]
        for job in cat.db.execute("SELECT completed_file FROM jobs WHERE status='complete'"):
            with zipfile.ZipFile(cat.root/job[0]) as z:
                preferences.extend(json.loads(line) for line in z.read('dataset/preferences.jsonl').splitlines())
                hates.extend(json.loads(line) for line in z.read('dataset/hates.jsonl').splitlines())
        selected={p['recording_mbid']:p for p in preferences}
        self.assertEqual(selected[frequent]['user_recording_listen_count'],501)
        self.assertEqual(selected[frequent]['selection_reason'],'high_frequency_only')
        self.assertEqual(selected[SONG1]['selection_reason'],'love_only')
        self.assertNotIn(boundary,selected)  # 501 observations, only 500 unique events.
        self.assertEqual(len(hates),1);self.assertEqual(hates[0]['score'],-1)

    def test_replayed_source_batch_with_changed_payload_is_rejected(self):
        cat=self.catalog();history.freeze_users(cat)
        state=history.ScanState(cat,lambda **kw:None);sink=history.HistorySink(cat,state,buffer_bytes=1)
        member={'header_offset':0,'name':'part'};cursor={'tar_offset':0,'group':0,'batch':1}
        sink.commit_batch(state,member,0,0,[event()],sink.users,cursor)
        with self.assertRaisesRegex(ValueError,'replay differs'):
            sink.commit_batch(state,member,0,0,[event(1500000001)],sink.users,cursor)
        self.assertEqual(cat.get('shared_scan:listens_stored_count'),1)

    def test_checkpoint_retention_keeps_two_manifests_without_deleting_shared_parts(self):
        cat=self.catalog();http,_=self.remote_rows(cat,self.rows());history.scan_all(cat,http,lambda **kw:None)
        store=self.base/'checkpoints'
        first=cp.snapshot(cat,store);second=cp.snapshot(cat,store);third=cp.snapshot(cat,store)
        self.assertFalse(first.exists());self.assertTrue(second.exists());self.assertTrue(third.exists())
        for p in cat.db.execute('SELECT file,sha256 FROM history_parts'):self.assertEqual(digest(cat.root/p[0]),p[1])
        cp.inspect(second);cp.inspect(third)

    def test_wrong_demographic_mode_never_overwrites_input_or_starts_again(self):
        cat=self.catalog();marker=cp.snapshot(cat,self.base/'checkpoints');before=marker.read_bytes()
        target=self.space/'wrong-mode'/'workspace'
        with self.assertRaisesRegex(ValueError,'No valid checkpoint'):
            single_pass.prepare(target,target.parent/'checkpoints',self.base,with_demographics=True)
        self.assertFalse(target.exists());self.assertEqual(marker.read_bytes(),before)

    def test_new_notebooks_compile_and_keep_output_and_resume_defaults(self):
        folder=Path(__file__).resolve().parents[1]/'notebooks'
        for name in ('with','without'):
            d=json.loads((folder/f'music_single_pass_{name}_demographics.ipynb').read_text(encoding='utf-8'))
            cells=[''.join(c['source']) for c in d['cells'] if c['cell_type']=='code']
            for code in cells:compile(code,'notebook','exec')
            self.assertIn('FIRST_RUN = False',cells[0]);self.assertIn("STAGE = 'auto'",cells[0])
            self.assertIn("Path('/kaggle/working/music-single-pass-'",cells[1])
            self.assertIn('single_pass.run',cells[2])

    def test_output_capacity_failure_keeps_last_verified_checkpoint_and_all_parts(self):
        cat=self.catalog();marker=cp.snapshot(cat,self.base/'checkpoints');before=marker.read_bytes()
        with mock.patch.object(cp,'OUTPUT_LIMIT',1):
            with self.assertRaises(CapacityError):cp.snapshot(cat,self.base/'checkpoints')
        self.assertEqual(marker.read_bytes(),before);cp.inspect(marker)
        self.assertEqual(cat.db.execute('SELECT SUM(rows) FROM parts').fetchone()[0],3)

    def test_legacy_worker_history_is_preserved_and_not_counted_twice(self):
        cat=self.catalog();http,_=self.remote_rows(cat,self.rows());history.scan_all(cat,http,lambda **kw:None)
        job=json.loads(cat.db.execute("SELECT data FROM jobs WHERE id=(SELECT job_id FROM assigned WHERE name='done')").fetchone()[0])
        root=cat.root/'workers'/job['id'];state=State(root,Budget(root,128*MIB,0));self.addCleanup(state.close)
        single_pass.cohorts.materialize_job(cat,job,state)
        part=cat.db.execute('SELECT * FROM history_parts LIMIT 1').fetchone()
        import pyarrow.parquet as pq
        existing=next(r for r in pq.read_table(cat.root/part['file']).to_pylist() if r['user_id']==2)
        with state.transaction():state.db.execute('INSERT INTO listens VALUES (?,?,?,?,?)',tuple(existing[n] for n in history.SCHEMA.names[1:]))
        history.materialize_history(cat,job,state,lambda **kw:None)
        self.assertEqual(state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0],2)
        self.assertEqual(state.db.execute('SELECT data FROM listens WHERE event_key=?',(existing['event_key'],)).fetchone()[0],existing['data'])

    def test_invalid_json_entity_is_not_persisted_in_shared_metadata_cache(self):
        cat=self.catalog();client=single_pass.MetadataHttp(cat,lambda **kw:None);self.addCleanup(client.session.close)
        with mock.patch('lb_etl.io.Http.cached',return_value=({'error':'temporary gateway message'},{'url':'fixture'})):
            with self.assertRaises(requests.RequestException):client.cached('https://musicbrainz.org/ws/2/recording/'+SONG1)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM shared_responses').fetchone()[0],0)
