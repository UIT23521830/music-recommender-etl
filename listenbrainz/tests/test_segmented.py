"""Cross-Output restore, source replay, incomplete evidence and capacity faults."""
import json
from contextlib import closing
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
from unittest import mock
import zipfile

import single_pass
from lb_etl import segmented as seg, single_checkpoint as cp, shared_history as history
from lb_etl.io import CapacityError, Budget, MIB
from lb_etl.shards import Catalog, digest
from lb_etl.state import State
from test_pipeline import Isolated, event, SONG1
import test_single_pass as fixtures


class SegmentedTests(Isolated):
    source=fixtures.SinglePassTests.source
    catalog=fixtures.SinglePassTests.catalog
    remote_rows=fixtures.SinglePassTests.remote_rows
    rows=fixtures.SinglePassTests.rows

    def setUp(self):
        super().setUp()
        self.extra=TemporaryDirectory(prefix='lb-segmented-test-');self.addCleanup(self.extra.cleanup)
        self.space=Path(self.extra.name).resolve();self.base=self.space/'input-old';self.base.mkdir()

    def restore(self, marker, name='output-new', inputs=None):
        root=self.space/name/'workspace'
        seg.restore(marker,root,inputs or self.space,expected_policy=self.contract)
        cat=Catalog(root,min_free=0);self.addCleanup(cat.close)
        return cat

    def legacy(self, *, complete=False):
        cat=self.catalog();http,_=self.remote_rows(cat,self.rows())
        history.scan_all(cat,http,lambda **kw:None,max_batches=None if complete else 1,buffer_bytes=1)
        self.contract=cat.get('plan')['policy']
        return cat,cp.snapshot(cat,self.base/'checkpoints')

    def test_legacy_restore_mounts_payloads_preserves_cursor_and_sources(self):
        old,marker=self.legacy();before={r['file']:digest(old.root/r['file']) for r in old.db.execute('SELECT * FROM history_parts')}
        cat=self.restore(marker)
        self.assertEqual(cat.get('shared_scan:scan_cursor'),old.get('shared_scan:scan_cursor'))
        self.assertEqual(cat.get('history_universe_sha256'),old.get('history_universe_sha256'))
        self.assertFalse((cat.root/'history-parts').exists());self.assertFalse((cat.root/'parts').exists())
        self.assertEqual(cat.get('storage_layout'),seg.STORAGE)
        self.assertTrue(cat.get('retain_incomplete'))
        self.assertEqual(before,{p:digest(history.authenticated(cat,p,h)) for p,h in before.items()})
        actual=[r for p in cat.db.execute('SELECT * FROM parts') for r in cat.iter_part(dict(p))]
        expected=[r for p in old.db.execute('SELECT * FROM parts') for r in old.iter_part(dict(p))]
        self.assertEqual(sorted(actual),sorted(expected))

    def test_three_vms_keep_every_observation_and_deduplicate_without_rescan(self):
        old,marker=self.legacy();cat=self.restore(marker,'vm2')
        http,_=self.remote_rows(cat,self.rows())
        history.scan_all(cat,http,lambda **kw:None,max_batches=1,buffer_bytes=1)
        second=cp.snapshot(cat,cat.root.parent/'checkpoints');m=json.loads(second.read_text())
        self.assertEqual(m['format'],seg.FORMAT);self.assertTrue(m['external_files'])
        self.assertTrue(any('/history-parts/' in n for n in m['files']))
        third=self.restore(second,'vm3');http3,_=self.remote_rows(third,self.rows())
        self.assertTrue(history.scan_all(third,http3,lambda **kw:None,buffer_bytes=1))
        self.assertEqual(third.get('shared_scan:listens_stored_count'),5)
        calls=http3.session.get.call_count
        while single_pass.process_job(third,http3,lambda **kw:None):pass
        self.assertEqual(http3.session.get.call_count,calls)
        for row in third.db.execute("SELECT * FROM jobs WHERE status='complete'"):
            with zipfile.ZipFile(third.root/row['completed_file']) as z:
                m=json.loads(z.read('dataset/manifest.json'))
                self.assertEqual(m['files']['listens.jsonl']['rows'],2)
                retained=json.loads(z.read('raw/RETENTION.json'))
                self.assertGreaterEqual(retained['tables']['listens'],2)
                self.assertIn('raw/README.md',z.namelist())
                self.assertTrue(single_pass.cohorts.verify_completed(third.root/row['completed_file'],json.loads(row['data']),third.get('lineage')))
        last=cp.snapshot(third,third.root.parent/'checkpoints')
        fourth=self.restore(last,'vm4')
        self.assertFalse((fourth.root/'completed').exists())
        with mock.patch.object(single_pass,'MetadataHttp',return_value=http3),mock.patch.object(single_pass,'pin',side_effect=AssertionError('Must not scan again')):
            self.assertEqual(single_pass.run(fourth.root,fourth.root.parent/'checkpoints',partitioned=True,progress_seconds=99999),0)

    def test_missing_old_output_is_fatal_without_creating_or_rolling_back(self):
        old,marker=self.legacy();cat=self.restore(marker)
        latest=cp.snapshot(cat,cat.root.parent/'checkpoints')
        # Only the new delta is attached; original Input has not been attached.
        root=self.space/'failed'/'workspace'
        with self.assertRaisesRegex(seg.MissingInput,'prior saved Outputs'):
            seg.restore(latest,root,cat.root.parent,expected_policy=self.contract)
        self.assertFalse(root.exists());self.assertTrue(marker.exists())
        with self.assertRaisesRegex(ValueError,'refusing rollback'):
            single_pass.prepare(root,root.parent/'checkpoints',cat.root.parent,partitioned=True)
        self.assertFalse(root.exists())

    def test_modified_input_payload_is_rejected_and_never_overwritten(self):
        old,marker=self.legacy();cat=self.restore(marker)
        latest=cp.snapshot(cat,cat.root.parent/'checkpoints')
        path=old.root/old.db.execute('SELECT file FROM history_parts LIMIT 1').fetchone()[0]
        path.write_bytes(b'x'*path.stat().st_size);bad=path.read_bytes()
        with self.assertRaises(seg.MissingInput):self.restore(latest,'corrupt')
        self.assertEqual(path.read_bytes(),bad)

    def test_input_mount_paths_are_rebuilt_on_new_vm(self):
        old,marker=self.legacy();cat=self.restore(marker)
        latest=cp.snapshot(cat,cat.root.parent/'checkpoints')
        # Simulate Kaggle changing all Input slugs/paths between sessions.
        attached=self.space/'renamed-inputs';attached.mkdir()
        shutil.copytree(self.base,attached/'first-version')
        shutil.copytree(cat.root.parent,attached/'second-version')
        other=self.restore(attached/'second-version'/latest.relative_to(cat.root.parent),'new-slugs',attached)
        for relative,expected in cp.references(other.db).items():
            self.assertTrue(history.authenticated(other,relative,expected).is_relative_to(attached))

    def test_external_history_replay_checks_markers_without_publishing_duplicate(self):
        old,marker=self.legacy();cat=self.restore(marker)
        state=history.ScanState(cat,lambda **kw:None);sink=history.HistorySink(cat,state,buffer_bytes=1)
        batch=cat.db.execute('SELECT * FROM history_batches ORDER BY member,row_group,batch LIMIT 1').fetchone()
        member={'header_offset':batch['member'],'name':'fixture/0.parquet'}
        cursor=cat.get('shared_scan:scan_cursor');count=cat.get('shared_scan:listens_stored_count')
        sink.commit_batch(state,member,batch['row_group'],batch['batch'],self.rows()[:2],sink.users,cursor)
        sink.flush()
        self.assertEqual(cat.get('shared_scan:listens_stored_count'),count)
        self.assertFalse((cat.root/'history-parts').exists())

    def test_snapshot_failure_preserves_previous_checkpoint_and_mounts(self):
        old,marker=self.legacy();cat=self.restore(marker)
        first=cp.snapshot(cat,cat.root.parent/'checkpoints');before=first.read_bytes()
        with mock.patch.object(seg,'OUTPUT_LIMIT',1):
            with self.assertRaises(CapacityError):cp.snapshot(cat,cat.root.parent/'checkpoints')
        self.assertEqual(first.read_bytes(),before)
        seg.locate(first,self.space)

    def test_source_missing_mbid_and_metadata_fields_remain_in_retained_sql(self):
        old=self.catalog()
        missing=event(1520000000,mid=None);missing['recording_msid']=None;missing['release_name']=None
        rows=self.rows()+[missing]
        http,_=self.remote_rows(old,rows);history.scan_all(old,http,lambda **kw:None,buffer_bytes=1)
        self.contract=old.get('plan')['policy'];marker=cp.snapshot(old,self.base/'checkpoints')
        cat=self.restore(marker)
        while single_pass.process_job(cat,http,lambda **kw:None):pass
        total_missing=0
        for row in cat.db.execute("SELECT * FROM jobs WHERE status='complete'"):
            with zipfile.ZipFile(cat.root/row['completed_file']) as z:
                audit=json.loads(z.read('raw/RETENTION.json'));total_missing+=audit['unmapped_listens']
                target=self.space/(row['id']+'.sqlite3');target.write_bytes(z.read('raw/state.sqlite3'))
                with closing(sqlite3.connect(target)) as db:
                    for mid,data in db.execute('SELECT recording_mbid,data FROM listens WHERE recording_mbid IS NULL'):
                        self.assertIsNone(mid);self.assertIsNone(json.loads(data)['release_name'])
                self.assertTrue(single_pass.cohorts.verify_completed(cat.root/row['completed_file'],json.loads(row['data']),cat.get('lineage')))
        self.assertEqual(total_missing,1)

    def test_rollover_stops_before_capacity_and_saves_cursor(self):
        old,marker=self.legacy();cat=self.restore(marker);root=cat.root;cursor=cat.get('shared_scan:scan_cursor');cat.close()
        with mock.patch.object(seg,'SOFT_LIMIT',1),mock.patch.object(single_pass,'pin',side_effect=AssertionError('No source work after rollover')):
            self.assertEqual(single_pass.run(root,root.parent/'checkpoints',partitioned=True),0)
        summary=json.loads((root.parent/'checkpoints'/'SINGLE_PASS_SESSION.json').read_text())
        self.assertEqual(summary['status'],'rollover_required');self.assertFalse(summary['dataset_complete'])
        latest=root.parent/summary['last_saved_manifest']
        other=self.restore(latest,'rollover-next')
        self.assertEqual(other.get('shared_scan:scan_cursor'),cursor)

    def test_no_downgrade_wrong_mode_or_overwrite(self):
        old,marker=self.legacy();cat=self.restore(marker);latest=cp.snapshot(cat,cat.root.parent/'checkpoints')
        with self.assertRaisesRegex(FileExistsError,'overwrite'):self.restore(latest)
        target=self.space/'wrong'/'workspace'
        with self.assertRaisesRegex(ValueError,'refusing rollback'):
            single_pass.prepare(target,target.parent/'checkpoints',self.space,partitioned=True,with_demographics=True)
        with self.assertRaises(ValueError):single_pass.prepare(target,target.parent/'checkpoints',self.space)

    def test_malicious_external_path_is_rejected(self):
        old,marker=self.legacy();cat=self.restore(marker);latest=cp.snapshot(cat,cat.root.parent/'checkpoints')
        m=json.loads(latest.read_text());m['external_files']['workspace/../escape']={'bytes':0,'sha256':'0'*64}
        latest.write_text(json.dumps(m),encoding='utf-8')
        with self.assertRaisesRegex(ValueError,'Unsafe'):self.restore(latest,'unsafe')

    def test_feedback_republication_reuses_authenticated_input_and_original_hash(self):
        old,marker=self.legacy();cat=self.restore(marker)
        row=dict(cat.db.execute('SELECT * FROM parts ORDER BY id LIMIT 1').fetchone())
        values=list(cat.iter_part(row));created=cat.write_parts(row['user_name'],values)
        self.assertEqual(created[0]['sha256'],row['sha256']);self.assertEqual(created[0]['file'],row['file'])
        self.assertFalse(list((cat.root/'parts').iterdir()))
        with cat.transaction():cat.register_parts(created)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM parts').fetchone()[0],old.db.execute('SELECT COUNT(*) FROM parts').fetchone()[0])

    def test_active_worker_snapshot_restores_partial_import_without_duplicate_events(self):
        old,marker=self.legacy(complete=True);cat=self.restore(marker)
        job=json.loads(cat.db.execute('SELECT data FROM jobs ORDER BY id LIMIT 1').fetchone()[0])
        with cat.transaction():cat.set('active_job',job['id'])
        state=State(cat.root/'workers'/job['id'],Budget(cat.root/'workers'/job['id'],128*MIB,0))
        try:
            single_pass.cohorts.materialize_job(cat,job,state)
            history.materialize_history(cat,job,state,lambda **kw:None)
        finally:state.close()
        latest=cp.snapshot(cat,cat.root.parent/'checkpoints');other=self.restore(latest,'active-vm')
        http,_=self.remote_rows(other,self.rows())
        self.assertTrue(single_pass.process_job(other,http,lambda **kw:None))
        row=other.db.execute("SELECT * FROM jobs WHERE id=?",(job['id'],)).fetchone()
        with zipfile.ZipFile(other.root/row['completed_file']) as z:
            self.assertEqual(json.loads(z.read('dataset/manifest.json'))['files']['listens.jsonl']['rows'],2)
            self.assertEqual(json.loads(z.read('raw/RETENTION.json'))['tables']['listens'],2)

    def test_metadata_cache_reads_input_without_another_api_request(self):
        old,marker=self.legacy();http=single_pass.MetadataHttp(old,lambda **kw:None);self.addCleanup(http.session.close)
        url='https://musicbrainz.org/ws/2/recording/'+SONG1
        with mock.patch('lb_etl.io.Http.cached',return_value=({'id':SONG1},{'url':url})):
            http.cached(url)
        marker=cp.snapshot(old,self.base/'checkpoints');cat=self.restore(marker)
        client=single_pass.MetadataHttp(cat,lambda **kw:None);self.addCleanup(client.session.close)
        with mock.patch('lb_etl.io.Http.cached',side_effect=AssertionError('Must reuse Input cache')):
            self.assertEqual(client.cached(url)[0]['id'],SONG1)
        self.assertFalse((cat.root/'metadata-parts').exists())

    def test_new_notebooks_compile_and_pin_release_and_storage_layout(self):
        for mode in ('with','without'):
            p=Path(__file__).resolve().parents[1]/'notebooks'/f'music_segmented_{mode}_demographics.ipynb'
            n=json.loads(p.read_text(encoding='utf-8'));codes=[''.join(c['source']) for c in n['cells'] if c['cell_type']=='code']
            for code in codes:compile(code,'notebook','exec')
            self.assertIn('FIRST_RUN = False',codes[0]);self.assertIn("'v2.8.0'",codes[1])
            self.assertIn('partitioned=True',codes[1]);self.assertIn('partitioned=True',codes[2])
            self.assertIn('music-segmented-',codes[1]);self.assertIn('hours=10',codes[2])

    def test_bulk_completed_archive_keeps_opaque_extension(self):
        old,marker=self.legacy(complete=True);cat=self.restore(marker)
        with cat.transaction():cat.set('bulk_first_enabled',True)
        http,_=self.remote_rows(cat,self.rows())
        self.assertTrue(single_pass.process_job(cat,http,lambda **kw:None))
        name=cat.db.execute("SELECT completed_file FROM jobs WHERE status='complete'").fetchone()[0]
        self.assertTrue(name.endswith('.job.bin'),name)

    def test_failed_final_save_is_not_reported_as_successful_rollover(self):
        old,marker=self.legacy();cat=self.restore(marker);root=cat.root;cat.close()
        original=cp.snapshot;calls=0
        def snapshot(*args,**kw):
            nonlocal calls
            calls+=1
            if calls>1:raise CapacityError('fixture final backup failure')
            return original(*args,**kw)
        # A freshly booted Linux VM may have monotonic uptime below 180 seconds.
        # Startup must save immediately, independent of host uptime.
        with mock.patch.object(seg,'SOFT_LIMIT',1),mock.patch.object(cp,'snapshot',side_effect=snapshot),mock.patch.object(single_pass.time,'monotonic',return_value=1):
            self.assertEqual(single_pass.run(root,root.parent/'checkpoints',partitioned=True),1)
        summary=json.loads((root.parent/'checkpoints'/'SINGLE_PASS_SESSION.json').read_text())
        self.assertEqual(summary['status'],'failed');self.assertIn('final backup failure',summary['last_error'])
        self.assertTrue((root.parent/summary['last_saved_manifest']).is_file())

    def test_newer_unexpanded_v3_zip_cannot_silently_select_older_input(self):
        old,marker=self.legacy();cat=self.restore(marker)
        latest=cp.snapshot(cat,cat.root.parent/'checkpoints')
        attached=self.space/'zip-only-inputs';attached.mkdir()
        shutil.copytree(self.base,attached/'old-output')
        m=json.loads(latest.read_text())
        with zipfile.ZipFile(attached/'results-new.zip','w') as z:
            z.write(latest,arcname='checkpoints/'+latest.parent.name+'/SINGLE_PASS.json')
            for name in m['files']:z.write(cat.root.parent/name,arcname=name)
        root=self.space/'zip-restore-failure'/'workspace'
        with self.assertRaisesRegex(ValueError,'Extract the latest v3'):
            single_pass.prepare(root,root.parent/'checkpoints',attached,partitioned=True)
        self.assertFalse(root.exists())
