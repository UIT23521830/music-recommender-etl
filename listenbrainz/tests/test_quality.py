"""Quality derivation: real semantics on synthetic, offline crash fixtures."""
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock
import zipfile
import uuid
from io import BytesIO
import tarfile
import requests

import quality_pipeline as runner
import single_pass
from lb_etl import quality_spec as spec,quality_history as qh,quality_export as qe
from lb_etl import shared_history as history,single_checkpoint as cp,segmented as seg,metadata
from lb_etl.io import Budget,MIB
from lb_etl.shards import Catalog,digest
from lb_etl.state import State
from test_pipeline import Isolated,event,SONG1,SONG2,ARTIST,MSID,RELEASE
import test_single_pass as fixtures


def record(mid=SONG1):
    return {'recording_mbid':mid,'title':'Song A' if mid==SONG1 else 'Song B',
        'artist_credit':'Fixture Artist','artist_mbids':[ARTIST],'genres':['rock'],'tags':['rock'],
        'duration_ms':200000,'release_mbid':RELEASE,'release_name':'Fixture Album','release_date':'2020',
        'release_date_precision':'year','release_relation_verified':True}


def artist(kind='Person'):
    return {'artist_mbid':ARTIST,'name':'Fixture Artist','type':kind,'country':'GB','area':{'name':'England'},
        'genres':['rock'],'tags':['rock'],'aliases':[],'life_span':{'begin':'1980'},
        'gender':'Male' if kind=='Person' else None,'birth_date':'1980' if kind=='Person' else None,
        'formed_date':'2000' if kind=='Group' else None}


class QualityTests(Isolated):
    source=fixtures.SinglePassTests.source
    catalog=fixtures.SinglePassTests.catalog
    remote_rows=fixtures.SinglePassTests.remote_rows

    def setUp(self):
        super().setUp();self.extra=TemporaryDirectory(prefix='lb-quality-test-');self.addCleanup(self.extra.cleanup)
        self.space=Path(self.extra.name).resolve();self.base=self.space/'input';self.base.mkdir()

    def setup_cat(self,rows=None,*,max_batches=None,buffer_bytes=1,target=2):
        cat=self.catalog();http,pinned=self.remote_rows(cat,rows or [event(),event(1510000000),event(user=3),event(1510000000,user=3)])
        with mock.patch.object(qh,'validate_source',return_value={'fixture':True}):runner.install(cat,target=target)
        history.scan_all(cat,http,lambda **kw:None,max_batches=max_batches,buffer_bytes=buffer_bytes)
        qh.index_parts(cat,http,lambda **kw:None)
        return cat,http,pinned

    def worker(self,cat,user=None):
        user=user or cat.db.execute('SELECT * FROM quality_users WHERE numeric_id=2').fetchone()
        root=cat.root/'quality-workers'/('user-'+str(user['numeric_id']))
        state=State(root,Budget(root,512*MIB,0));self.addCleanup(state.close)
        single_pass.cohorts.materialize_job(cat,runner.job_for(cat,user),state)
        qh.materialize(cat,user,state,lambda **kw:None)
        for mid in [r[0] for r in state.db.execute('SELECT mbid FROM recordings')]:
            with state.transaction():state.db.execute("UPDATE recordings SET status='done',data=? WHERE mbid=?",(json.dumps(record(mid)),mid))
        with state.transaction():
            state.db.execute('INSERT OR REPLACE INTO artists VALUES (?,?,?)',(ARTIST,'done',json.dumps(artist())))
            state.set('metadata_done',True)
        return state,user

    def read(self,folder,table):return [json.loads(l) for l in (folder/(table+'.jsonl')).read_text(encoding='utf-8').splitlines()]

    def test_current_partial_member_cannot_be_finalized(self):
        cat,http,_=self.setup_cat(max_batches=1)
        self.assertEqual(cat.db.execute('SELECT status FROM quality_users WHERE numeric_id=2').fetchone()[0],'observed')
        self.assertIsNone(runner.next_user(cat))
        with self.assertRaisesRegex(ValueError,'not complete'):
            qh.materialize(cat,cat.db.execute('SELECT * FROM quality_users LIMIT 1').fetchone(),self.state,lambda **kw:None)
        history.scan_all(cat,http,lambda **kw:None);qh.index_parts(cat,http,lambda **kw:None)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM quality_users WHERE status=?',('ready',)).fetchone()[0],2)

    def test_index_and_import_are_idempotent_with_no_network_replay(self):
        cat,http,_=self.setup_cat();before=[tuple(r) for r in cat.db.execute('SELECT * FROM quality_users')]
        calls=http.session.get.call_count;qh.index_parts(cat,http,lambda **kw:None)
        self.assertEqual(before,[tuple(r) for r in cat.db.execute('SELECT * FROM quality_users')])
        state,user=self.worker(cat);qh.materialize(cat,user,state,lambda **kw:None)
        self.assertEqual(state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0],2)
        self.assertEqual(http.session.get.call_count,calls)

    def test_projection_count_mismatch_cannot_mark_user_complete(self):
        cat,http,_=self.setup_cat(max_batches=1)
        with cat.transaction():
            cat.set('quality_source_index_done',True)
            cat.db.execute('INSERT INTO quality_source_users VALUES (?,?,?,?,?)',(2,1500000000,1510000000,3,-1))
        with self.assertRaisesRegex(ValueError,'projection counts'):qh.index_parts(cat,http,lambda **kw:None)
        self.assertEqual(cat.db.execute('SELECT observations FROM quality_users WHERE numeric_id=2').fetchone()[0],2)

    def test_unsorted_spark_source_supported_and_identical_batch_replay_idempotent(self):
        cat=self.catalog();self.remote_rows(cat,[event()]);history.freeze_users(cat)
        with mock.patch.object(qh,'validate_source',return_value={}):runner.install(cat)
        state=history.ScanState(cat,lambda **kw:None);sink=history.HistorySink(cat,state,buffer_bytes=1)
        member={'name':'fixture.parquet','header_offset':0};cursor={'tar_offset':0,'group':0,'batch':1}
        sink.commit_batch(state,member,0,0,[event(user=3),event(user=2)],sink.users,cursor)
        sink.commit_batch(state,member,0,0,[event(user=3),event(user=2)],sink.users,cursor)
        self.assertEqual(cat.get('shared_scan:listens_stored_count'),2)

    def test_every_complete_unrated_track_retained_and_500_is_only_flag(self):
        frequent='66666666-6666-4666-8666-666666666666';boundary='77777777-7777-4777-8777-777777777777'
        rows=[event(1500000000+i*20000,mid=frequent) for i in range(501)]
        rows += [event(1500000000+i*20000,mid=boundary) for i in range(500)]
        rows += [event(1500000000,mid=boundary),event(),event(1510000000),event(1510000001,mid=SONG2)]
        for r in rows:r['recording_msid']=str(uuid.uuid5(uuid.NAMESPACE_URL,r['recording_mbid']))
        original=fixtures.tar_fixture
        with mock.patch.object(fixtures,'tar_fixture',side_effect=lambda rows:original(rows,row_group_size=2000)):
            cat,_,_=self.setup_cat(rows,buffer_bytes=16*MIB)
        state,user=self.worker(cat)
        folder,result=qe.publish(state,spec.make(),lambda **kw:None)
        items={r['recording_mbid']:r for r in self.read(folder,'interactions')}
        self.assertEqual(items[frequent]['user_recording_listen_count'],501);self.assertTrue(items[frequent]['is_high_frequency'])
        self.assertEqual(items[boundary]['user_recording_listen_count'],500);self.assertFalse(items[boundary]['is_high_frequency'])
        self.assertTrue(items[boundary]['no_feedback_observed']);self.assertIn(boundary,items)
        self.assertTrue(items[SONG1]['is_loved']);self.assertTrue(items[SONG2]['is_hated'])
        self.assertEqual(result['retained_listens'],1004)
        self.assertEqual(len(self.read(folder,'listens')),1004)

    def test_both_real_love_hate_flags_and_original_feedback_times(self):
        cat,_,_=self.setup_cat();state,_=self.worker(cat)
        with state.transaction():state.db.execute('INSERT INTO feedback VALUES (?,?,?,?,?,?,?)',('done','second-hate',SONG1,MSID,-1,200,'{}'))
        folder,_=qe.publish(state,spec.make(),lambda **kw:None)
        row=next(r for r in self.read(folder,'interactions') if r['recording_mbid']==SONG1)
        self.assertTrue(row['is_loved'] and row['is_hated']);self.assertFalse(row['no_feedback_observed'])
        self.assertEqual({r['created'] for r in self.read(folder,'feedback') if r['recording_mbid']==SONG1},{100,200})

    def test_all_credited_artists_required_for_love_and_hate(self):
        cat,_,_=self.setup_cat();state,_=self.worker(cat)
        second='88888888-8888-4888-8888-888888888888';r=record(SONG2);r['artist_mbids'].append(second)
        with state.transaction():state.db.execute('UPDATE recordings SET data=? WHERE mbid=?',(json.dumps(r),SONG2))
        folder,_=qe.publish(state,spec.make(),lambda **kw:None)
        self.assertNotIn(SONG2,{r['recording_mbid'] for r in self.read(folder,'recordings')})
        self.assertTrue(any(r['recording_mbid']==SONG2 and r['missing_fields'] for r in self.read(folder,'feedback-audit')))

    def test_partial_dates_real_empty_aliases_and_group_biography_applicability(self):
        self.assertEqual(spec.recording_missing(record()),[])
        self.assertEqual(spec.artist_missing(artist('Group'),spec.make()),[])
        self.assertTrue(spec.date_valid('2020-02'));self.assertFalse(spec.date_valid('2020-02-31'))
        a=artist();a['birth_date']=None
        self.assertIn('birth_date',spec.artist_missing(a,spec.make()))

    def test_missing_msid_feedback_audited_without_fabricated_zero_or_unrated(self):
        cat,_,_=self.setup_cat();state,_=self.worker(cat)
        with state.transaction():state.db.execute('UPDATE feedback SET recording_msid=NULL WHERE recording_mbid=?',(SONG1,))
        folder,_=qe.publish(state,spec.make(),lambda **kw:None)
        self.assertFalse(any(r['recording_mbid']==SONG1 for r in self.read(folder,'feedback')))
        row=next(r for r in self.read(folder,'interactions') if r['recording_mbid']==SONG1)
        self.assertTrue(row['is_loved']);self.assertFalse(row['no_feedback_observed'])
        self.assertTrue(any('recording_msid' in r['missing_fields'] for r in self.read(folder,'feedback-audit')))

    def test_span_uses_unmapped_events_before_filter_and_60_boundary_exclusive(self):
        rows=[event(),event(1500000000+61*86400,mid=None)]
        cat,_,_=self.setup_cat(rows);state,_=self.worker(cat)
        folder,_=qe.publish(state,spec.make(),lambda **kw:None)
        user=self.read(folder,'users')[0];self.assertEqual(user['history_span_days'],61)
        self.assertEqual(user['retained_listens'],1)
        with state.transaction():state.db.execute('UPDATE listens SET listened_at=? WHERE recording_mbid IS NULL',(1500000000+60*86400,))
        with self.assertRaisesRegex(ValueError,'<=60'):qe.publish(state,spec.make(),lambda **kw:None)

    def test_mapping_conflicts_rejected_not_counted_as_frequent(self):
        cat,_,_=self.setup_cat();state,_=self.worker(cat)
        with state.transaction():state.db.execute("UPDATE listens SET data=json_set(data,'$.track_name','Wrong title')")
        folder,result=qe.publish(state,spec.make(),lambda **kw:None)
        self.assertFalse(result['qualified']);self.assertEqual(self.read(folder,'users'),[])
        self.assertTrue(all('mapping_metadata_conflict' in r['missing_or_rejected'] for r in self.read(folder,'listen-audit')))

    def test_archive_atomic_recovery_preserves_raw_and_never_duplicates_output(self):
        cat,http,_=self.setup_cat();state,user=self.worker(cat)
        path,result=qe.archive(state,cat,user,spec.make(),lambda **kw:None)
        state.close()
        # Published archive exists but coordinator commit was lost.
        runner.process_user(cat,http,lambda **kw:None,user)
        runner.process_user(cat,http,lambda **kw:None,user)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM quality_outputs').fetchone()[0],1)
        self.assertEqual(qe.verify(path,cat.get('lineage'),spec.make(),2)['retained_listens'],2)
        with zipfile.ZipFile(path) as z:
            self.assertIn('raw/state.sqlite3',z.namelist());self.assertIn('raw/RETENTION.json',z.namelist())
        self.assertTrue(result['qualified'])

    def test_v4_restore_keeps_old_active_worker_new_worker_and_cursor(self):
        cat,_,_=self.setup_cat();state,user=self.worker(cat)
        job=json.loads(cat.db.execute('SELECT data FROM jobs ORDER BY id LIMIT 1').fetchone()[0])
        oldroot=cat.root/'workers'/job['id'];old=State(oldroot,Budget(oldroot,128*MIB,0))
        single_pass.cohorts.materialize_job(cat,job,old);old.close()
        with cat.transaction():cat.set('active_job',job['id']);cat.set('active_quality_user',2)
        before=(cat.get('shared_scan:scan_cursor'),cat.get('plan'),cat.get('history_universe_sha256'))
        marker=cp.snapshot(cat,self.base/'checkpoints');self.assertEqual(json.loads(marker.read_text())['format'],seg.QUALITY_FORMAT)
        out=self.space/'vm2'/'workspace';seg.restore(marker,out,self.space,expected_policy=cat.get('plan')['policy'])
        other=Catalog(out,min_free=0);self.addCleanup(other.close)
        self.assertEqual(before,(other.get('shared_scan:scan_cursor'),other.get('plan'),other.get('history_universe_sha256')))
        self.assertTrue((out/'workers'/job['id']/'state.sqlite3').is_file())
        restored=State(out/'quality-workers'/'user-2',Budget(out/'quality-workers'/'user-2',128*MIB,0));self.addCleanup(restored.close)
        qh.materialize(other,user,restored,lambda **kw:None)
        self.assertEqual(restored.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0],2)
        self.assertEqual(restored.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0],2)
        with self.assertRaisesRegex(ValueError,'quality_pipeline'):single_pass.run(out,out.parent/'checkpoints',partitioned=True)

    def test_target_is_verified_users_not_candidates_and_does_not_require_archive_end(self):
        cat,http,pinned=self.setup_cat(target=1)
        with cat.transaction():cat.set('shared_scan:scan_done',False);cat.set('quality_member_lookup',{'offset':cat.get('shared_scan:scan_cursor')['tar_offset'],'name':None})
        state,user=self.worker(cat);path,result=qe.archive(state,cat,user,spec.make(),lambda **kw:None);state.close()
        runner.finish_user(cat,user,path,result);root=cat.root;cat.close()
        with mock.patch.object(single_pass,'MetadataHttp',return_value=http),mock.patch.object(runner,'pin',side_effect=AssertionError('Target already reached, no extra source call')):
            self.assertEqual(runner.run(root,self.base/'checkpoints'),0)
        report=json.loads((self.base/'checkpoints'/'QUALITY_SESSION.json').read_text())
        self.assertEqual(report['quality_users_accepted'],1);self.assertTrue(report['dataset_complete']);self.assertFalse(report['source_scan_complete'])

    def test_quality_contract_change_refused_but_target_can_increase(self):
        cat,_,_=self.setup_cat();source=cat.get('plan');cursor=cat.get('shared_scan:scan_cursor')
        with mock.patch.object(qh,'validate_source',return_value={}):
            with self.assertRaisesRegex(ValueError,'rules changed'):runner.install(cat,min_tracks=20)
            runner.install(cat,target=5000)
        self.assertEqual(cat.get('quality_target'),5000);self.assertEqual(cat.get('plan'),source);self.assertEqual(cat.get('shared_scan:scan_cursor'),cursor)

    def test_unknown_incremental_source_cannot_claim_complete_history(self):
        with self.assertRaisesRegex(ValueError,'documented'):qh.validate_source({'url':'https://example.com/something-full.tar'})
        self.assertTrue(qh.validate_source({'url':'https://ftp.musicbrainz.org/x/listenbrainz-spark-dump-123-full.tar'})['writer'])

    def test_immutable_hash_cache_reuses_proof_and_invalidates_on_edit(self):
        p=self.space/'immutable';p.write_bytes(b'abc')
        with mock.patch.object(seg,'digest',wraps=digest) as h:
            a=seg.immutable_digest(p);self.assertEqual(a,seg.immutable_digest(p));self.assertEqual(h.call_count,1)
            p.write_bytes(b'changed');self.assertNotEqual(a,seg.immutable_digest(p));self.assertEqual(h.call_count,2)

    def test_quality_notebooks_compile_and_pin_version_with_resume_and_progress(self):
        for mode in ('with','without'):
            p=Path(__file__).resolve().parents[1]/'notebooks'/f'music_quality_5000_{mode}_demographics.ipynb'
            n=json.loads(p.read_text(encoding='utf-8'));codes=[''.join(c['source']) for c in n['cells'] if c['cell_type']=='code']
            for code in codes:compile(code,'quality-notebook','exec')
            self.assertIn('TARGET_USERS = 5000',codes[0]);self.assertIn("'v2.10.0'",codes[1])
            self.assertIn('MIN_COMPLETE_LISTENED_TRACKS = 20',codes[0])
            self.assertIn('rich=True',codes[1]);self.assertIn('upgrade_legacy=',codes[1])
            self.assertIn('quality_pipeline.prepare',codes[1]);self.assertIn('quality_pipeline.run',codes[2])
            self.assertIn('checkpoint_seconds=180',codes[2]);self.assertIn('progress_seconds=600',codes[2])
            self.assertIn('hours=10',codes[2]);self.assertIn('Restart Session',codes[1])

    def test_prepare_upgrades_v3_and_refuses_legacy_downgrade(self):
        cat=self.catalog();http,_=self.remote_rows(cat,[event(),event(1510000000),event(user=3)])
        history.scan_all(cat,http,lambda **kw:None,max_batches=1,buffer_bytes=1)
        with cat.transaction():cat.set('storage_layout',seg.STORAGE)
        marker=cp.snapshot(cat,self.base/'checkpoints');before=cat.get('shared_scan:scan_cursor')
        self.assertEqual(json.loads(marker.read_text())['format'],seg.FORMAT)
        out=self.space/'new-output'/'workspace'
        with mock.patch.object(qh,'validate_source',return_value={}):
            runner.prepare(out,out.parent/'checkpoints',self.base,target=5000)
        other=Catalog(out,min_free=0);self.addCleanup(other.close)
        self.assertEqual(other.get('shared_scan:scan_cursor'),before)
        self.assertEqual(other.get('plan'),cat.get('plan'))
        self.assertEqual(other.get('quality_target'),5000)
        with self.assertRaisesRegex(ValueError,'quality'):
            single_pass.prepare(out,out.parent/'checkpoints',self.base,bulk=True,partitioned=True)

    def rich_http(self,http):
        original=http.cached.side_effect
        def get(url,params=None,**kwargs):
            raw,source=original(url,params,**kwargs)
            raw.update(genres=[{'name':'rock','count':1}],tags=[{'name':'rock','count':1}])
            if '/artist/' in url:raw.update(country='GB',area={'name':'England'},gender='Male',**{'life-span':{'begin':'1980'}})
            return raw,source
        http.cached.side_effect=get

    def test_full_runner_stops_at_verified_target_without_advancing_event_cursor(self):
        cat=self.catalog();http,_=self.remote_rows(cat,[event()]);self.rich_http(http)
        target=BytesIO()
        with tarfile.open(fileobj=target,mode='w') as out:
            for index,rows in enumerate(([event(),event(1510000000)],[event(user=3),event(1510000000,user=3)])):
                blob,_=fixtures.tar_fixture(rows)
                with tarfile.open(fileobj=BytesIO(blob)) as z:
                    item=next(m for m in z if m.isfile());body=z.extractfile(item).read()
                entry=tarfile.TarInfo('full/'+str(index)+'.parquet');entry.size=len(body);out.addfile(entry,BytesIO(body))
        ranges,pinned=self.remote(target.getvalue());http.session=ranges.session
        with cat.transaction():
            plan=cat.get('plan');plan['sources']['listens']=pinned;cat.set('plan',plan)
        with mock.patch.object(qh,'validate_source',return_value={}):runner.install(cat,target=1)
        history.scan_all(cat,http,lambda **kw:None,max_members=1,buffer_bytes=1)
        self.assertFalse(cat.get('shared_scan:scan_done'));cursor=cat.get('shared_scan:scan_cursor');root=cat.root;cat.close()
        with mock.patch.object(single_pass,'MetadataHttp',return_value=http),mock.patch.object(runner,'pin',return_value=pinned):
            self.assertEqual(runner.run(root,self.base/'checkpoints'),0)
        other=Catalog(root,min_free=0);self.addCleanup(other.close)
        self.assertEqual(other.get('shared_scan:scan_cursor'),cursor)
        self.assertFalse(other.get('shared_scan:scan_done'))
        self.assertEqual(other.db.execute('SELECT COUNT(*) FROM quality_outputs WHERE accepted=1').fetchone()[0],1)
        self.assertEqual(other.db.execute('SELECT COUNT(*) FROM quality_users').fetchone()[0],1)
        output=other.db.execute('SELECT file FROM quality_outputs').fetchone()[0]
        result=qe.verify(other.root/output,other.get('lineage'),spec.make(),2)
        self.assertEqual(result['files']['recordings.jsonl']['rows'],2)  # Both love AND hate.

    def test_metadata_failure_resume_on_other_vm_keeps_history_and_feedback_once(self):
        cat,http,_=self.setup_cat();self.rich_http(http);user=runner.next_user(cat)
        with mock.patch.object(metadata,'enrich',side_effect=requests.Timeout('fixture metadata network loss')):
            with self.assertRaises(requests.Timeout):runner.process_user(cat,http,lambda **kw:None,user)
        self.assertEqual(cat.get('active_quality_user'),2)
        marker=cp.snapshot(cat,self.base/'checkpoints');out=self.space/'new-vm'/'workspace'
        seg.restore(marker,out,self.space,expected_policy=cat.get('plan')['policy'])
        other=Catalog(out,min_free=0);self.addCleanup(other.close);calls=http.session.get.call_count
        runner.process_user(other,http,lambda **kw:None,runner.next_user(other))
        row=other.db.execute('SELECT file FROM quality_outputs').fetchone();self.assertTrue(row)
        result=qe.verify(other.root/row[0],other.get('lineage'),spec.make(),2)
        self.assertEqual(result['retained_listens'],2);self.assertEqual(result['files']['feedback.jsonl']['rows'],2)
        self.assertEqual(http.session.get.call_count,calls)

    def test_quality_output_dependency_and_checksum_are_required_on_next_vm(self):
        cat,http,_=self.setup_cat();state,user=self.worker(cat)
        path,result=qe.archive(state,cat,user,spec.make(),lambda **kw:None);state.close();runner.finish_user(cat,user,path,result)
        first=cp.snapshot(cat,self.base/'checkpoints');out=self.space/'vm2'/'workspace'
        seg.restore(first,out,self.space,expected_policy=cat.get('plan')['policy'])
        other=Catalog(out,min_free=0);self.addCleanup(other.close);second=cp.snapshot(other,out.parent/'checkpoints')
        with self.assertRaises(seg.MissingInput):seg.restore(second,self.space/'bad'/'workspace',out.parent,expected_policy=cat.get('plan')['policy'])
        path.write_bytes(b'x'*path.stat().st_size)
        with self.assertRaises(seg.MissingInput):seg.restore(second,self.space/'corrupt'/'workspace',self.space,expected_policy=cat.get('plan')['policy'])

    def multi_source(self,cat,http):
        target=BytesIO()
        with tarfile.open(fileobj=target,mode='w') as out:
            for index,rows in enumerate(([event(),event(1510000000)],[event(1520000000),event(1530000000)])):
                blob,_=fixtures.tar_fixture(rows)
                with tarfile.open(fileobj=BytesIO(blob)) as z:
                    item=next(m for m in z if m.isfile());body=z.extractfile(item).read()
                entry=tarfile.TarInfo('full/'+str(index)+'.parquet');entry.size=len(body);out.addfile(entry,BytesIO(body))
        ranges,pinned=self.remote(target.getvalue());http.session=ranges.session
        with cat.transaction():
            plan=cat.get('plan');plan['sources']['listens']=pinned;cat.set('plan',plan)
        history.freeze_users(cat)
        return pinned

    def test_user_split_across_spark_members_closes_only_after_last_member(self):
        cat=self.catalog();http,_=self.remote_rows(cat,[event()]);self.multi_source(cat,http)
        with mock.patch.object(qh,'validate_source',return_value={}):runner.install(cat)
        qh.index_source(cat,http,lambda **kw:None)
        expected=cat.db.execute('SELECT * FROM quality_source_users WHERE numeric_id=2').fetchone()
        self.assertEqual(expected['observations'],4)
        history.scan_all(cat,http,lambda **kw:None,max_members=1,buffer_bytes=1);qh.index_parts(cat,http,lambda **kw:None)
        self.assertIsNone(runner.next_user(cat));self.assertEqual(cat.db.execute('SELECT status FROM quality_users').fetchone()[0],'observed')
        history.scan_all(cat,http,lambda **kw:None);qh.index_parts(cat,http,lambda **kw:None)
        user=runner.next_user(cat);self.assertEqual(user['observations'],4)
        state,_=self.worker(cat,user);self.assertEqual(state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0],4)

    def test_source_projection_interruption_replay_preserves_legacy_cursor_without_duplicate_counts(self):
        cat=self.catalog();http,_=self.remote_rows(cat,[event()]);self.multi_source(cat,http)
        with mock.patch.object(qh,'validate_source',return_value={}):runner.install(cat)
        history.scan_all(cat,http,lambda **kw:None,max_batches=1,buffer_bytes=1);cursor=cat.get('shared_scan:scan_cursor')
        with self.assertRaisesRegex(RuntimeError,'fixture stop'):
            qh.index_source(cat,http,mock.Mock(side_effect=RuntimeError('fixture stop')))
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM quality_source_users').fetchone()[0],0)
        qh.index_source(cat,http,lambda **kw:None);calls=http.session.get.call_count
        qh.index_source(cat,http,lambda **kw:None)
        self.assertEqual(http.session.get.call_count,calls)
        self.assertEqual(cat.db.execute('SELECT observations FROM quality_source_users').fetchone()[0],4)
        self.assertEqual(cat.get('shared_scan:scan_cursor'),cursor)

    def test_incomplete_recording_does_not_trigger_useless_artist_api_requests(self):
        cat,http,_=self.setup_cat();user=runner.next_user(cat)
        root=self.space/'fresh-worker';state=State(root,Budget(root,128*MIB,0));self.addCleanup(state.close)
        single_pass.cohorts.materialize_job(cat,runner.job_for(cat,user),state);qh.materialize(cat,user,state,lambda **kw:None)
        with state.transaction():state.set('quality_derivation_policy',spec.make())
        def incomplete(_http,_state,mid,*args,**kwargs):
            r=record(mid);r['genres']=[];return r
        with mock.patch.object(metadata,'recording',side_effect=incomplete),mock.patch.object(metadata,'artist',side_effect=AssertionError('No artist lookup for rejected recording')):
            self.assertTrue(metadata.enrich(state,http,wikidata=False))
        self.assertEqual(state.db.execute('SELECT COUNT(*) FROM artists').fetchone()[0],0)
        self.assertEqual(state.db.execute("SELECT COUNT(*) FROM recordings WHERE status='done'").fetchone()[0],2)
