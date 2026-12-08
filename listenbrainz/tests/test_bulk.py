"""Bulk imports, exact gap fallback and lossless resume; synthetic sources only."""
from contextlib import closing
from io import BytesIO
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import tarfile
from tempfile import TemporaryDirectory
from unittest import mock
import zipfile

import zstandard
import requests

import single_pass
import sharded_pipeline as cohorts
from lb_etl import bulk,policy,shared_history as history,single_checkpoint as cp,scan,export,metadata,profiles
from lb_etl.shards import Catalog,snapshot,restore_bundle
from lb_etl.io import Budget,MIB,sha
from lb_etl.state import State
from test_pipeline import Isolated,SOURCE,SONG1,SONG2,MSID,ARTIST,RELEASE,event,tar_fixture
import test_kaggle_v4 as v4


def packed(kind,rows,*,member=None):
    stream=BytesIO()
    name=member or ('fixture/lbdump/listens/2026/01/01/data.json' if kind=='feedback' else 'fixture/listens/0.listens')
    body=b''.join((json.dumps(r)+'\n').encode() for r in rows)
    with tarfile.open(fileobj=stream,mode='w') as archive:
        item=tarfile.TarInfo(name);item.size=len(body);archive.addfile(item,BytesIO(body))
    return zstandard.ZstdCompressor().compress(stream.getvalue())


class BulkTests(Isolated):
    configure=v4.LoveHatePolicyTests.configure
    dataset=v4.LoveHatePolicyTests.dataset
    result=v4.LoveHatePolicyTests.result
    def setUp(self):
        super().setUp();self.extra=TemporaryDirectory(prefix='lb-bulk-test-');self.addCleanup(self.extra.cleanup)
        # Windows CI can return an 8.3 TEMP alias; checkpoint paths are resolved.
        self.space=Path(self.extra.name).resolve();self.base=self.space/'output';self.base.mkdir()
    def catalog(self):
        cat=Catalog(self.base/'workspace',min_free=0);self.addCleanup(cat.close)
        with cat.transaction():
            cat.set('plan',{'pipeline_version':'2.6.0','batch_size':scan.BATCH_SIZE,'policy':policy.make_policy('interactions',include_hates=True),
                'sources':{'listens':SOURCE,'feedback':{'url':'https://offline-test.invalid/feedback-20260102-000001.tar.zst','bytes':100}},'release_checks':10})
            cat.set('lineage','bulk-fixture-lineage')
            cat.set('bulk_first_enabled',True)
            cat.db.execute('INSERT INTO users VALUES (?,?,?,?,?)',('done',1,'eligible',2,json.dumps({'user_id':'done','sources':[]})))
            cat.db.execute('INSERT INTO users VALUES (?,?,?,?,?)',('fresh',1,'pending',None,None))
            cat.db.execute("INSERT INTO bulk_targets VALUES ('fresh')")
        parts=cat.write_parts('done',[['done','mbid:'+SONG1,SONG1,MSID,1,100,json.dumps({'source':{'url':'old-api'},'recording_mbid':SONG1})]])
        with cat.transaction():cat.register_parts(parts)
        cat.seal_jobs();history.enable(cat)
        return cat
    def install(self,cat,kind,rows,*,member=None):
        body=packed(kind,rows,member=member);http,source=self.remote(body);ident=sha((kind+sha(body)).encode())
        with cat.transaction():cat.db.execute('INSERT INTO bulk_sources(id,kind,source,expected_sha256) VALUES (?,?,?,?)',(ident,kind,json.dumps(source),sha(body)))
        bulk.download(cat,http,ident,lambda **kw:None)
        return ident,http,source
    def fb(self,score=1,*,missing=False,at=100):
        return {'user_name':'fresh','feedback':score,'created':at,'recording_msid':'None' if missing else MSID,
                **({} if missing else {'recording_mbid':SONG1 if score==1 else SONG2})}
    def ready(self,cat,feedback_id,identity_ids=()):
        with cat.transaction():
            cat.set('bulk_plan',{'version':bulk.VERSION,'sources':[feedback_id,*identity_ids],'feedback_source':feedback_id,'identity_sources':list(identity_ids)})
            cat.set('bulk_sources_ready',True);cat.set('bulk_first_enabled',True)
    def new_state(self,cat,job):
        root=cat.root/'workers'/job['id'];s=State(root,Budget(root,256*MIB,0));self.addCleanup(s.close)
        cohorts.materialize_job(cat,job,s);bulk.materialize(cat,job,s);return s
    def test_dump_user_and_both_feedback_scores_need_no_user_api_when_complete(self):
        cat=self.catalog();before=[tuple(r) for r in cat.db.execute('SELECT * FROM parts')]
        fid,_,_=self.install(cat,'feedback',[self.fb(),self.fb(-1)]);bulk.import_feedback(cat,fid,lambda **kw:None)
        iid,_,_=self.install(cat,'identity',[{'user_name':'fresh','user_id':3,'timestamp':200}]);bulk.import_identities(cat,iid,lambda **kw:None)
        self.ready(cat,fid,[iid]);http=mock.Mock();http.cached.side_effect=AssertionError('No user API needed')
        cohorts.collect_user(cat,http,lambda **kw:None,**bulk.user_options(cat,'fresh'))
        self.assertEqual(cat.db.execute("SELECT numeric_id,status FROM users WHERE name='fresh'").fetchone()[:],(3,'eligible'))
        self.assertEqual([tuple(r) for r in cat.db.execute('SELECT * FROM parts')],before)
        cat.seal_jobs(max_users=1);job=json.loads(cat.db.execute("SELECT data FROM jobs WHERE id=(SELECT job_id FROM assigned WHERE name='fresh')").fetchone()[0])
        s=self.new_state(cat,job);bulk.materialize(cat,job,s)
        self.assertEqual(s.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0],2)
        self.assertEqual({r[0] for r in s.db.execute('SELECT score FROM feedback')},{1,-1})
        self.assertEqual(s.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0],0)  # Identity dump does not supply history.
    def test_missing_numeric_identity_calls_identity_api_only(self):
        cat=self.catalog();fid,_,_=self.install(cat,'feedback',[self.fb()]);bulk.import_feedback(cat,fid,lambda **kw:None);self.ready(cat,fid)
        http=mock.Mock();http.cached.return_value=({'user':{'id':3,'name':'fresh'}},{'url':'identity-api'})
        cohorts.collect_user(cat,http,lambda **kw:None,**bulk.user_options(cat,'fresh'))
        self.assertEqual(http.cached.call_count,1);self.assertIn('/stats/',http.cached.call_args.args[0])
    def test_unidentified_dump_feedback_uses_skinny_api_and_preserves_raw_dump(self):
        cat=self.catalog();fid,_,_=self.install(cat,'feedback',[self.fb(missing=True)]);bulk.import_feedback(cat,fid,lambda **kw:None);self.ready(cat,fid)
        http=mock.Mock()
        def cached(url,params=None,**kw):
            if '/stats/' in url:return {'user':{'id':3,'name':'fresh'}},{'url':'identity-api'}
            self.assertEqual(params['metadata'],'false')
            return {'user_name':'fresh','total_count':1,'feedback':[{'user_id':'fresh','score':1,'created':100,'recording_mbid':SONG1}]},{'url':'api-gap'}
        http.cached.side_effect=cached
        cohorts.collect_user(cat,http,lambda **kw:None,**bulk.user_options(cat,'fresh'))
        self.assertEqual(cat.db.execute('SELECT SUM(rows) FROM bulk_feedback_parts').fetchone()[0],1)
        self.assertEqual(cat.db.execute("SELECT SUM(rows) FROM parts WHERE user_name='fresh'").fetchone()[0],1)
    def test_feedback_cursor_and_counts_restore_between_chunks_without_duplicates(self):
        cat=self.catalog();fid,_,_=self.install(cat,'feedback',[self.fb(at=i) for i in range(5)])
        self.assertFalse(bulk.import_feedback(cat,fid,lambda **kw:None,batch_rows=2,max_batches=1))
        marker=cp.snapshot(cat,self.base/'checkpoints');target=self.space/'next'/'workspace'
        cp.restore(marker,target,expected_policy=cat.get('plan')['policy'])
        other=Catalog(target,min_free=0);self.addCleanup(other.close)
        self.assertTrue(bulk.import_feedback(other,fid,lambda **kw:None,batch_rows=2))
        self.assertTrue(bulk.import_feedback(other,fid,lambda **kw:None,batch_rows=2))
        self.assertEqual(other.db.execute('SELECT SUM(rows) FROM bulk_feedback_parts').fetchone()[0],5)
        self.assertEqual(other.db.execute("SELECT rows FROM bulk_feedback_users WHERE name='fresh'").fetchone()[0],5)
    def test_history_namespace_prevents_bulk_widening_an_already_frozen_universe(self):
        cat=self.catalog()
        with cat.transaction():cat.set('history_universe_sha256','already-frozen')
        http=mock.Mock();http.bytes.side_effect=AssertionError('No new source discovery')
        plan=bulk.initialize(cat,http,lambda **kw:None)
        self.assertEqual(plan['skipped'],'history_user_universe_already_frozen')
    def test_pending_legacy_api_cursor_is_excluded_from_bulk_targets(self):
        cat=self.catalog()
        with cat.transaction():
            cat.db.execute('DELETE FROM bulk_targets');cat.set('feedback_cursor:all:fresh',{'offset':100,'total':200,'sources':[]})
        before=cat.get('feedback_cursor:all:fresh');plan=bulk.initialize(cat,mock.Mock(),lambda **kw:None)
        self.assertEqual(plan['skipped'],'no_new_bulk_targets');self.assertEqual(cat.get('feedback_cursor:all:fresh'),before)
    def test_conflicting_identity_pairs_fall_back_instead_of_assigning_a_guess(self):
        cat=self.catalog();fid,_,_=self.install(cat,'feedback',[self.fb()]);bulk.import_feedback(cat,fid,lambda **kw:None)
        iid,_,_=self.install(cat,'identity',[{'user_name':'fresh','user_id':3},{'user_name':'fresh','user_id':99}])
        bulk.import_identities(cat,iid,lambda **kw:None,batch_rows=1);self.ready(cat,fid,[iid])
        self.assertIsNone(bulk.user_options(cat,'fresh')['identity'])
    def test_orphan_feedback_file_replays_without_duplicate_part_or_stats(self):
        cat=self.catalog();fid,_,_=self.install(cat,'feedback',[self.fb()])
        original=cat.transaction
        def fail(*args,**kw):raise OSError('fixture power loss before part transaction')
        with mock.patch.object(cat,'transaction',side_effect=fail):
            with self.assertRaises(OSError):bulk.import_feedback(cat,fid,lambda **kw:None)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM bulk_feedback_parts').fetchone()[0],0)
        files=list((cat.root/'bulk-feedback').glob('*.parquet'));self.assertEqual(len(files),1)
        bulk.import_feedback(cat,fid,lambda **kw:None)
        self.assertEqual(list((cat.root/'bulk-feedback').glob('*.parquet')),files)
        self.assertEqual(cat.db.execute('SELECT SUM(rows) FROM bulk_feedback_parts').fetchone()[0],1)
    def test_recommendation_ratings_are_not_recording_love_hate(self):
        cat=self.catalog();fid,_,_=self.install(cat,'feedback',[{'user_name':'fresh','feedback':'love','recording_mbid':SONG1,'created':100}],member='fixture/lbdump/recommendations/2026/data.json')
        with self.assertRaisesRegex(ValueError,'No expected'):bulk.import_feedback(cat,fid,lambda **kw:None)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM bulk_feedback_parts').fetchone()[0],0)
    def test_corrupt_source_checksum_cannot_import_rows(self):
        cat=self.catalog();body=packed('feedback',[self.fb()]);http,source=self.remote(body)
        with cat.transaction():cat.db.execute('INSERT INTO bulk_sources(id,kind,source,expected_sha256) VALUES (?,?,?,?)',('bad','feedback',json.dumps(source),'0'*64))
        with self.assertRaisesRegex(ValueError,'checksum'):bulk.download(cat,http,'bad',lambda **kw:None)
        with self.assertRaisesRegex(ValueError,'unverified'):bulk.import_feedback(cat,'bad',lambda **kw:None)
    def test_retained_snapshots_protect_source_chunks_until_safe_cleanup(self):
        cat=self.catalog();fid,_,_=self.install(cat,'feedback',[self.fb()]);store=self.base/'checkpoints'
        old=cp.snapshot(cat,store);bulk.import_feedback(cat,fid,lambda **kw:None)
        cp.snapshot(cat,store);bulk.garbage_collect_sources(cat,store)
        files=list((cat.root/'bulk-sources').glob('*.bin'));self.assertTrue(files)
        cp.snapshot(cat,store);bulk.garbage_collect_sources(cat,store)
        self.assertFalse(old.exists());self.assertFalse(list((cat.root/'bulk-sources').glob('*.bin')))
        marker=store/json.loads((store/'LATEST_SINGLE_PASS.json').read_text())['manifest'].split('checkpoints/',1)[-1]
        target=self.space/'after-gc'/'workspace';cp.restore(marker,target,expected_policy=cat.get('plan')['policy'])
        other=Catalog(target,min_free=0);self.addCleanup(other.close)
        self.assertEqual(other.db.execute('SELECT SUM(rows) FROM bulk_feedback_parts').fetchone()[0],1)
    def gap_state(self):
        self.configure();self.eligible()
        with self.state.transaction():
            self.state.db.execute('INSERT INTO feedback VALUES (?,?,?,?,?,?,?)',('fixture-user','-1:msid:'+MSID,None,MSID,-1,100,json.dumps({'source':{'url':'bulk-original'},'score':-1,'created':100})))
        return self.state
    def test_missing_hate_mbid_is_filled_without_changing_label_time_or_source(self):
        s=self.gap_state();http=mock.Mock();http.cached.return_value=({'feedback':[{'user_id':'fixture-user','recording_msid':MSID,'recording_mbid':SONG2,'score':-1}]},{'url':'exact-api'})
        bulk.fill_feedback_mapping_gaps(s,http);bulk.fill_feedback_mapping_gaps(s,http)
        row=s.db.execute('SELECT * FROM feedback').fetchone();data=json.loads(row['data'])
        self.assertEqual((row['recording_mbid'],row['score'],row['created']),(SONG2,-1,100))
        self.assertEqual(data['source']['url'],'bulk-original');self.assertEqual(http.cached.call_count,1)
    def test_rich_metadata_page_is_used_only_after_exact_msid_lookup_still_missing(self):
        s=self.gap_state();http=mock.Mock()
        http.cached.side_effect=[({'feedback':[{'user_id':'fixture-user','recording_msid':MSID,'recording_mbid':None,'score':-1}]},{'url':'exact'}),
            ({'feedback':[{'user_id':'fixture-user','recording_msid':MSID,'recording_mbid':SONG2,'score':-1}],'total_count':1,'user_name':'fixture-user'},{'url':'rich'})]
        bulk.fill_feedback_mapping_gaps(s,http)
        self.assertEqual(s.db.execute('SELECT recording_mbid FROM feedback').fetchone()[0],SONG2)
        self.assertEqual(http.cached.call_count,2);self.assertEqual(http.cached.call_args.args[1]['metadata'],'true')
    def test_wrong_user_mapping_response_cannot_mutate_feedback(self):
        s=self.gap_state();http=mock.Mock();http.cached.return_value=({'feedback':[{'user_id':'other','recording_msid':MSID,'recording_mbid':SONG2}]},{'url':'bad'})
        with self.assertRaisesRegex(ValueError,'owner mismatch'):bulk.fill_feedback_mapping_gaps(s,http)
        self.assertIsNone(s.db.execute('SELECT recording_mbid FROM feedback').fetchone()[0])
    def test_hate_with_missing_artist_is_audit_only_not_verified_dataset(self):
        self.dataset();other='88888888-8888-4888-8888-888888888888'
        with self.state.transaction():
            row=self.state.db.execute('SELECT data FROM recordings WHERE mbid=?',(SONG2,)).fetchone();data=json.loads(row[0]);data['artist_mbids']=[other]
            self.state.db.execute('UPDATE recordings SET data=? WHERE mbid=?',(json.dumps(data),SONG2))
        _,tables=self.result();self.assertEqual(tables['hates'],[]);self.assertEqual(len(tables['hate-audit']),1)

    def test_chunk_download_resumes_on_second_vm_without_redownloading_committed_bytes(self):
        cat=self.catalog();body=os.urandom(4*MIB+1024);http,source=self.remote(body);ident='fixture-large'
        with cat.transaction():cat.db.execute('INSERT INTO bulk_sources(id,kind,source,expected_sha256) VALUES (?,?,?,?)',(ident,'identity',json.dumps(source),sha(body)))
        real=bulk.range_bytes;calls=[0]
        def fail_second(*a,**kw):
            calls[0]+=1
            if calls[0]==2:raise requests.ConnectionError('fixture network lost')
            return real(*a,**kw)
        with mock.patch.object(bulk,'range_bytes',side_effect=fail_second):
            with self.assertRaises(requests.ConnectionError):bulk.download(cat,http,ident,lambda **kw:None)
        self.assertEqual(cat.db.execute('SELECT downloaded FROM bulk_sources WHERE id=?',(ident,)).fetchone()[0],4*MIB)
        marker=cp.snapshot(cat,self.base/'checkpoints');target=self.space/'download-next-vm'/'workspace';cp.restore(marker,target,expected_policy=cat.get('plan')['policy'])
        other=Catalog(target,min_free=0);self.addCleanup(other.close);next_http,_=self.remote(body)
        with mock.patch.object(bulk,'range_bytes',wraps=real) as ranges:bulk.download(other,next_http,ident,lambda **kw:None)
        self.assertEqual(ranges.call_count,1);self.assertEqual(ranges.call_args.args[2],4*MIB)
        self.assertEqual(other.db.execute('SELECT verified FROM bulk_sources WHERE id=?',(ident,)).fetchone()[0],1)

    def test_planner_preserves_partial_cursor_and_uses_only_bounded_public_sources(self):
        cat=self.catalog()
        with cat.transaction():
            cat.db.execute('DELETE FROM bulk_targets');cat.set('feedback_cursor:all:fresh',{'offset':1,'total':2,'sources':[]})
            cat.db.execute("INSERT INTO users(name) VALUES ('second')")
        folder='https://ftp.musicbrainz.org/pub/musicbrainz/listenbrainz/incremental/listenbrainz-dump-7-20260101-000002-incremental/'
        url=folder+'listenbrainz-listens-dump-7-20260101-000002-incremental.tar.zst'
        with mock.patch.object(bulk,'links',side_effect=[[folder],[url]]),mock.patch.object(bulk,'pin',return_value={'url':url,'bytes':8*MIB,'etag':'fixture'}),mock.patch.object(bulk,'checksum',return_value='f'*64):
            plan=bulk.initialize(cat,mock.Mock(),lambda **kw:None)
        self.assertEqual([r[0] for r in cat.db.execute('SELECT name FROM bulk_targets')],['second'])
        self.assertEqual(cat.get('feedback_cursor:all:fresh')['offset'],1);self.assertEqual(len(plan['identity_sources']),1)

    def test_bulk_runner_exports_love_hate_with_recording_and_all_artist_joins(self):
        cat=self.catalog();fid,_,_=self.install(cat,'feedback',[self.fb(),self.fb(-1)]);bulk.import_feedback(cat,fid,lambda **kw:None)
        iid,_,_=self.install(cat,'identity',[{'user_name':'fresh','user_id':3,'timestamp':999}]);bulk.import_identities(cat,iid,lambda **kw:None);self.ready(cat,fid,[iid])
        rows=[event(1500000000,user=2),event(1510000000,user=2),event(1500000000,user=3),event(1510000000,user=3)]
        body,_=tar_fixture(rows);http,pinned=self.remote(body)
        with cat.transaction():plan=cat.get('plan');plan['sources']['listens']=pinned;cat.set('plan',plan)
        def cached(url,params=None,**kw):
            if '/recording/' in url:
                mid=url.rsplit('/',1)[-1]
                return {'id':mid,'title':'Song A' if mid==SONG1 else 'Song B','length':200000,
                    'artist-credit':[{'name':'Fixture Artist','artist':{'id':ARTIST}}],'releases':[]},{'url':'mb-recording'}
            if '/artist/' in url:return {'id':ARTIST,'name':'Fixture Artist','type':'Person','life-span':{}},{'url':'mb-artist'}
            raise AssertionError('No API identity or feedback should be needed: '+url)
        http.cached=mock.Mock(side_effect=cached);http.prune_cache=mock.Mock();root=cat.root;cat.close()
        with mock.patch.object(single_pass,'MetadataHttp',return_value=http),mock.patch.object(single_pass,'pin',return_value=pinned):
            self.assertEqual(single_pass.run(root,self.base/'checkpoints',bulk=True,checkpoint_seconds=99999,progress_seconds=99999),0)
        count=http.session.get.call_count
        with mock.patch.object(single_pass,'MetadataHttp',return_value=http),mock.patch.object(single_pass,'pin',side_effect=AssertionError('No repeated history scan')):
            self.assertEqual(single_pass.run(root,self.base/'checkpoints',bulk=True,checkpoint_seconds=99999,progress_seconds=99999),0)
        self.assertEqual(http.session.get.call_count,count)
        final=Catalog(root,min_free=0);self.addCleanup(final.close);negatives=0
        for row in final.db.execute("SELECT completed_file FROM jobs WHERE status='complete'"):
            with zipfile.ZipFile(root/row[0]) as z:
                recordings={r['recording_mbid']:r for line in z.read('dataset/recordings.jsonl').splitlines() if (r:=json.loads(line))}
                artists={r['artist_mbid']:r for line in z.read('dataset/artists.jsonl').splitlines() if (r:=json.loads(line))}
                for line in z.read('dataset/hates.jsonl').splitlines():
                    hate=json.loads(line);record=recordings[hate['recording_mbid']]
                    self.assertTrue(record['title']);self.assertTrue(record['artist_mbids'])
                    self.assertTrue(all(artists[mid]['name'] for mid in record['artist_mbids']));negatives+=1
        self.assertEqual(negatives,1)
        self.assertTrue(json.loads((self.base/'checkpoints/SINGLE_PASS_SESSION.json').read_text())['dataset_complete'])

    def test_legacy_snapshot_cannot_silently_omit_single_pass_bulk_files(self):
        cat=self.catalog()
        with self.assertRaisesRegex(ValueError,'directory checkpoint'):snapshot(cat,self.space/'wrong-store')

    def test_whole_output_zip_restores_when_kaggle_does_not_auto_extract(self):
        cat=self.catalog();fid,_,_=self.install(cat,'feedback',[self.fb(),self.fb(-1)]);bulk.import_feedback(cat,fid,lambda **kw:None)
        marker=cp.snapshot(cat,self.base/'checkpoints');m=json.loads(marker.read_text());inputs=self.space/'input';inputs.mkdir()
        archive=inputs/'single-pass-output-fixture.zip';prefix='music-bulk-without-demographics/'
        with zipfile.ZipFile(archive,'w') as z:
            for name in m['files']:z.write(self.base/name,arcname=prefix+name)
            z.write(marker,arcname=prefix+marker.relative_to(self.base).as_posix())
        target=self.space/'vm-zip'/'workspace'
        summary=single_pass.prepare(target,target.parent/'checkpoints',inputs,bulk=True)
        self.assertEqual(summary['users_checked'],1);self.assertEqual(summary['bulk_feedback_observations'],2)
        with self.assertRaisesRegex(ValueError,'bulk Kaggle notebook'):single_pass.prepare(target,target.parent/'checkpoints',inputs,bulk=False)

    def test_new_bulk_notebooks_compile_and_enable_bulk_in_prepare_and_run(self):
        folder=Path(__file__).resolve().parents[1]/'notebooks'
        for name in ('with','without'):
            data=json.loads((folder/f'music_bulk_{name}_demographics.ipynb').read_text(encoding='utf-8'))
            cells=[''.join(c['source']) for c in data['cells'] if c['cell_type']=='code']
            for text in cells:compile(text,'notebook','exec')
            self.assertIn('FIRST_RUN = False',cells[0]);self.assertIn('bulk=True',cells[1]);self.assertIn('bulk=True',cells[2])
            self.assertIn('/kaggle/working/music-bulk-',cells[1])
