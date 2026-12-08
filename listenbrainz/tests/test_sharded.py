"""Lossless migration, part/cursor atomicity, cohort isolation and worker resume."""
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
import sharded_pipeline as runner
import sharded_kaggle
from lb_etl import policy,scan,export
from lb_etl.io import Budget,MIB
from lb_etl.shards import Catalog,migrate_database,snapshot,restore_bundle,verify_bundle,encode
from lb_etl.state import State
from test_pipeline import Isolated,SONG1,SONG2,MSID,ARTIST,RELEASE,SOURCE,event,tar_fixture


class ShardedTests(Isolated):
    def setUp(self):
        super().setUp();self.extra=TemporaryDirectory(prefix='lb-sharded-test-');self.addCleanup(self.extra.cleanup)
        self.space=Path(self.extra.name)

    def source(self):
        p=policy.make_policy('interactions',include_hates=True)
        plan={'pipeline_version':'2.4.0','batch_size':scan.BATCH_SIZE,'policy':p,'sources':{'listens':SOURCE},'release_checks':10,'wikidata':False}
        with self.state.db:
            self.state.set('plan',plan);self.state.set('feedback_seed_done',True)
            self.state.db.execute('INSERT INTO users VALUES (?,?,?,?,?)',('done',2,'eligible',2,json.dumps({'user_id':'done','sources':[],'listenbrainz_numeric_id':2})))
            self.state.db.execute('INSERT INTO users VALUES (?,?,?,?,?)',('pending',1,'pending',None,None))
            for name,ident,score,mid in [('done','mbid:'+SONG1,1,SONG1),('done','-1:mbid:'+SONG2,-1,SONG2),('pending','mbid:'+SONG1,1,SONG1)]:
                raw=json.dumps({'score':score,'recording_mbid':mid,'recording_msid':MSID,'created':100,'source':{'url':'fixture-original','fetched_at_utc':'2026-01-01'},'track_metadata':{'preserve':'every original field'}},ensure_ascii=False)
                self.state.db.execute('INSERT INTO feedback VALUES (?,?,?,?,?,?,?)',(name,ident,mid,MSID,score,100,raw))
            self.state.set('feedback_cursor:pending',{'offset':1,'total':2,'sources':[{'url':'original-page'}]})
        return plan

    def migrate(self):
        self.source();dest=self.space/'catalog'
        report=migrate_database(self.root/'state.sqlite3',dest,source_marker={'id':'fixture-source'})
        cat=Catalog(dest,min_free=0);self.addCleanup(cat.close);return cat,report

    def test_migration_preserves_all_sql_values_and_pending_cursor_without_mutating_source(self):
        self.source();before=(self.root/'state.sqlite3').read_bytes();dest=self.space/'catalog'
        report=migrate_database(self.root/'state.sqlite3',dest,source_marker={'id':'fixture-source'})
        cat=Catalog(dest,min_free=0);self.addCleanup(cat.close)
        actual=[]
        for p in cat.db.execute('SELECT * FROM parts ORDER BY user_name,id'):actual.extend(cat.iter_part(dict(p)))
        expected=[list(r) for r in self.state.db.execute('SELECT * FROM feedback')]
        self.assertEqual(sorted(actual),sorted(expected))
        self.assertEqual((self.root/'state.sqlite3').read_bytes(),before)
        self.assertEqual(cat.get('feedback_cursor:pending'),self.state.get('feedback_cursor:pending'))
        self.assertEqual((report['source_feedback_rows'],report['target_feedback_rows']),(3,3))
        job=json.loads(cat.db.execute('SELECT data FROM jobs').fetchone()[0])
        self.assertEqual(job['users'],['done'])
        self.assertTrue(any(p['user_name']=='pending' for p in cat.db.execute('SELECT * FROM parts')))
        with self.assertRaises(FileExistsError):migrate_database(self.root/'state.sqlite3',dest)

    def test_job_materialization_replayed_twice_does_not_duplicate_feedback(self):
        cat,_=self.migrate();job=json.loads(cat.db.execute('SELECT data FROM jobs').fetchone()[0])
        root=self.space/'worker';s=State(root,Budget(root,128*MIB,0));self.addCleanup(s.close)
        runner.materialize_job(cat,job,s);runner.materialize_job(cat,job,s)
        self.assertEqual(s.db.execute('SELECT COUNT(*) FROM feedback').fetchone()[0],2)
        self.assertEqual(s.db.execute('SELECT name FROM users').fetchone()[0],'done')
        self.assertTrue(s.get('profiles_done'));self.assertTrue(s.get('feedback_seed_done'))
        self.assertFalse(s.get('scan_done',False));self.assertEqual(s.get('plan')['sources'],cat.get('plan')['sources'])

    def test_new_feedback_page_failure_restores_cursor_and_parts_on_second_vm(self):
        cat,_=self.migrate();http=mock.Mock()
        # Already committed original user page resumes offset=1, not combined=0.
        first={'feedback':[{'user_id':'pending','score':1,'created':101,'recording_mbid':SONG2,'recording_msid':MSID}],'total_count':2}
        def cached(url,params=None,**kwargs):
            if url.endswith('/stats/'):return {'user':{'name':'pending','id':3}},{'url':'fixture-id'}
            if params['score']==1:
                self.assertEqual(params['offset'],1);return first,{'url':'fixture-love'}
            raise requests.Timeout('network after love commit')
        http.cached.side_effect=cached
        with self.assertRaises(requests.Timeout):runner.collect_user(cat,http,lambda **kw:None)
        self.assertEqual(cat.get('feedback_cursor:pending')['offset'],2)
        store=self.space/'backups';packed=snapshot(cat,store)
        restored=self.space/'restored';restore_bundle(packed,restored,expected_policy=policy.make_policy('interactions',include_hates=True))
        next_cat=Catalog(restored,min_free=0);self.addCleanup(next_cat.close)
        def next_cached(url,params=None,**kwargs):
            if url.endswith('/stats/'):return {'user':{'name':'pending','id':3}},{'url':'fixture-id'}
            self.assertEqual(params['score'],-1);self.assertEqual(params['offset'],0)
            return {'feedback':[],'total_count':0},{'url':'fixture-hate'}
        fresh=mock.Mock();fresh.cached.side_effect=next_cached
        self.assertTrue(runner.collect_user(next_cat,fresh,lambda **kw:None))
        self.assertIsNone(next_cat.get('feedback_cursor:pending'))
        observed=[]
        for p in next_cat.db.execute("SELECT * FROM parts WHERE user_name='pending'"):observed.extend(next_cat.iter_part(dict(p)))
        self.assertEqual(len(observed),2);self.assertEqual(len({r[1] for r in observed}),2)

    def test_published_part_without_cursor_commit_is_inert_and_retry_is_idempotent(self):
        cat,_=self.migrate();row=['pending','-1:mbid:'+SONG2,SONG2,MSID,-1,102,'{"source":{"url":"fixture"}}']
        parts=cat.write_parts('pending',[row])
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM parts WHERE id=?',(parts[0]['id'],)).fetchone()[0],0)
        again=cat.write_parts('pending',[row]);self.assertEqual(parts,again)
        with cat.transaction():cat.register_parts(parts);cat.register_parts(again)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM parts WHERE id=?',(parts[0]['id'],)).fetchone()[0],1)

    def test_tampered_or_unsafe_bundle_never_restores_partial_workspace(self):
        cat,_=self.migrate();packed=snapshot(cat,self.space/'backups')
        bad=self.space/'bad.zip'
        with zipfile.ZipFile(packed) as src,zipfile.ZipFile(bad,'w') as z:
            for name in src.namelist():
                body=src.read(name)
                if name=='control.sqlite3':body=b'x'*len(body)
                z.writestr(name,body)
        out=self.space/'invalid'
        with self.assertRaises(ValueError):restore_bundle(bad,out)
        self.assertFalse(out.exists());verify_bundle(packed)
        with zipfile.ZipFile(packed) as src,zipfile.ZipFile(self.space/'unsafe.zip','w') as z:
            for name in src.namelist():z.writestr(name,src.read(name))
            z.writestr('../escaped','bad')
        with self.assertRaises(ValueError):restore_bundle(self.space/'unsafe.zip',out)
        self.assertFalse((self.space/'escaped').exists())

    def test_wrong_policy_does_not_discard_input_or_restart(self):
        cat,_=self.migrate();store=self.space/'backups';packed=snapshot(cat,store)
        with self.assertRaises(ValueError):restore_bundle(packed,self.space/'wrong',expected_policy=policy.make_policy('demographic',include_hates=True))
        self.assertTrue(packed.exists());self.assertFalse((self.space/'wrong').exists())
        with self.assertRaises(ValueError):sharded_kaggle.prepare(self.space/'missing',self.space/'empty-store',self.space/'no-input',first_run=False)

    def test_cached_inventory_prunes_other_users_without_changing_accepted_history(self):
        cat,_=self.migrate();body,_=tar_fixture([event(),event(1500000001),event(user=3)])
        http,pinned=self.remote(body)
        # inventory records are only valid within the same pinned source identity.
        with cat.transaction():
            plan=cat.get('plan');plan['sources']['listens']=pinned;cat.set('plan',plan)
        self.eligible()
        with self.state.db:
            self.state.set('plan',{'policy':policy.make_policy('interactions',include_hates=True)})
        self.assertTrue(scan.scan(self.state,http,pinned,inventory=runner.Inventory(cat,pinned)))
        self.assertEqual(self.state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0],2)
        root=self.space/'other-worker';s=State(root,Budget(root,128*MIB,0));self.addCleanup(s.close)
        with s.db:
            s.set('plan',{'policy':policy.make_policy('interactions',include_hates=True)})
            s.db.execute('INSERT INTO users VALUES (?,?,?,?,?)',('no-history',1,'eligible',999,json.dumps({'user_id':'no-history'})))
        forbidden=mock.Mock();forbidden.bytes.side_effect=AssertionError('Cached inventory should avoid all remote ranges for irrelevant members')
        self.assertTrue(scan.scan(s,forbidden,pinned,inventory=runner.Inventory(cat,pinned)))
        self.assertEqual(s.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0],0)
        self.assertTrue(s.get('scan_done'))

    def test_export_manifest_has_cohort_scope_and_portable_documentation(self):
        import test_pipeline as fixture
        fixture.ExportTests.fixture_dataset(self)
        with self.state.db:self.state.set('plan',{'policy':policy.make_policy('interactions',include_hates=True),'cohort':{'id':'job-fixture','users':['fixture-user']}})
        result=export.publish(self.state)
        self.assertFalse(result['global_collection_complete']);self.assertEqual(result['collection_kind'],'sealed-user-cohort')
        export.check_manifest(self.root/self.state.get('published_manifest'))

    def processor_fixture(self,cat):
        body,_=tar_fixture([event(1500000000+i*30*86400) for i in range(4)])
        http,pinned=self.remote(body)
        with cat.transaction():
            plan=cat.get('plan');plan['sources']['listens']=pinned;cat.set('plan',plan)
        def cached(url,params=None,**kwargs):
            if '/recording/' in url:
                mid=url.rsplit('/',1)[-1]
                return {'id':mid,'title':'Song A' if mid==SONG1 else 'Song B','length':200000,
                        'artist-credit':[{'name':'Fixture Artist','artist':{'id':ARTIST}}],
                        'genres':[{'name':'pop','count':1}],'tags':[{'name':'pop','count':1}],
                        'releases':[{'id':RELEASE,'title':'Fixture Album','date':'2020-01-01'}]}, {'url':'fixture-mb-recording'}
            if '/artist/' in url:
                return {'id':ARTIST,'name':'Fixture Artist','type':'Person','aliases':[],
                        'life-span':{},'genres':[],'tags':[]},{'url':'fixture-mb-artist'}
            raise AssertionError(url)
        http.cached=mock.Mock(side_effect=cached)
        http.prune_cache=mock.Mock()
        return http,pinned

    def test_full_cohort_history_metadata_export_and_second_run_have_no_duplicate_work(self):
        cat,_=self.migrate();http,pinned=self.processor_fixture(cat)
        with mock.patch.object(runner,'Http',return_value=http),mock.patch.object(runner,'pin',return_value=pinned):
            self.assertTrue(runner.process_job(cat,lambda **kw:None))
        job=cat.db.execute("SELECT * FROM jobs WHERE status='complete'").fetchone()
        self.assertIsNotNone(job);self.assertIsNone(cat.get('active_job'))
        archive=cat.root/job['completed_file']
        with zipfile.ZipFile(archive) as z:
            self.assertIsNone(z.testzip())
            m=json.loads(z.read('dataset/manifest.json'))
            self.assertEqual(m['users_qualified'],1)
            self.assertEqual(m['files']['listens.jsonl']['rows'],4)
            self.assertEqual(m['files']['hates.jsonl']['rows'],1)
            self.assertEqual(m['files']['listens-hated.jsonl']['rows'],0)
            self.assertFalse(m['global_collection_complete'])
            raw=self.space/'completed.sqlite3';raw.write_bytes(z.read('raw/state.sqlite3'))
            with closing(sqlite3.connect(raw)) as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM listens').fetchone()[0],4)
                self.assertEqual(db.execute('SELECT COUNT(DISTINCT event_key) FROM listens').fetchone()[0],4)
        with mock.patch.object(runner,'Http') as forbidden:
            self.assertFalse(runner.process_job(cat,lambda **kw:None));forbidden.assert_not_called()
        packed=snapshot(cat,self.space/'output');restored=self.space/'after-completion'
        restore_bundle(packed,restored)
        self.assertTrue((restored/job['completed_file']).exists())

    def test_mid_scan_vm_loss_restores_worker_cursor_and_deduplicates_history(self):
        cat,_=self.migrate();http,pinned=self.processor_fixture(cat)
        actual=scan.scan
        def partial(s,h,source,**kw):
            actual(s,h,source,max_batches=1,**kw)
            raise requests.Timeout('fixture shutdown after committed history batch')
        with mock.patch.object(runner,'Http',return_value=http),mock.patch.object(runner,'pin',return_value=pinned),mock.patch.object(runner.scan,'scan',side_effect=partial):
            with self.assertRaises(requests.Timeout):runner.process_job(cat,lambda **kw:None)
        active=cat.get('active_job');db=cat.root/'workers'/active/'state.sqlite3'
        packed=snapshot(cat,self.space/'backup',active_database=db)
        target=self.space/'next-session';restore_bundle(packed,target)
        next_cat=Catalog(target,min_free=0);self.addCleanup(next_cat.close)
        next_http,pinned=self.processor_fixture(next_cat)
        with mock.patch.object(runner,'Http',return_value=next_http),mock.patch.object(runner,'pin',return_value=pinned):
            self.assertTrue(runner.process_job(next_cat,lambda **kw:None))
        done=next_cat.db.execute("SELECT * FROM jobs WHERE status='complete'").fetchone()
        with zipfile.ZipFile(next_cat.root/done['completed_file']) as z:
            listens=[json.loads(s) for s in z.read('dataset/listens.jsonl').splitlines()]
            self.assertEqual(len(listens),4)
            self.assertEqual(len({r['listened_at'] for r in listens}),4)

    def test_archive_published_before_status_commit_is_recovered_without_recollection(self):
        cat,_=self.migrate();http,pinned=self.processor_fixture(cat)
        with mock.patch.object(runner,'Http',return_value=http),mock.patch.object(runner,'pin',return_value=pinned),mock.patch.object(runner,'mark_complete',side_effect=OSError('fixture crash after archive publication')):
            with self.assertRaises(OSError):runner.process_job(cat,lambda **kw:None)
        active=cat.get('active_job');self.assertTrue((cat.root/'completed'/(active+'.zip')).exists())
        packed=snapshot(cat,self.space/'backup',active_database=cat.root/'workers'/active/'state.sqlite3')
        target=self.space/'recovered';restore_bundle(packed,target)
        next_cat=Catalog(target,min_free=0);self.addCleanup(next_cat.close)
        with mock.patch.object(runner,'Http') as forbidden:
            self.assertTrue(runner.process_job(next_cat,lambda **kw:None));forbidden.assert_not_called()
        self.assertEqual(next_cat.db.execute("SELECT COUNT(*) FROM jobs WHERE status='complete'").fetchone()[0],1)

    def test_part_corruption_keeps_previous_checkpoint_and_refuses_new_publication(self):
        cat,_=self.migrate();store=self.space/'backup';good=snapshot(cat,store)
        p=cat.db.execute('SELECT file FROM parts LIMIT 1').fetchone()[0]
        (cat.root/p).write_bytes(b'corrupted')
        with self.assertRaisesRegex(ValueError,'Immutable'):
            snapshot(cat,store)
        verify_bundle(good)
        self.assertEqual(len(list(store.glob('sharded-checkpoint-*.zip'))),1)

    def test_job_sealing_is_idempotent_and_does_not_assign_pending_user(self):
        cat,_=self.migrate();before=[tuple(r) for r in cat.db.execute('SELECT * FROM assigned')]
        cat.seal_jobs();cat.seal_jobs()
        self.assertEqual([tuple(r) for r in cat.db.execute('SELECT * FROM assigned')],before)
        self.assertEqual(cat.db.execute("SELECT COUNT(*) FROM assigned WHERE name='pending'").fetchone()[0],0)

    def test_kaggle_recognizes_zip_and_expanded_checkpoint_and_notebooks_compile(self):
        cat,_=self.migrate();packed=snapshot(cat,self.space/'backups')
        self.assertTrue(sharded_kaggle.candidates(packed.parent))
        expanded=self.space/'expanded';expanded.mkdir()
        with zipfile.ZipFile(packed) as z:
            for name in z.namelist():
                path=expanded/name;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(z.read(name))
        self.assertEqual(sharded_kaggle.candidates(expanded)[0][1],'expanded')
        restored=self.space/'kaggle-vm'
        sharded_kaggle.prepare(restored,self.space/'output',expanded,first_run=False)
        with closing(sqlite3.connect(restored/'control.sqlite3')) as db:
            self.assertEqual(json.loads(db.execute("SELECT value FROM meta WHERE key='feedback_cursor:pending'").fetchone()[0])['offset'],1)
        root=Path(runner.__file__).parent/'notebooks'
        for mode in ('with','without'):
            n=json.loads((root/f'music_sharded_{mode}_demographics.ipynb').read_text(encoding='utf-8'))
            for c in n['cells']:
                if c['cell_type']=='code':compile(''.join(c['source']),'sharded-notebook','exec')

    def test_runner_users_stage_saves_advanced_state_and_no_completed_user_is_refetched(self):
        cat,_=self.migrate();http=mock.Mock()
        def cached(url,params=None,**kwargs):
            self.assertNotIn('/user/done/',url)
            if url.endswith('/stats/'):return {'user':{'name':'pending','id':3}},{'url':'fixture-id'}
            if params['score']==1:
                return {'feedback':[{'user_id':'pending','recording_mbid':SONG2,'recording_msid':MSID,'score':1,'created':101}],
                        'total_count':2},{'url':'fixture-page-2'}
            return {'feedback':[],'total_count':0},{'url':'fixture-hates'}
        http.cached.side_effect=cached
        store=self.space/'output'
        with mock.patch.object(runner,'Http',return_value=http):
            code=runner.run(cat.root,store,stage='users',hours=.1,max_new_users=1)
        self.assertEqual(code,0)
        summary=json.loads((store/'SHARDED_SESSION.json').read_text(encoding='utf-8'))
        self.assertEqual(summary['users_checked'],2)
        self.assertEqual(summary['new_users_this_session'],1)
        marker=json.loads((store/'LATEST_SHARDED.json').read_text(encoding='utf-8'))
        restored=self.space/'new-run';restore_bundle(store/marker['file'],restored)
        next_cat=Catalog(restored,min_free=0);self.addCleanup(next_cat.close)
        self.assertEqual(dict(next_cat.db.execute('SELECT status,COUNT(*) FROM users GROUP BY status')),{'eligible':2})
        with mock.patch.object(runner,'Http') as http_class:
            self.assertEqual(runner.run(restored,self.space/'output2',stage='users',hours=.1,max_new_users=1),0)
            http_class.return_value.cached.assert_not_called()

    def test_runner_process_stage_exports_and_checkpoints_completed_job(self):
        cat,_=self.migrate();http,pinned=self.processor_fixture(cat)
        with mock.patch.object(runner,'Http',return_value=http),mock.patch.object(runner,'pin',return_value=pinned):
            code=runner.run(cat.root,self.space/'output',stage='process',hours=.1,max_jobs=1)
        self.assertEqual(code,0)
        summary=json.loads((self.space/'output/SHARDED_SESSION.json').read_text(encoding='utf-8'))
        self.assertEqual(summary['jobs_complete'],1)
        self.assertFalse(summary['dataset_complete'])  # pending user still belongs to producer
        marker=json.loads((self.space/'output/LATEST_SHARDED.json').read_text(encoding='utf-8'))
        target=self.space/'worker-restore';restore_bundle(self.space/'output'/marker['file'],target)
        self.assertEqual(len(list((target/'completed').glob('job-*.zip'))),1)

    def test_immutable_budget_accounts_for_new_and_uncommitted_parts_without_tree_rescan(self):
        from lb_etl.io import regular_files
        cat,_=self.migrate()
        before=cat.budget.used()
        row=['pending','-1:mbid:'+SONG2,SONG2,MSID,-1,101,'{"source":{"fixture":true}}']
        parts=cat.write_parts('pending',[row])
        self.assertGreaterEqual(cat.budget.used(),before+parts[0]['bytes'])
        actual=sum(info.st_size for _,info in regular_files(cat.root))
        self.assertEqual(cat.budget.used(),actual)
        with cat.transaction():cat.register_parts(parts)
        self.assertEqual(cat.budget.used(),sum(info.st_size for _,info in regular_files(cat.root)))

    def test_stall_marker_tracks_committed_worker_scan_but_not_ui_heartbeats(self):
        cat,_=self.migrate();job=json.loads(cat.db.execute('SELECT data FROM jobs').fetchone()[0])
        with cat.transaction():cat.set('active_job',job['id'])
        root=cat.root/'workers'/job['id'];s=State(root,Budget(root,128*MIB,0));self.addCleanup(s.close)
        before=runner.committed_marker(cat);cat.progress(updated_display='heartbeat')
        self.assertEqual(before,runner.committed_marker(cat))
        with s.db:s.set('scan_cursor',{'tar_offset':123,'group':1,'batch':2})
        self.assertNotEqual(before,runner.committed_marker(cat))

    def test_interrupted_migration_resumes_owned_stage_without_rewriting_or_duplicating_parts(self):
        self.source();dest=self.space/'resume-migration';real=Catalog.write_parts;calls=[0]
        def fail_second(cat,*args,**kwargs):
            calls[0]+=1
            if calls[0]==2:raise KeyboardInterrupt('fixture migration interruption')
            return real(cat,*args,**kwargs)
        with mock.patch.object(Catalog,'write_parts',new=fail_second):
            with self.assertRaises(KeyboardInterrupt):migrate_database(self.root/'state.sqlite3',dest,source_marker={'id':'same-source'})
        stage=next(self.space.glob('.migrating-*'))
        originals={p.name:p.read_bytes() for p in (stage/'parts').glob('*.bin')}
        report=migrate_database(self.root/'state.sqlite3',dest,source_marker={'id':'same-source'},resume_stage=stage)
        self.assertEqual(report['source_feedback_rows'],3)
        self.assertEqual(report['target_feedback_rows'],3)
        for name,body in originals.items():self.assertEqual((dest/'parts'/name).read_bytes(),body)
        cat=Catalog(dest,min_free=0);self.addCleanup(cat.close)
        self.assertEqual(cat.db.execute('SELECT SUM(rows) FROM parts').fetchone()[0],3)

    def test_same_logical_part_accepts_different_valid_gzip_representation(self):
        cat,_=self.migrate();row=['pending','-1:mbid:'+SONG2,SONG2,MSID,-1,101,'{"source":{"fixture":true}}']
        p=cat.write_parts('pending',[row])[0];path=cat.root/p['file']
        body=gzip.decompress(path.read_bytes());path.write_bytes(gzip.compress(body,compresslevel=9,mtime=123))
        again=cat.write_parts('pending',[row])[0]
        self.assertEqual(p['id'],again['id'])
        self.assertNotEqual(p['sha256'],again['sha256'])
        self.assertEqual(list(cat.iter_part(again)),[row])
