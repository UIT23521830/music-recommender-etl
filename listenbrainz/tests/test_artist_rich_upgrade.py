"""Offline acceptance boundaries, dump identity, cache and checkpoint recovery."""
from collections import Counter
from contextlib import closing
from io import BytesIO
import hashlib
import json
import lzma
from pathlib import Path
import sqlite3
import tarfile
from tempfile import TemporaryDirectory
from unittest import TestCase, mock
import uuid
import requests

import quality_pipeline as runner
from lb_etl import artist_bulk as ab, artist_dump as ad, wikidata_batch as wd
from lb_etl import quality_spec as spec, quality_export as qe, quality_history as qh
from lb_etl import single_checkpoint as cp, segmented as seg, metadata
from lb_etl.io import MIB, UnexpectedResponse
from lb_etl.shards import Catalog, digest
from test_pipeline import Isolated, event, SONG1, ARTIST, MSID
import test_quality as qfixtures
from test_quality import record, artist


def dump_bytes(rows):
    stream=BytesIO()
    body=b''.join(json.dumps(r).encode()+b'\n' for r in rows)
    with tarfile.open(fileobj=stream,mode='w') as archive:
        member=tarfile.TarInfo('mbdump/artist');member.size=len(body)
        archive.addfile(member,BytesIO(body))
    return lzma.compress(stream.getvalue())


def raw_artist(mid=ARTIST):
    return {'id':mid,'name':'Fixture Artist','type':'Person','country':'GB','area':{'name':'England'},
            'gender':'Male','life-span':{'begin':'1980'},'aliases':[],
            'genres':[{'name':'rock','count':1}],'tags':[{'name':'rock','count':1}]}


def claim(value):
    return {'rank':'normal','mainsnak':{'snaktype':'value','datavalue':{'value':value}}}


class ArtistBulkTests(TestCase):
    def setUp(self):
        temp=TemporaryDirectory();self.addCleanup(temp.cleanup);self.root=Path(temp.name)

    def test_verified_dump_exact_identity_and_partial_dates(self):
        data=dump_bytes([raw_artist()]);source={'sha256':hashlib.sha256(data).hexdigest()}
        p=self.root/'chunk';p.write_bytes(data);target=self.root/'index.sqlite3'
        self.assertEqual(ab.build_index([p],target,source),1)
        with ad.ArtistDumpIndex(target) as index:
            rows=index.lookup_many([ARTIST,'not-an-mbid'])
            value,qids=ad.normalize_dump_artist(ARTIST,rows[ARTIST],index.source)
            self.assertEqual(value['birth_date'],'1980');self.assertEqual(qids,[])
            self.assertEqual(spec.artist_missing(value,spec.make()),[])
            self.assertEqual(index.lookup_many(['88888888-8888-4888-8888-888888888888']),{})
        with self.assertRaisesRegex(ValueError,'identity'):
            ad.normalize_dump_artist('88888888-8888-4888-8888-888888888888',raw_artist(),source)

    def test_corrupt_dump_cannot_publish_index(self):
        p=self.root/'chunk';p.write_bytes(dump_bytes([raw_artist()]))
        target=self.root/'index.sqlite3'
        with self.assertRaisesRegex(ValueError,'SHA256'):
            ab.build_index([p],target,{'sha256':'0'*64})
        self.assertFalse(target.exists())

    def test_interrupted_index_rebuild_keeps_exactly_one_artist(self):
        data=dump_bytes([raw_artist()]);p=self.root/'chunk';p.write_bytes(data)
        source={'sha256':hashlib.sha256(data).hexdigest()};target=self.root/'index.sqlite3'
        with self.assertRaises(KeyboardInterrupt):
            ab.build_index([p],target,source,tick=mock.Mock(side_effect=KeyboardInterrupt))
        self.assertFalse(target.exists())
        ab.build_index([p],target,source)
        with closing(sqlite3.connect(target)) as db:self.assertEqual(db.execute('SELECT COUNT(*) FROM artists').fetchone()[0],1)

    def test_download_asset_reused_and_missing_chunk_is_not_silently_reset(self):
        data=dump_bytes([raw_artist()]);sha=hashlib.sha256(data).hexdigest()
        cat=Catalog(self.root/'cat',min_free=0);self.addCleanup(cat.close)
        source={'url':'https://fixture.invalid/artist.tar.xz','bytes':len(data),'etag':'fixture'}
        with mock.patch.object(ab,'DUMP_SHA256',sha),mock.patch.object(ab,'pin',return_value=source),\
             mock.patch.object(ab,'range_bytes',return_value=data) as transfer:
            path=ab.ensure_index(cat,None,lambda:None)
            self.assertTrue(path.is_file());self.assertEqual(transfer.call_count,1)
            del cat._quality_artist_index
            self.assertEqual(ab.ensure_index(cat,None,lambda:None),path)
            self.assertEqual(transfer.call_count,1)
            with cat.transaction():cat.db.execute('DELETE FROM quality_assets WHERE file=?',(ab.INDEX_FILE,))
            del cat._quality_artist_index
            self.assertEqual(ab.ensure_index(cat,None,lambda:None),path)
            self.assertEqual(transfer.call_count,1)
            refs=cp.references(cat.db)
            self.assertIn(ab.INDEX_FILE,refs)
            self.assertTrue(any(p.startswith('artist-dump/chunks/') for p in refs))

    def test_wikidata_batch_limits_backlink_and_cache_resume(self):
        entries=[]
        for i in range(51):
            mid=str(uuid.UUID(int=i+1,version=4));value,_=ad.normalize_dump_artist(mid,raw_artist(mid),{})
            value['birth_date']=None
            entries.append((value,['Q'+str(i+1)]))
        def fetch(http,qids,**kw):
            entities={}
            for q in qids:
                i=int(q[1:])-1;mid=entries[i][0]['artist_mbid']
                entities[q]={'id':q,'claims':{'P434':[claim(mid if i else 'wrong')],
                    'P569':[claim({'time':'+1985-00-00T00:00:00Z','precision':9,'calendarmodel':'http://www.wikidata.org/entity/Q1985727'})]}}
            return entities,{'sha256':'fixture-source'}
        cache=self.root/'wd.sqlite3'
        with mock.patch.object(wd,'_fetch_wbgetentities',side_effect=fetch) as get:
            stats=wd.enrich_artists_batch(None,entries,cache_path=cache)
            self.assertEqual([len(c.args[1]) for c in get.call_args_list],[50,1])
            self.assertEqual(stats['wd_rejected_p434'],1)
            self.assertIsNone(entries[0][0]['birth_date'])
            self.assertEqual(entries[1][0]['birth_date'],'1985')
            for value,_ in entries:value['birth_date']=None
            wd.enrich_artists_batch(None,entries,cache_path=cache)
            self.assertEqual(get.call_count,2)

    def test_missing_entity_schema_and_503_are_not_cached_as_complete(self):
        http=mock.Mock();http.bytes.return_value=(b'{"error":{"code":"maxlag"}}',{})
        with self.assertRaises(UnexpectedResponse):wd._fetch_wbgetentities(http,['Q1'],props='claims')
        value,_=ad.normalize_dump_artist(ARTIST,raw_artist(),{});value['birth_date']=None
        with mock.patch.object(wd,'_fetch_wbgetentities',return_value=({},{})):
            with self.assertRaises(UnexpectedResponse):wd.enrich_artists_batch(None,[(value,['Q1'])],cache_path=self.root/'bad.sqlite3')
        with closing(sqlite3.connect(self.root/'bad.sqlite3')) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM wd_entities').fetchone()[0],0)

    def test_empty_aliases_do_not_trigger_unnecessary_wikidata_request(self):
        value,_=ad.normalize_dump_artist(ARTIST,raw_artist(),{})
        with mock.patch.object(wd,'_fetch_wbgetentities',side_effect=AssertionError('Unneeded API call')):
            self.assertEqual(wd.enrich_artists_batch(None,[(value,['Q1'])],cache_path=self.root/'cache')['wd_artist_api_batches'],0)

    def test_503_keeps_prior_entity_batch_and_retry_only_fetches_missing(self):
        entries=[]
        for i in range(51):
            mid=str(uuid.UUID(int=i+500,version=4));value,_=ad.normalize_dump_artist(mid,raw_artist(mid),{})
            value['birth_date']=None;entries.append((value,['Q'+str(i+1)]))
        response=requests.Response();response.status_code=503
        error=requests.HTTPError('fixture 503',response=response)
        def success(http,qids,**kw):
            return {q:{'id':q,'claims':{'P434':[claim(entries[int(q[1:])-1][0]['artist_mbid'])]}} for q in qids},{'sha256':'fixture'}
        calls=[]
        def interrupted(http,qids,**kw):
            calls.append(qids)
            if len(calls)==2:raise error
            return success(http,qids,**kw)
        cache=self.root/'retry.sqlite3'
        with mock.patch.object(wd,'_fetch_wbgetentities',side_effect=interrupted):
            with self.assertRaises(requests.HTTPError):wd.enrich_artists_batch(None,entries,cache_path=cache)
        with closing(sqlite3.connect(cache)) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM wd_entities').fetchone()[0],50)
        with mock.patch.object(wd,'_fetch_wbgetentities',side_effect=success) as fetch:
            wd.enrich_artists_batch(None,entries,cache_path=cache)
            self.assertEqual(fetch.call_count,1);self.assertEqual(fetch.call_args.args[1],['Q51'])


class ArtistLoaderTests(Isolated):
    def test_dump_first_api_only_absent_ids_and_shared_cache_reused(self):
        second='88888888-8888-4888-8888-888888888888'
        data=dump_bytes([raw_artist()]);chunk=self.root/'chunk';chunk.write_bytes(data)
        index=self.root/'index.sqlite3';ab.build_index([chunk],index,{'sha256':hashlib.sha256(data).hexdigest()})
        cat=Catalog(self.root/'cat',min_free=0);self.addCleanup(cat.close)
        with self.state.transaction():self.state.db.executemany('INSERT INTO artists(mbid) VALUES (?)',[(ARTIST,),(second,)])
        fallback,_=ad.normalize_dump_artist(second,raw_artist(second),{'kind':'api-fixture'})
        with mock.patch.object(ab,'ensure_index',return_value=index),mock.patch.object(metadata,'artist',return_value=fallback) as fetch:
            ab.enrich(self.state,None,cat,lambda:None)
            fetch.assert_called_once_with(None,second,wikidata=False)
            self.assertEqual(self.state.db.execute("SELECT COUNT(*) FROM artists WHERE status='done'").fetchone()[0],2)
            with self.state.transaction():self.state.db.execute("UPDATE artists SET status='pending'")
            ab.enrich(self.state,None,cat,lambda:None)
            self.assertEqual(fetch.call_count,1)
            self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM quality_artist_cache').fetchone()[0],2)


class RichAcceptanceTests(Isolated):
    source=qfixtures.QualityTests.source
    catalog=qfixtures.QualityTests.catalog
    remote_rows=qfixtures.QualityTests.remote_rows
    setup_cat=qfixtures.QualityTests.setup_cat
    worker=qfixtures.QualityTests.worker
    read=qfixtures.QualityTests.read

    def setUp(self):
        super().setUp();temp=TemporaryDirectory();self.addCleanup(temp.cleanup)
        self.space=Path(temp.name);self.base=self.space/'input';self.base.mkdir()

    def test_exact_1000_and_20_and_one_love_pass_but_boundaries_fail(self):
        contract=spec.make(min_tracks=20,rich=True);counts=Counter({str(i):50 for i in range(20)})
        self.assertTrue(spec.user_assessment(contract,counts,1,0,61*86400)['eligible'])
        counts['0']-=1
        self.assertIn('insufficient_clean_listens',spec.user_assessment(contract,counts,1,0,61*86400)['reasons'])
        self.assertFalse(spec.user_assessment(contract,Counter({'one':10000}),1,0,61*86400)['eligible'])
        self.assertFalse(spec.user_assessment(contract,Counter({str(i):50 for i in range(20)}),0,0,61*86400)['eligible'])
        self.assertFalse(spec.user_assessment(contract,Counter({str(i):50 for i in range(20)}),1,0,60*86400)['eligible'])

    def test_real_export_counts_and_incomplete_love_cannot_satisfy_gate(self):
        cat,_,_=self.setup_cat();state,_=self.worker(cat)
        mids=[str(uuid.UUID(int=i+100,version=4)) for i in range(20)]
        with state.transaction():
            state.db.execute('DELETE FROM listens');state.db.execute('DELETE FROM feedback')
            for i,mid in enumerate(mids):
                rec=record(mid)
                state.db.execute('INSERT OR REPLACE INTO recordings VALUES (?,?,?)',(mid,'done',json.dumps(rec)))
                for j in range(50):
                    n=i*50+j;at=1500000000+n*10000
                    val={'user_id':'done','recording_mbid':mid,'recording_msid':MSID,'listened_at':at,
                         'track_name':rec['title'],'artist_name':rec['artist_credit'],'release_name':'Fixture Album'}
                    state.db.execute('INSERT INTO listens VALUES (?,?,?,?,?)',(str(n),2,at,mid,json.dumps(val)))
            state.db.execute('INSERT INTO feedback VALUES (?,?,?,?,?,?,?)',('done','love',mids[0],MSID,1,100,'{}'))
        contract=spec.make(min_tracks=20,rich=True)
        folder,result=qe.publish(state,contract,lambda **kw:None)
        self.assertTrue(result['qualified']);self.assertEqual(result['retained_listens'],1000)
        self.assertEqual(len(self.read(folder,'recordings')),20)
        with state.transaction():state.db.execute('UPDATE feedback SET recording_msid=NULL')
        folder,result=qe.publish(state,contract,lambda **kw:None)
        self.assertFalse(result['qualified']);self.assertEqual(self.read(folder,'users'),[])
        self.assertIn('insufficient_verified_loves',result['quality_user_assessment']['reasons'])
        self.assertEqual(state.db.execute('SELECT COUNT(*) FROM listens').fetchone()[0],1000)

    def test_upgrade_keeps_old_archive_cursor_and_reuses_raw_without_api(self):
        cat,http,_=self.setup_cat();state,user=self.worker(cat)
        path,result=qe.archive(state,cat,user,spec.make(),lambda **kw:None)
        state.close();runner.finish_user(cat,user,path,result)
        cursor=cat.get('shared_scan:scan_cursor');identity=digest(path)
        with mock.patch.object(qh,'validate_source',return_value={}):
            runner.install(cat,target=5000,min_tracks=20,rich=True,upgrade_legacy=True)
        self.assertEqual(cat.get('shared_scan:scan_cursor'),cursor)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM quality_outputs').fetchone()[0],0)
        self.assertIn(path.relative_to(cat.root).as_posix(),cp.references(cat.db))
        with mock.patch.object(metadata,'artist',side_effect=AssertionError('Old metadata must be reused')),\
             mock.patch.object(metadata,'recording',side_effect=AssertionError('Old metadata must be reused')):
            runner.process_user(cat,http,lambda **kw:None,runner.next_user(cat))
            runner.process_user(cat,http,lambda **kw:None,cat.db.execute('SELECT * FROM quality_users WHERE numeric_id=2').fetchone())
        self.assertEqual(digest(path),identity)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM quality_outputs').fetchone()[0],1)
        self.assertEqual(cat.db.execute('SELECT SUM(accepted) FROM quality_outputs').fetchone()[0],0)
        cat.db.executescript(ab.SCHEMA)
        payload=cat.root/'artist-dump/chunks/fixture.bin';payload.parent.mkdir(parents=True,exist_ok=True);payload.write_bytes(b'checkpoint-fixture')
        with cat.transaction():cat.db.execute('INSERT INTO quality_assets VALUES (?,?)',(payload.relative_to(cat.root).as_posix(),digest(payload)))
        marker=cp.snapshot(cat,self.base/'checkpoints')
        restored=self.space/'next'/'workspace';seg.restore(marker,restored,self.space,expected_policy=cat.get('plan')['policy'])
        other=Catalog(restored,min_free=0);self.addCleanup(other.close)
        self.assertEqual(other.get('shared_scan:scan_cursor'),cursor)
        self.assertEqual(other.db.execute('SELECT COUNT(*) FROM quality_legacy_outputs').fetchone()[0],1)
        from lb_etl.shared_history import authenticated
        self.assertEqual(authenticated(other,'artist-dump/chunks/fixture.bin',digest(payload)).read_bytes(),b'checkpoint-fixture')

    def test_upgrade_recovers_legacy_archive_before_coordinator_commit(self):
        cat,http,_=self.setup_cat();state,user=self.worker(cat)
        with cat.transaction():cat.set('active_quality_user',2)
        path,_=qe.archive(state,cat,user,spec.make(),lambda **kw:None)
        state.close()
        with mock.patch.object(qh,'validate_source',return_value={}):
            runner.install(cat,min_tracks=20,rich=True,upgrade_legacy=True)
        self.assertEqual(cat.get('active_quality_user'),2)
        self.assertEqual(cat.db.execute('SELECT COUNT(*) FROM quality_legacy_outputs').fetchone()[0],1)
        self.assertIn(path.relative_to(cat.root).as_posix(),cp.references(cat.db))
        marker=cp.snapshot(cat,self.base/'checkpoints');out=self.space/'recovered'/'workspace'
        seg.restore(marker,out,self.space,expected_policy=cat.get('plan')['policy'])
        other=Catalog(out,min_free=0);self.addCleanup(other.close)
        self.assertEqual(other.get('active_quality_user'),2)
        self.assertTrue((out/'quality-workers/user-2/state.sqlite3').is_file())
        runner.process_user(other,http,lambda **kw:None,runner.next_user(other))
        self.assertEqual(other.db.execute('SELECT COUNT(*) FROM quality_outputs').fetchone()[0],1)
        self.assertIsNone(other.get('active_quality_user'))
