"""Verified artist dump assets and shared, batched artist enrichment.

Range chunks are immutable checkpoint dependencies. An interrupted index build
can repeat local decompression, but never resets the listening-history cursor.
"""
from contextlib import closing
import hashlib
import io
import json
import lzma
import os
from pathlib import Path
import sqlite3
import tarfile
import zlib

from . import artist_dump, metadata, wikidata_batch
from .dump import pin, range_bytes
from .io import GIB, MIB, atomic_bytes
from .profiles import valid_id
from .shards import digest
from .shared_history import authenticated

DUMP_URL='https://data.metabrainz.org/pub/musicbrainz/data/json-dumps/20261209-001001/artist.tar.xz'
DUMP_SHA256='fbfc224388e91c7e8aa5a59dd52c90d18e4e61e8cc5674ea1c11225b5ca9d919'
INDEX_FILE='artist-dump/mb-artist-dump.sqlite3'
SCHEMA='''
CREATE TABLE IF NOT EXISTS quality_assets(file TEXT PRIMARY KEY,sha256 TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS quality_artist_cache(mbid TEXT PRIMARY KEY,data TEXT NOT NULL);
'''


class Chunks(io.RawIOBase):
    def __init__(self,paths):
        super().__init__();self.paths=iter(paths);self.current=None
    def readable(self):return True
    def readinto(self,buffer):
        while True:
            if self.current is None:
                path=next(self.paths,None)
                if path is None:return 0
                self.current=Path(path).open('rb')
            size=self.current.readinto(buffer)
            if size:return size
            self.current.close();self.current=None
    def close(self):
        if self.current:self.current.close()
        super().close()


def build_index(paths,target,source,*,tick=lambda:None,budget=None):
    """Build to a private staging DB, publish only after the whole TAR is read."""
    target=Path(target);target.parent.mkdir(parents=True,exist_ok=True)
    stage=target.with_name('.building-artist-index.sqlite3')
    if stage.exists():stage.unlink()  # Exact owned derivative; source chunks remain.
    count=0
    try:
        with closing(sqlite3.connect(stage)) as db:
            db.executescript('CREATE TABLE meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);'
                             'CREATE TABLE artists(mbid TEXT PRIMARY KEY,data BLOB NOT NULL);')
            db.execute('PRAGMA max_page_count=524288')  # <=2 GiB at 4096-byte pages.
            h=hashlib.sha256()
            for p in paths:
                with Path(p).open('rb') as stream:
                    for block in iter(lambda:stream.read(MIB),b''):h.update(block)
                tick()
            if h.hexdigest()!=source['sha256']:raise ValueError('Artist dump compressed SHA256 mismatch')
            with Chunks(paths) as raw, io.BufferedReader(raw) as buffered, lzma.LZMAFile(buffered) as decoded:
                with tarfile.open(fileobj=decoded,mode='r|') as archive:
                    members=0;batch=[]
                    for member in archive:
                        if not member.isfile() or Path(member.name).name!='artist':continue
                        members+=1
                        with archive.extractfile(member) as stream:
                            while line:=stream.readline(16*MIB+1):
                                if len(line)>16*MIB:raise ValueError('Artist dump row exceeds 16 MiB')
                                if not line.strip():continue
                                value=json.loads(line);mid=valid_id(value.get('id'))
                                if not mid:raise ValueError('Invalid artist identity in official dump')
                                batch.append((mid,zlib.compress(line,1)));count+=1
                                if len(batch)>=1000:
                                    if budget:budget.check(8*MIB)
                                    with db:db.executemany('INSERT INTO artists VALUES (?,?)',batch)
                                    batch.clear();tick()
                    if members!=1 or not count:raise ValueError('Expected one nonempty artist JSONL member')
                    if batch:
                        with db:db.executemany('INSERT INTO artists VALUES (?,?)',batch)
            with db:
                db.execute('INSERT INTO meta VALUES (?,?)',('source',json.dumps(source)))
                db.execute('INSERT INTO meta VALUES (?,?)',('complete',json.dumps(True)))
                db.execute('INSERT INTO meta VALUES (?,?)',('artists',json.dumps(count)))
            if db.execute('PRAGMA quick_check').fetchone()[0]!='ok':raise ValueError('Artist index integrity failed')
        with stage.open('r+b') as stream:os.fsync(stream.fileno())
        os.replace(stage,target)
    finally:
        stage.unlink(missing_ok=True)
    return count


def validate_index(path):
    with artist_dump.ArtistDumpIndex(path) as index:
        complete=index.conn.execute("SELECT value FROM meta WHERE key='complete'").fetchone()
        if not complete or json.loads(complete[0]) is not True or index.source.get('sha256')!=DUMP_SHA256:
            raise ValueError('Artist index is incomplete or from a different pinned dump')
        return index.source


def ensure_index(cat,http,tick):
    cat.db.executescript(SCHEMA)
    cached=getattr(cat,'_quality_artist_index',None)
    if cached:return cached
    external=os.environ.get('MUSIC_MB_ARTIST_DUMP')
    if external:
        path=Path(external).resolve();validate_index(path);observed=digest(path)
        previous=cat.get('external_artist_index_sha256')
        if previous and previous!=observed:raise ValueError('External artist index changed across sessions')
        with cat.transaction():cat.set('external_artist_index_sha256',observed)
        cat._quality_artist_index=path;return path
    asset=cat.db.execute('SELECT sha256 FROM quality_assets WHERE file=?',(INDEX_FILE,)).fetchone()
    if asset:
        path=authenticated(cat,INDEX_FILE,asset[0]);validate_index(path)
        cat._quality_artist_index=path;return path
    orphan=cat.root/INDEX_FILE
    if orphan.is_file():
        # Final rename can succeed just before the coordinator transaction is
        # interrupted. A complete, pinned index is recoverable without rebuild.
        validate_index(orphan);expected=digest(orphan)
        with cat.transaction():cat.db.execute('INSERT INTO quality_assets VALUES (?,?)',(INDEX_FILE,expected))
        cat._quality_artist_index=orphan;return orphan
    source=cat.get('quality_artist_dump_source')
    if source is None:
        source={**pin(http,DUMP_URL),'sha256':DUMP_SHA256,'dump_version':'20261209-001001',
                'representation':'musicbrainz_official_artist_json_dump'}
        if source['bytes']>2*GIB:raise ValueError('Artist compressed dump exceeds admission limit')
        with cat.transaction():cat.set('quality_artist_dump_source',source)
    paths=[]
    for offset in range(0,source['bytes'],4*MIB):
        name=f'artist-dump/chunks/{offset:012d}.bin'
        found=cat.db.execute('SELECT sha256 FROM quality_assets WHERE file=?',(name,)).fetchone()
        if found:path=authenticated(cat,name,found[0])
        else:
            cat.view.update(phase='quality_artist_dump_download',artist_dump_downloaded_bytes=offset,
                            artist_dump_total_bytes=source['bytes'])
            body=range_bytes(http,source,offset,min(4*MIB,source['bytes']-offset))
            path=cat.root/name;atomic_bytes(path,body,cat.budget)
            with cat.transaction():cat.db.execute('INSERT INTO quality_assets VALUES (?,?)',(name,hashlib.sha256(body).hexdigest()))
        paths.append(path);tick()
    cat.budget.check(2*GIB)
    cat.view['phase']='quality_artist_dump_index'
    target=cat.root/INDEX_FILE
    def indexing():
        cat.view['artist_dump_indexing']=True;tick()
    count=build_index(paths,target,source,tick=indexing,budget=cat.budget)
    expected=digest(target)
    with cat.transaction():
        cat.db.execute('INSERT INTO quality_assets VALUES (?,?)',(INDEX_FILE,expected))
        cat.set('quality_artist_dump_count',count)
    cat._quality_artist_index=target
    tick();return target


def enrich(state,http,cat,tick):
    """Dump first, MB API only for absent IDs, exact Wikidata backlink required."""
    cat.db.executescript(SCHEMA)
    pending=[r[0] for r in state.db.execute("SELECT mbid FROM artists WHERE status='pending' ORDER BY mbid")]
    if not pending:return
    path=ensure_index(cat,http,tick)
    with artist_dump.ArtistDumpIndex(path) as index:
        for start in range(0,len(pending),50):
            ids=pending[start:start+50];entries=[];values={}
            cached={r[0]:json.loads(r[1]) for r in cat.db.execute(
                'SELECT mbid,data FROM quality_artist_cache WHERE mbid IN ('+','.join('?' for _ in ids)+')',ids)}
            raw=index.lookup_many([mid for mid in ids if mid not in cached])
            for mid in ids:
                if mid in cached:values[mid]=cached[mid];continue
                if mid in raw:value,qids=artist_dump.normalize_dump_artist(mid,raw[mid],index.source)
                else:
                    value=metadata.artist(http,mid,wikidata=False);qids=value.get('wikidata_qids',[])
                values[mid]=value;entries.append((value,qids))
            # API failures leave this chunk pending; successful entity batches
            # already committed in the coordinator cache survive a retry.
            stats=wikidata_batch.enrich_artists_batch(http,entries,cache_db=cat.db,tick=tick)
            with cat.transaction():
                cat.db.executemany('INSERT OR REPLACE INTO quality_artist_cache VALUES (?,?)',
                                   [(mid,json.dumps(value,ensure_ascii=False)) for mid,value in values.items()])
            with state.transaction():
                state.db.executemany("UPDATE artists SET status='done',data=? WHERE mbid=?",
                                     [(json.dumps(value,ensure_ascii=False),mid) for mid,value in values.items()])
                state.bump_revision()
            state.progress(phase='artists',artist_dump_matches=len(raw),artist_cache_hits=len(cached),**stats)
            tick()
