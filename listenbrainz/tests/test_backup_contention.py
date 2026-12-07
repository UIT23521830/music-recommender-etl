"""Regressions for moving-source backups and collector write-lock waiting."""
from contextlib import closing
import sqlite3
import threading
import time
from unittest import mock

import cloud
from lb_etl.state import State
from lb_etl.io import Budget, MIB
from test_pipeline import Isolated


class BackupContentionTests(Isolated):
    def setUp(self):
        super().setUp()
        self.store = self.root / 'backups'
        self.active = self.root / 'active'
        self.state.close()
        self.state = State(self.active, Budget(self.active, 512 * MIB, 0))
        self.eligible()
        with self.state.transaction():
            self.state.set('plan', {'fixture': True})

    def source_factory(self, cls):
        real = sqlite3.connect
        def connect(database, *args, **kwargs):
            if 'mode=ro' in str(database):
                kwargs['factory'] = cls
            return real(database, *args, **kwargs)
        return connect

    def test_completed_copy_past_deadline_is_still_verified_and_published(self):
        now = [0.0]
        class SlowDone(sqlite3.Connection):
            def backup(self, target, **kwargs):
                report = kwargs['progress']
                def progress(status, remaining, total):
                    now[0] = 91.0
                    report(status, remaining, total)
                kwargs['progress'] = progress
                return super().backup(target, **kwargs)
        with mock.patch.object(cloud.time, 'monotonic', side_effect=lambda: now[0]), \
             mock.patch.object(cloud.sqlite3, 'connect', side_effect=self.source_factory(SlowDone)):
            saved = cloud.snapshot(self.active, self.store)
        self.assertEqual(cloud.restore(self.store, self.root / 'restored-slow')['id'], saved['id'])

    def test_external_writes_between_steps_cannot_restart_copy_indefinitely(self):
        with self.state.db:
            self.state.db.execute('CREATE TABLE fixture_payload(id INTEGER PRIMARY KEY, data BLOB)')
            self.state.db.executemany('INSERT INTO fixture_payload VALUES (?,?)', [(i, b'x' * 65536) for i in range(32)])
        now, writes = [0.0], []
        database = self.active / 'state.sqlite3'
        real_connect = sqlite3.connect
        class ChangingSource(sqlite3.Connection):
            def backup(self, target, **kwargs):
                report = kwargs['progress']
                def progress(status, remaining, total):
                    now[0] += 31.0
                    if status != sqlite3.SQLITE_DONE:
                        with closing(real_connect(database)) as writer:
                            with writer:
                                writer.execute('UPDATE fixture_payload SET data=? WHERE id=0', (str(now[0]).encode(),))
                        writes.append(now[0])
                    report(status, remaining, total)
                kwargs['progress'] = progress
                return super().backup(target, **kwargs)
        with mock.patch.object(cloud.time, 'monotonic', side_effect=lambda: now[0]), \
             mock.patch.object(cloud.sqlite3, 'connect', side_effect=self.source_factory(ChangingSource)):
            cloud.snapshot(self.active, self.store)
        restored = self.root / 'consistent'
        cloud.restore(self.store, restored)
        with closing(sqlite3.connect(restored / 'state.sqlite3')) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM fixture_payload').fetchone()[0], 32)
        self.assertEqual(writes, [])

    def test_busy_deadline_still_preserves_previous_checkpoint(self):
        previous = cloud.snapshot(self.active, self.store)
        now = [0.0]
        class Busy(sqlite3.Connection):
            def backup(self, target, **kwargs):
                now[0] = 91.0
                kwargs['progress'](sqlite3.SQLITE_BUSY, 0, 0)
        with mock.patch.object(cloud.time, 'monotonic', side_effect=lambda: now[0]), \
             mock.patch.object(cloud.sqlite3, 'connect', side_effect=self.source_factory(Busy)), self.assertRaises(TimeoutError):
            cloud.snapshot(self.active, self.store)
        self.assertEqual(cloud.records(self.store)[0]['id'], previous['id'])
        cloud.restore(self.store, self.root / 'after-timeout')

    def test_collector_commit_waits_through_a_checkpoint_read_lock(self):
        started, write, finished = threading.Event(), threading.Event(), threading.Event()
        errors = []
        def writer():
            state = None
            try:
                state = State(self.active, Budget(self.active, 512 * MIB, 0))
                started.set()
                write.wait(10)
                with state.transaction():
                    state.set('fixture_after_backup', True)
            except Exception as error:
                errors.append(error)
            finally:
                if state: state.close()
                finished.set()
        worker = threading.Thread(target=writer)
        worker.start()
        try:
            self.assertTrue(started.wait(10))
            with closing(sqlite3.connect(self.active / 'state.sqlite3')) as reader:
                reader.execute('BEGIN')
                reader.execute('SELECT COUNT(*) FROM users').fetchone()
                write.set()
                time.sleep(5.3)
                reader.rollback()
            self.assertTrue(finished.wait(10))
        finally:
            write.set()
            worker.join(15)
        self.assertFalse(worker.is_alive())
        self.assertEqual(errors, [])
        self.assertTrue(self.state.get('fixture_after_backup'))
