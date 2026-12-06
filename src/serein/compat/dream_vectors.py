"""Disposable Dream cue vectors using the same Germany embedding profile."""

import asyncio
import json
import sqlite3
from contextlib import ExitStack, closing
from pathlib import Path

from ..adapters.embedding import EmbeddingClient
from ..core.source_state import active_document_clause
from ..core.store import Store, digest, encode
from ..recall.index_safety import _lock as index_lock


class DreamVectors:
    def __init__(self, settings):
        from ..configured_models import effective_settings
        settings=effective_settings(settings)
        self.settings = settings
        self.enabled = bool(settings.embedding)

    def client(self):
        return EmbeddingClient(self.settings.database,self.settings.index,**self.settings.embedding)

    def _is_active_dream(self, key):
        with Store(self.settings.database,read_only=True) as store:
            active_work = active_document_clause(store.conn, 'id')
            return store.conn.execute(
                f"SELECT 1 FROM historical_works WHERE id=? AND kind='dream' "
                f"AND id NOT IN (SELECT document_id FROM deletions) AND {active_work}",
                (key,),
            ).fetchone() is not None

    @staticmethod
    def _read_cached_vector(index_path, key):
        if not index_path or not Path(index_path).is_file():
            return None
        with closing(sqlite3.connect(index_path)) as conn:
            exists=conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='dream_vectors'").fetchone()
            if not exists:
                return None
            return conn.execute('SELECT stamp,vector_json FROM dream_vectors WHERE id=?',(key,)).fetchone()

    async def _generate_embedding(self, query):
        return (await asyncio.to_thread(self.client().query,query))['embedding']

    async def generate_and_store(self, key, text):
        if not self.enabled or not self.settings.index:
            return None
        client=self.client()
        vectors=await asyncio.to_thread(client.documents,[text])
        vector=vectors[0]
        stamp=digest(encode(client.profile)+text)
        encoded_vector=encode(vector)
        # Follow the repository's index_lock -> read-only main DB -> index write order
        # without holding any DB connection across the model call or across lock entry.
        with ExitStack() as stack:
            try:
                stack.enter_context(index_lock(self.settings.database))
            except RuntimeError:
                return None
            if not self._is_active_dream(key):
                return None
            with closing(sqlite3.connect(self.settings.index)) as conn:
                conn.execute('CREATE TABLE IF NOT EXISTS dream_vectors(id TEXT PRIMARY KEY,stamp TEXT NOT NULL,vector_json TEXT NOT NULL)')
                conn.execute('INSERT INTO dream_vectors VALUES (?,?,?) ON CONFLICT(id) DO UPDATE SET stamp=excluded.stamp,vector_json=excluded.vector_json',
                    (key,stamp,encoded_vector))
                conn.commit()
        return vector

    async def get_embedding(self, key):
        if not self.enabled:
            return None
        with Store(self.settings.database,read_only=True) as store:
            active_work = active_document_clause(store.conn, 'id')
            row=store.conn.execute(f"SELECT metadata_json FROM historical_works WHERE id=? AND kind='dream' AND id NOT IN (SELECT document_id FROM deletions) AND {active_work}",(key,)).fetchone()
        if not row:return None
        text='；'.join(json.loads(row[0]).get('recall_cues') or [])
        if not text:return None
        stamp=digest(encode(self.client().profile)+text)
        cached=self._read_cached_vector(self.settings.index,key)
        if cached and cached[0]==stamp:return json.loads(cached[1])
        generated=await self.generate_and_store(key,text)
        if generated is None:
            return None
        fetched=self._read_cached_vector(self.settings.index,key)
        return json.loads(fetched[1]) if fetched else None

    def delete_embedding(self,key):
        if not self.enabled or not self.settings.index or not Path(self.settings.index).is_file():
            return False
        with ExitStack() as stack:
            try:
                stack.enter_context(index_lock(self.settings.database))
            except RuntimeError:
                return False
            with closing(sqlite3.connect(self.settings.index)) as conn:
                if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='dream_vectors'").fetchone():
                    conn.execute('DELETE FROM dream_vectors WHERE id=?',(key,))
                    conn.commit()
                    return True
        return False
