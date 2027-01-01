"""Exact evidence and body matching in automatic recall only."""

import asyncio
import sqlite3
from dataclasses import replace

import pytest

from serein.compat.raw_archive import raw_archive
from serein.core import Store
from serein.core.store import encode
from serein.deployment import save_settings
from serein.extensions import pipeline
from serein.recall.index import refresh_index
from test_event_history_option import client_for
from test_personal_recall import birthday_recall
from test_public_features import output_for, settings
from test_short_event_cards import quote, writer_result


FIELD = 'dedupe_same_source_events'
TITLE = '青石桥灯会'
BODY = '我和小雨在青石桥看到了橘色灯笼。'


def hook(client, text=TITLE, *, delivered=(), maximum=2):
    response = client.post('/api/hook/recall', json={'query': text, 'max_notes': maximum, 'delivered_ids': list(delivered)})
    assert response.status_code == 200, response.text
    result = response.json()
    assert result['ok'] is True
    return result['recalled_ids'], result['debug']['typed_event_scene_live']['suppressed']


def make_memory(store, key, sources, *, body=BODY, title=TITLE, kind='event', metadata=None):
    store.create(key, kind, title, body, metadata=metadata)
    for source in sources:
        store.bind(key, source)


def test_lexical_hook_switch_no_backfill_or_manual_side_effects(settings):
    with Store(settings.database) as store:
        first = store.add_source('first-visit', '第一次看见橘色灯笼。')
        other = store.add_source('second-visit', '后来又来了青石桥。')
        for key, source in [('a', first), ('b', first), ('c', other)]:
            make_memory(store, key, [source])
    refresh_index(settings.database, settings.index, ['a', 'b', 'c'])
    client = client_for(settings)
    assert client.get('/v1/settings').json()['recall'][FIELD] is False
    assert hook(client)[0] == ['event:a', 'event:b']
    for invalid in (None, 'true', 1):
        assert client.patch('/v1/settings', json={'recall': {FIELD: invalid}}).status_code == 422
    enabled = client.patch('/v1/settings', json={'recall': {FIELD: True}})
    assert enabled.status_code == 200 and enabled.json()['recall'][FIELD] is True
    assert hook(client) == (['event:a'], {'duplicate_event': 1})
    assert hook(client, delivered=['event:b']) == ([], {'duplicate_event': 1, 'already_delivered': 1})
    active = client.post('/v1/recall', json={'query': TITLE, 'method': 'lexical', 'mode': 'lookup',
                                             'delivered_ids': ['event:a'], 'with_evidence': True}).json()
    assert set(active['selected_refs']) == {'event:a', 'event:b', 'event:c'}
    for key in ('a', 'b'):
        detail = client.get(f'/v1/memories/event:{key}').json()
        assert detail['document']['body_md'] == BODY and detail['evidence'][0]['source_id'] == first
    assert client.patch('/v1/settings', json={'recall': {FIELD: False}}).status_code == 200
    assert hook(client)[0] == ['event:a', 'event:b']


@pytest.mark.parametrize('left,right,right_body,duplicate', [
    ((0,), (0,), '\n' + BODY + ' ', True),
    ((0,), (1,), BODY, False),
    ((0,), (0, 1), BODY, False),
    ((0,), (0,), BODY + '后来下雨了。', False),
    ((), (), BODY, False),
])
def test_lexical_hook_uses_exact_nonempty_evidence_and_body(settings, left, right, right_body, duplicate):
    with Store(settings.database) as store:
        sources = [store.add_source(key, key) for key in ('first visit', 'second visit')]
        make_memory(store, 'a', [sources[i] for i in left])
        make_memory(store, 'b', [sources[i] for i in right], body=right_body)
    refresh_index(settings.database, settings.index, ['a', 'b'])
    save_settings(settings.database, {'recall': {FIELD: True}})
    ids, suppressed = hook(client_for(settings))
    assert len(ids) == (1 if duplicate else 2)
    assert suppressed.get('duplicate_event', 0) == int(duplicate)


@pytest.mark.parametrize('state', ['archived', 'deleted', 'manual_disabled', 'domain_excluded',
                                   'hidden_source', 'tombstoned_source', 'unbound'])
def test_single_new_selection_ignores_an_invalid_cooldown_witness(settings, state):
    raw_archive(settings).ingest([{'source_event_id': 'original', 'session_id': 'chat', 'role': 'user',
                                   'text': '桥边真的有灯笼。', 'created_at': '2025-01-01T00:00:00Z'}],
                                 source='v4:synthetic')
    with Store(settings.database) as store:
        source = store.add_source(encode(['v4:synthetic', 'chat', 'original']), '桥边真的有灯笼。')
        make_memory(store, 'cooled', [source], title='观灯旧稿')
        make_memory(store, 'new', [source])
    refresh_index(settings.database, settings.index, ['cooled', 'new'])
    save_settings(settings.database, {'recall': {FIELD: True}})
    client = client_for(replace(settings, recall={'domains': {'hidden_fixture': 'excluded'}}))
    assert hook(client, maximum=1) == (['event:new'], {})
    assert hook(client, delivered=['event:cooled'], maximum=1) == ([], {'duplicate_event': 1})
    with Store(settings.database) as store:
        if state in ('archived', 'deleted'):
            store.set_lifecycle('cooled', state)
        elif state == 'manual_disabled':
            store.set_manual_surface('cooled', False)
        elif state == 'domain_excluded':
            store.revise('cooled', expected_revision=1, title='观灯旧稿', body_md=BODY,
                         metadata={'canonical_domain': 'hidden_fixture'})
        elif state == 'unbound':
            store.bind('cooled', source, active=False)
        else:
            # A stale derived record can outlive the source gate. The active
            # binding must not turn that stale source into a cooldown witness.
            tombstone = 'synthetic-tombstone' if state == 'tombstoned_source' else None
            store.conn.execute('INSERT INTO source_lifecycle_sources '
                               '(raw_id,source,source_event_id,lifecycle,occurred_at,tombstone_id) '
                               'SELECT id,source,source_event_id,?,?,? FROM raw_events WHERE source_event_id=?',
                               (state.removesuffix('_source'), '2025-01-02T00:00:00Z', tombstone, 'original'))
    ids, suppressed = hook(client, delivered=['event:cooled'], maximum=1)
    assert ids == ['event:new'] and 'duplicate_event' not in suppressed


def test_scene_is_not_a_duplicate_or_cooldown_witness(settings):
    with Store(settings.database) as store:
        source = store.add_source('bridge', '在青石桥看灯。')
        make_memory(store, 'event-one', [source])
        # The existing Scene-coverage rule does not apply to this archived Scene.
        make_memory(store, 'scene-one', [source], kind='scene')
        store.set_lifecycle('scene-one', 'archived')
    refresh_index(settings.database, settings.index, ['event-one', 'scene-one'])
    save_settings(settings.database, {'recall': {FIELD: True}})
    assert hook(client_for(settings), delivered=['scene:scene-one'])[0] == ['event:event-one']
    with Store(settings.database) as store:
        separate = store.add_source('stage', '幕布上缝了一颗星星。')
        for key in ('scene-first', 'scene-second'):
            make_memory(store, key, [separate], title='小剧场', body='幕布上缝了一颗星星。', kind='scene')
    refresh_index(settings.database, settings.index, ['scene-first', 'scene-second'])
    ids, suppressed = hook(client_for(settings), '小剧场')
    assert set(ids) == {'scene:scene-first', 'scene:scene-second'} and 'duplicate_event' not in suppressed


def test_semantic_hook_preserves_rank_and_suppresses_across_rounds(birthday_recall, monkeypatch):
    engine, _, _ = birthday_recall
    settings = replace(engine.settings, writable=True, reranker={'endpoint': 'fake', 'api_key_env': 'unused'})
    with Store(settings.database) as store:
        first = store.add_source('first', '第一次去了青石桥灯会。')
        second = store.add_source('second', '第二次去了青石桥灯会。')
        for key, source in [('best', first), ('copy', first), ('other', second)]:
            make_memory(store, key, [source])
    refresh_index(settings.database, settings.index, ['best', 'copy', 'other'])
    with sqlite3.connect(settings.index) as conn:
        conn.executemany("INSERT INTO vectors VALUES (?,'[1,0]',2)", [(key,) for key in ('best', 'copy', 'other')])
    scores = {'event:best': .99, 'event:copy': .98, 'event:other': .97}
    class FakeReranker:
        def __init__(self, **kwargs):
            pass

        def __call__(self, query, docs, *, client=None):
            return {doc['ref']: scores.get(doc['ref'], .1) for doc in docs}

    monkeypatch.setattr('serein.adapters.reranker.RerankerClient', FakeReranker)
    save_settings(settings.database, {'recall': {FIELD: True}})
    client = client_for(settings)
    assert hook(client, f'你还记得{TITLE}吗？') == (['event:best'], {'duplicate_event': 1})
    assert hook(client, f'你还记得{TITLE}吗？', maximum=1, delivered=['event:copy']) == ([], {'duplicate_event': 1})


def test_a_new_s2a_card_participates_with_its_full_bound_evidence(settings):
    raw_archive(settings).ingest([
        {'source_event_id': 'u', 'session_id': 'chat', 'role': 'user', 'text': '桥上亮灯了！', 'created_at': '2025-01-01T00:00:00Z'},
        {'source_event_id': 'a', 'session_id': 'chat', 'role': 'assistant', 'text': '灯笼还戴了帽子。', 'created_at': '2025-01-01T00:01:00Z'},
    ], source='synthetic')
    save_settings(settings.database, {'pipeline': {'short_card_enabled': True}, 'recall': {FIELD: True}})

    async def model(role, request):
        if role != 'event_writer':
            return output_for(role, request)
        assert request['short_card'] is True
        return {**writer_result(summary=BODY, quotes=[quote(2, '灯笼还戴了帽子。')]), 'title': TITLE}

    assert asyncio.run(pipeline.advance(settings.database, include_recent=True, runner=model))['events'] == 1
    with Store(settings.database) as store:
        original_id = store.conn.execute('SELECT item_id FROM fact_events').fetchone()[0]
        document = store.read(original_id)
        sources = [row[0] for row in store.conn.execute('SELECT source_id FROM evidence_bindings '
                                                       'WHERE document_id=? AND active=1', (original_id,))]
        assert len(sources) == 2 and document['body_md'].endswith('「灯笼还戴了帽子。」')
        make_memory(store, 'short-card-copy', sources, body=document['body_md'])
    refresh_index(settings.database, settings.index, [original_id, 'short-card-copy'])
    ids, suppressed = hook(client_for(settings))
    assert len(ids) == 1 and suppressed == {'duplicate_event': 1}
