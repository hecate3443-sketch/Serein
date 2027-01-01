"""Short-card contracts exercised only with synthetic originals and model output."""

import asyncio
import json

import pytest

from serein.core.store import Store, encode
from serein.deployment import save_settings
from serein.extensions import pipeline as p, pipeline_config
from serein.extensions.pipeline_short_card import MAX_BODY_BYTES, render
from test_event_history_option import client_for
from test_pipeline_batch_recovery import seed
from test_public_features import output_for, settings


def quote(source_id, text, group=1):
    return {'source_message_id': source_id, 'quote': text, 'group': group}


def writer_result(*, summary='我和小雨核对了读书会的时间。', quotes=()):
    return {'title': '读书会时间', 'event_draft': summary, 'evidence_sufficient': True,
            'kept_details': [], 'discarded_details': [], 'self_review': {}, 'quotes': list(quotes)}


def request_for_quotes(*messages, materials=()):
    return {'identity': {'user_name': '小雨', 'ai_name': '小松'},
            'messages': [{'id': i, 'role': role, 'content': content, 'created_at': f'2025-01-01T00:{i:02d}:00Z'}
                         for i, (role, content) in enumerate(messages, 1)],
            'event': {'source_materials': list(materials)}}


def body(request, *quotes, summary='我和小雨核对了读书会的时间。'):
    return render(request, writer_result(summary=summary, quotes=quotes), max_chars=p.latest.EVENT_BODY_ACCEPT_MAX_CHARS)


def test_api_short_cards_are_opt_in_and_keep_all_bindings(settings, monkeypatch):
    client = client_for(settings)
    assert client.get('/v1/settings').json()['pipeline']['short_card_enabled'] is False
    assert client.patch('/v1/settings', json={'pipeline': {'short_card_enabled': 'true'}}).status_code == 422
    save_settings(settings.database, {
        'identity': {'user_name': '小雨', 'ai_name': '小松'},
        'models': [{'id': 'fake', 'model': 'fake', 'base_url': 'http://127.0.0.1:9/v1'}],
        'assignments': {role: 'fake' for role in p.ROLES}, 'pipeline': {'execution_mode': 'api'},
    })
    calls = []

    async def complete(model, payload):
        with Store(settings.database, read_only=True) as store:
            request = json.loads(store.conn.execute('SELECT request_json FROM pipeline_jobs '
                                                    'WHERE output_json IS NULL ORDER BY rowid DESC LIMIT 1').fetchone()[0])
        role = request['role']
        calls.append((role, request.get('short_card', False)))
        if request.get('short_card'):
            assert '明确表达的主观看法' in payload['messages'][0]['content']
            assert '"quotes"' in payload['messages'][1]['content']
            first, last = request['messages']
            result = writer_result(quotes=[quote(last['id'], '1111 '), quote(first['id'], '0000')])
        else:
            result = output_for(role, request)
        return {'choices': [{'message': {'content': json.dumps(result, ensure_ascii=False)}}]}

    monkeypatch.setattr('serein.model_runtime.complete', complete)
    for session, enabled in [('old', False), ('short', True), ('off', False)]:
        response = client.patch('/v1/settings', json={'pipeline': {'short_card_enabled': enabled}})
        assert response.status_code == 200
        assert client.get('/v1/settings').json()['pipeline']['short_card_enabled'] is enabled
        if enabled:
            from serein.compat.raw_archive import raw_archive
            raw_archive(settings).ingest([
                {'source_event_id': 'u', 'session_id': session, 'role': 'user',
                 'text': '0000', 'created_at': '2025-01-01T00:00:00Z'},
                {'source_event_id': 'a', 'session_id': session, 'role': 'assistant',
                 'text': '1111 后续', 'created_at': '2025-01-01T00:01:00Z'},
            ], source='synthetic')
        else:
            seed(settings, count=1, size=20, session=session)
        assert asyncio.run(p.advance(settings.database, include_recent=True))['events'] == 1
    assert calls == [(role, enabled and role == 'event_writer') for enabled in (False, True, False) for role in p.ROLES]
    with Store(settings.database, read_only=True) as store:
        rows = store.conn.execute('SELECT item_id,body FROM fact_events ORDER BY rowid').fetchall()
    assert [row['body'] for row in rows[::2]] == ['We agreed to ' + '0' * 20] * 2
    event_id = rows[1]['item_id']
    read = client.get(f'/v1/memories/event:{event_id}').json()
    rendered = '我和小雨核对了读书会的时间。\n\n小雨　「0000」\n\n小松　「1111 」'
    assert read['readable'] and read['document']['body_md'] == rendered == rows[1]['body']
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM evidence_bindings WHERE document_id=? AND active=1', (event_id,)).fetchone()[0] == 2
    assert client.get(f"/v1/memories/event:{rows[0]['item_id']}").json()['document']['body_md'] == rows[0]['body']
    save_settings(settings.database, {'pipeline': {'short_card_enabled': True}})
    seed(settings, start=2, count=1, size=20, session='old')
    assert asyncio.run(p.advance(settings.database, include_recent=True))['events'] == 1
    assert calls[-3:] == [(role, False) for role in p.ROLES]
    with Store(settings.database, read_only=True) as store:
        appended = store.conn.execute('SELECT body FROM fact_events ORDER BY rowid DESC LIMIT 1').fetchone()[0]
    assert appended == rows[0]['body'] + '\n\nWe agreed to ' + '2' * 20


@pytest.mark.parametrize('legacy', [True, False])
def test_agent_claim_keeps_frozen_format_and_reuses_successful_jobs(settings, monkeypatch, legacy):
    async def forbid_api(*args):
        pytest.fail('Agent mode must not use the API')

    monkeypatch.setattr('serein.model_runtime.complete', forbid_api)
    save_settings(settings.database, {'pipeline': {'execution_mode': 'agent', 'short_card_enabled': not legacy}})
    seed(settings, count=1, size=20)
    for role in p.ROLES[:2]:
        task = asyncio.run(p.advance(settings.database, include_recent=True))
        assert task['role'] == role
        assert p.submit(settings.database, task['job_id'], output_for(role, task['request']))['status'] == 'accepted'
    writer = asyncio.run(p.advance(settings.database, include_recent=True))
    assert writer['role'] == 'event_writer'
    if legacy:
        previous_revision = pipeline_config.SHORT_CARD_PREDECESSORS[0]
        assert previous_revision in p.compatible_runtime_revisions()
        with Store(settings.database) as store:
            # Model a batch and previously issued requests serialized by f8c99a3.
            for row in store.conn.execute('SELECT id,input_json FROM pipeline_batches'):
                frozen = json.loads(row['input_json'])
                frozen['input_policy'].pop('short_card_enabled')
                frozen['runtime_revision'] = previous_revision
                store.conn.execute('UPDATE pipeline_batches SET input_json=? WHERE id=?', (encode(frozen), row['id']))
            for row in store.conn.execute('SELECT id,request_json FROM pipeline_jobs'):
                frozen = json.loads(row['request_json'])
                frozen['runtime_revision'] = previous_revision
                store.conn.execute('UPDATE pipeline_jobs SET request_json=? WHERE id=?', (encode(frozen), row['id']))
    save_settings(settings.database, {'pipeline': {'short_card_enabled': legacy}})
    resumed = asyncio.run(p.advance(settings.database, include_recent=True))
    assert resumed['job_id'] == writer['job_id']
    assert resumed['request'].get('short_card', False) is not legacy
    if not legacy:
        with pytest.raises(ValueError, match='逐字'):
            p.submit(settings.database, resumed['job_id'], writer_result(quotes=[quote(2, '伪造回应')]))
    result = output_for('event_writer', resumed['request']) if legacy else writer_result()
    assert p.submit(settings.database, resumed['job_id'], result)['status'] == 'accepted'
    assert p.submit(settings.database, resumed['job_id'], result)['status'] == 'unchanged'
    assert asyncio.run(p.advance(settings.database, include_recent=True))['events'] == 1
    with Store(settings.database, read_only=True) as store:
        assert store.conn.execute('SELECT count(*) FROM pipeline_jobs').fetchone()[0] == 3
        assert store.conn.execute('SELECT body FROM fact_events').fetchone()[0] == result['event_draft']


def test_length_limit_drops_whole_optional_group_and_preserves_final_reply():
    main, reply = '铺垫' * 128, '回应' * 168
    request = request_for_quotes(('user', '旁支' * 200), ('user', main), ('assistant', reply))
    rendered = body(request, quote(1, '旁支' * 200, 2), quote(3, reply), quote(2, main))
    assert '旁支' not in rendered and rendered.endswith(reply + '」')
    assert rendered.index(main) < rendered.index(reply)
    assert len(rendered.encode('utf-8')) <= MAX_BODY_BYTES
    with pytest.raises(ValueError, match='2048'):
        body(request, quote(1, '旁支' * 200), quote(3, reply), quote(2, main))
    assert len(body(request, summary='中' * 682 + 'ab').encode('utf-8')) == MAX_BODY_BYTES
    with pytest.raises(ValueError, match='2048'):
        body(request, summary='中' * 683)


def test_excerpts_must_be_grounded_nonoverlapping_and_literal():
    request = request_for_quotes(('user', '开头·省略·**收尾**'), ('assistant', '确定吗？'),
                                 ('assistant', '整条略过'), materials=[
        {'source_message_id': 1, 'use': 'mixed', 'omit_quotes': ['省略']},
        {'source_message_id': 3, 'use': 'omit', 'omit_quotes': []},
    ])
    request['curator_image_transcriptions'] = [{'source_message_id': 2, 'text': '图片文字', 'evidence_role': 'owned'}]
    request['component'] = {'context_messages': [{'id': 4, 'role': 'user', 'content': '上下文'}]}
    assert body(request, quote(1, '**收尾**')).endswith('小雨　「**收尾**」')
    for invalid in [(quote(1, '开头·收尾'),), (quote(1, '头·省'),), (quote(2, '确定吗!'),),
                    (quote(2, '图片文字'),), (quote(3, '整条略过'),), (quote(4, '上下文'),),
                    (quote(True, '开头'),), (quote(2, '确定吗？'), quote(2, '定吗'))]:
        with pytest.raises(ValueError):
            body(request, *invalid)
