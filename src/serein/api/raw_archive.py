"""Authenticated raw ingestion and lookup at the existing Bridge endpoint."""

import json

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse
from starlette.concurrency import run_in_threadpool

from ..compat import v4_raw_ingest
from ..compat.raw_archive import raw_archive
from ..compat.germany.raw_ingest import _raw_ingest_events_from_body


_INGEST_RAW = "/api/ingest-raw"


def _unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate key")
    return result


def _receive(archive, content, headers):
    media_type = headers.get("Content-Type", "").partition(";")[0].strip().lower()
    if media_type and not (media_type == "application/json" or
                           media_type.startswith("application/") and media_type.endswith("+json")):
        raise HTTPException(422, "invalid_raw_request")
    try:
        body = json.loads(content, object_pairs_hook=_unique_object)
    except (ValueError, RecursionError):
        raise HTTPException(422, "invalid_raw_request") from None
    if not isinstance(body, dict):
        raise HTTPException(422, "invalid_raw_request")
    idempotency_keys = headers.getlist("Idempotency-Key")
    if v4_raw_ingest.has_v4_intent(body, idempotency_keys):
        try:
            status, result = v4_raw_ingest.ingest(archive, body, idempotency_keys)
        except v4_raw_ingest.InvalidProjection:
            raise HTTPException(422, "invalid_projection") from None
        return JSONResponse(result, status_code=status)

    session = headers.get('X-Serein-Session-Id', '').strip()
    events = _raw_ingest_events_from_body(body, default_session_id=session, default_conversation_id=session)
    if not events:
        raise HTTPException(400, 'missing events')
    if len(events)>archive.max_ingest_batch:
        raise HTTPException(413, f'At most {archive.max_ingest_batch} original messages per request; split larger imports')
    return archive.ingest(events, source=str(body.get('source') or 'raw'))


def routes(settings, auth, *, enabled=True):
    router = APIRouter(dependencies=auth)
    if not enabled:
        @router.post(_INGEST_RAW)
        def receiver_disabled():
            raise HTTPException(404, "receiver_disabled")
        return router

    archive = raw_archive(settings)

    @router.post(_INGEST_RAW)
    async def ingest(request: Request):
        # Parse after authentication and keep malformed input out of error responses.
        return await run_in_threadpool(_receive, archive, await request.body(), request.headers)

    @router.api_route('/api/search-raw', methods=['GET', 'POST'])
    async def search(request: Request):
        params = dict(request.query_params)
        if request.method == 'POST':
            params.update(await request.json())
        return archive.search(query=str(params.get('q', params.get('query', '')) or ''),
            limit=int(params.get('limit') or 10),
            **{k: str(params.get(k) or '') for k in ('source', 'role', 'conversation_id', 'session_id', 'since', 'until')})

    return router
