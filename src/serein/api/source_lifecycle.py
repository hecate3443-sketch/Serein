"""Strict, authenticated transport for the opt-in host receiver."""

import json
import logging
import sqlite3
import time

from fastapi import APIRouter, HTTPException, Request, Response
from starlette.concurrency import run_in_threadpool

from ..core.store import digest, encode
from ..source_lifecycle import LifecycleError, parse_request, record


MAX_REQUEST_BYTES = 4096
LOG = logging.getLogger(__name__)


def routes(settings, auth):
    router = APIRouter(dependencies=auth)

    @router.post("/v1/host/source-lifecycle")
    async def source_lifecycle(request: Request):
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > MAX_REQUEST_BYTES:
                raise HTTPException(413, "request_too_large")
            body.extend(chunk)
        try:
            command = parse_request(body)
        except LifecycleError as error:
            raise HTTPException(error.status, error.reason) from None

        start = time.monotonic()
        short_id = digest(encode([command["source"], command["operation_id"]]))[:12]
        affected = 0
        outcome = "cleanup_unavailable"
        try:
            receipt, replayed = await run_in_threadpool(record, settings, command)
            affected = len(json.loads(receipt)["affected_document_ids"])
            outcome = "replayed" if replayed else "recorded"
            return Response(receipt, media_type="application/json", headers={"Cache-Control": "no-store"})
        except LifecycleError as error:
            outcome = error.reason
            raise HTTPException(error.status, error.reason) from None
        except (OSError, sqlite3.Error, RuntimeError, ValueError, KeyError, TypeError):
            raise HTTPException(503, "cleanup_unavailable") from None
        finally:
            LOG.info("operation=%s action=%s outcome=%s affected=%d elapsed_ms=%d",
                     short_id, command["action"], outcome, affected, (time.monotonic() - start) * 1000)

    return router
