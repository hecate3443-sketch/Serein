"""Freeze server-only models for one execution; a later continuation reads updates."""
from contextvars import ContextVar
from contextlib import contextmanager
from pathlib import Path
from ..file_lock import exclusive_lock
from ..deployment import read_settings, configured_models

ACTIVE = ContextVar('event_execution_config', default=None)

# This first short-card runtime can continue exactly the f8c99a3 protocol.
# Earlier tasks have no short-card policy, and their frozen requests stay valid.
SHORT_CARD_RUNTIME = '40a7b939e2930004fc36bacaa63232dd406da5c6f98a10582ec2c0a6d2d42a21'
SHORT_CARD_PREDECESSORS = (
    'f3b3db58bdf57c42dd02906e6498fc062abbaeccee901fcebd26701cf45c1f89',  # LF
    'ca799ba00a5409a34927b9237395b5df03c2cd68a23443b93e664287b376daba',  # CRLF
)


def pipeline_lock(database):
    return exclusive_lock(str(Path(database).resolve()) + '.pipeline-execution.lock')


@contextmanager
def execution(database):
    with pipeline_lock(database):
        token = ACTIVE.set(load(database))
        try:
            yield
        finally:
            ACTIVE.reset(token)


def load(database):
    settings=read_settings(database)
    catalog={item['id']:item for item in configured_models(settings)}
    return {'revision':settings['settings_version'],'identity':settings['identity'],
            'policy':settings['pipeline'],'models':{role:catalog.get(settings['assignments'].get(role))
                for role in ('track_router','image_transcription','event_curator','event_writer')}}


def snapshot(database, batch_id):
    return ACTIVE.get() or load(database)
