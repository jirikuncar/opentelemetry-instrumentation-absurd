"""Tests for `AbsurdInstrumentor`, following the OpenTelemetry instrumentation test pattern.

Each test drives the public `AbsurdInstrumentor().instrument()` API and asserts on the spans
collected by an `InMemorySpanExporter` (the same primitive `opentelemetry.test.TestBase` sets up),
using its own `TracerProvider` passed straight to `instrument(tracer_provider=...)` so the global
provider is never touched. `AsyncAbsurd`'s Postgres connection is mocked, so no database is needed:
the point under test is span creation and W3C trace-context propagation through the task `headers`,
not Absurd's SQL.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest
from absurd_sdk import AsyncAbsurd
from opentelemetry.propagate import get_global_textmap, set_global_textmap
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

from opentelemetry.instrumentation.absurd import CARRIER_KEYWORD, AbsurdInstrumentor

pytestmark = pytest.mark.anyio


@pytest.fixture(autouse=True)
def _w3c_propagator() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction]
    """Use the plain W3C propagator, isolating these tests from any globally configured one.

    The instrumentor injects/extracts through the global text-map propagator (the OTel idiom); the
    OTel test pattern runs without a host observability SDK installed, so pin the standard W3C
    `traceparent` propagator for deterministic, host-agnostic assertions.
    """
    previous = get_global_textmap()
    set_global_textmap(TraceContextTextMapPropagator())
    yield
    set_global_textmap(previous)


_TASK_ID = UUID('11111111-1111-1111-1111-111111111111')
_RUN_ID = UUID('22222222-2222-2222-2222-222222222222')


@pytest.fixture
def exporter() -> InMemorySpanExporter:
    return InMemorySpanExporter()


@pytest.fixture
def tracer_provider(exporter: InMemorySpanExporter) -> TracerProvider:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return provider


@pytest.fixture
def instrument(tracer_provider: TracerProvider) -> Iterator[None]:
    instrumentor = AbsurdInstrumentor()
    instrumentor.instrument(tracer_provider=tracer_provider)
    yield
    instrumentor.uninstrument()


def _mock_absurd(queue: str = 'workflows') -> tuple[AsyncAbsurd, MagicMock]:
    """An `AsyncAbsurd` whose connection is mocked so `spawn()` returns a canned row, no DB."""
    cursor = MagicMock()
    cursor.execute = AsyncMock()
    cursor.fetchone = AsyncMock(return_value={'task_id': _TASK_ID, 'run_id': _RUN_ID, 'attempt': 1})
    conn = MagicMock()
    conn.cursor.return_value = cursor
    return AsyncAbsurd(conn, queue_name=queue), cursor


def _persisted_headers(cursor: MagicMock) -> dict[str, Any]:
    """The `headers` object `spawn()` serialized into the `absurd.spawn_task` options argument."""
    options = json.loads(cursor.execute.call_args.args[1][3])
    return options['headers']


def _span(spans: tuple[ReadableSpan, ...], name: str) -> ReadableSpan:
    matches = [s for s in spans if s.name == name]
    assert len(matches) == 1, f'expected one {name!r} span, got {[s.name for s in spans]}'
    return matches[0]


@pytest.mark.usefixtures('instrument')
async def test_spawn_opens_client_span_and_injects_context(exporter: InMemorySpanExporter) -> None:
    """`spawn()` opens a CLIENT span and writes the trace carrier into the task headers."""
    absurd, cursor = _mock_absurd()

    result = await absurd.spawn('report', {'value': 7}, queue='workflows', idempotency_key='run-1')

    assert result == {'task_id': _TASK_ID, 'run_id': _RUN_ID, 'attempt': 1}
    client = _span(exporter.get_finished_spans(), 'report')
    assert client.kind is SpanKind.CLIENT
    assert client.attributes is not None
    assert client.attributes['absurd.task.name'] == 'report'
    assert client.attributes['absurd.queue'] == 'workflows'
    assert client.attributes['absurd.task.idempotency_key'] == 'run-1'
    assert client.attributes['absurd.task.id'] == str(_TASK_ID)
    assert client.attributes['absurd.run.id'] == str(_RUN_ID)

    # The carrier persisted on the task points at the CLIENT span, so a worker can parent to it.
    carrier = _persisted_headers(cursor)[CARRIER_KEYWORD]
    assert client.context is not None
    _version, trace_id, span_id, _flags = carrier['traceparent'].split('-')
    assert int(trace_id, 16) == client.context.trace_id
    assert int(span_id, 16) == client.context.span_id


@pytest.mark.usefixtures('instrument')
async def test_spawn_without_queue_uses_client_default_and_preserves_headers(
    exporter: InMemorySpanExporter,
) -> None:
    """A registered task can spawn without an explicit queue, and caller headers survive injection."""
    absurd, cursor = _mock_absurd(queue='workflows')
    absurd.register_task(name='report')(_noop_handler)

    await absurd.spawn('report', {}, headers={'x-caller': 'ui'})

    client = _span(exporter.get_finished_spans(), 'report')
    assert client.attributes is not None
    assert client.attributes['absurd.queue'] == 'workflows'
    # No idempotency key was given, so the optional attribute is omitted rather than set to None.
    assert 'absurd.task.idempotency_key' not in client.attributes
    headers = _persisted_headers(cursor)
    assert headers['x-caller'] == 'ui'
    assert 'traceparent' in headers[CARRIER_KEYWORD]


@pytest.mark.usefixtures('instrument')
async def test_spawn_and_run_share_one_distributed_trace(
    exporter: InMemorySpanExporter, tracer_provider: TracerProvider
) -> None:
    """Spawning inside a span and then running the registered handler yields one linked trace."""
    absurd, cursor = _mock_absurd()
    observed: dict[str, Any] = {}

    async def handler(params: dict[str, Any], _ctx: Any) -> None:
        observed['params'] = params

    absurd.register_task(name='report')(handler)
    wrapped = absurd._registry['report']['handler']  # pyright: ignore[reportPrivateUsage]

    tracer = tracer_provider.get_tracer('test')
    with tracer.start_as_current_span('trigger') as trigger:
        trigger_context = trigger.get_span_context()
        await absurd.spawn('report', {'value': 7}, queue='workflows', idempotency_key='run-1')

    # Hand the persisted headers to the handler the way Absurd hands back `ctx.headers`.
    ctx = SimpleNamespace(
        headers=_persisted_headers(cursor), task_id=_TASK_ID, _task={'attempt': 1}, _queue_name='workflows'
    )
    await wrapped({'value': 7}, ctx)

    assert observed['params'] == {'value': 7}
    spans = exporter.get_finished_spans()
    client = _span(spans, 'report')
    server = _span(spans, 'running:report')
    assert client.kind is SpanKind.CLIENT
    assert server.kind is SpanKind.SERVER

    assert client.context is not None and server.context is not None
    assert client.context.trace_id == trigger_context.trace_id
    assert server.context.trace_id == trigger_context.trace_id
    # trigger -> spawn (CLIENT) -> run (SERVER): the durable run is linked back to its spawner.
    assert client.parent is not None and client.parent.span_id == trigger_context.span_id
    assert server.parent is not None and server.parent.span_id == client.context.span_id

    assert server.attributes is not None
    assert server.attributes['absurd.task.name'] == 'report'
    assert server.attributes['absurd.task.id'] == str(_TASK_ID)
    assert server.attributes['absurd.task.attempt'] == 1
    assert server.attributes['absurd.queue'] == 'workflows'


@pytest.mark.usefixtures('instrument')
async def test_run_without_propagated_context_starts_its_own_trace(exporter: InMemorySpanExporter) -> None:
    """A task with no carrier (e.g. spawned before instrumentation) still runs in a SERVER span."""
    absurd, _cursor = _mock_absurd()
    absurd.register_task(name='report')(_noop_handler)
    wrapped = absurd._registry['report']['handler']  # pyright: ignore[reportPrivateUsage]

    ctx = SimpleNamespace(headers={}, task_id=_TASK_ID, _task={'attempt': 2}, _queue_name='workflows')
    await wrapped({}, ctx)

    server = _span(exporter.get_finished_spans(), 'running:report')
    assert server.kind is SpanKind.SERVER
    assert server.parent is None
    assert server.attributes is not None
    assert server.attributes['absurd.task.attempt'] == 2


async def test_uninstrument_restores_original_methods(tracer_provider: TracerProvider) -> None:
    """`uninstrument()` puts the original `spawn`/`register_task` back on the class."""
    original_spawn = AsyncAbsurd.spawn
    original_register = AsyncAbsurd.register_task

    instrumentor = AbsurdInstrumentor()
    instrumentor.instrument(tracer_provider=tracer_provider)
    assert AsyncAbsurd.spawn is not original_spawn
    instrumentor.uninstrument()

    assert AsyncAbsurd.spawn is original_spawn
    assert AsyncAbsurd.register_task is original_register


async def _noop_handler(_params: dict[str, Any], _ctx: Any) -> None:
    return None
