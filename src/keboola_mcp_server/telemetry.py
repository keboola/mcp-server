"""OpenTelemetry helpers shared by the server and the router apps."""

from opentelemetry import trace


def flush_traces() -> None:
    """Exports the spans still queued by the OpenTelemetry SDK when an HTTP app shuts down.

    After its graceful shutdown uvicorn re-raises SIGTERM with the default handler. Unless Python runs as PID 1
    (where the kernel ignores that signal), the process dies by it and the SDK's atexit shutdown, which would export
    the last batch, never runs. Without the SDK (the server not started by `opentelemetry-instrument`) the API's
    provider has no `force_flush` and this is a no-op.
    """
    flush = getattr(trace.get_tracer_provider(), 'force_flush', None)
    if flush is not None:
        flush()
