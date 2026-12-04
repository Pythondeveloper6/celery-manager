"""Record Anthropic and OpenAI SDK calls without code in the task body.

    from celery_manager.contrib import llm
    llm.instrument()             # in the worker, after celery_manager.setup()

Wraps the SDKs' message / chat-completion `create` calls (sync and async) and
feeds `record_llm_usage`: model, token counts, duration and errors. Prompts
and completions are never stored.

A streamed call (`stream=True`) returns a wrapper around the SDK's stream
that passes every event through and records once, when the stream is
exhausted, closed or left as a context manager, with the token counts the
events carried (for OpenAI, pass `stream_options={"include_usage": True}`
to get them). A stream that is never consumed is recorded when it is
garbage-collected, with the counts seen so far. The SDKs' `.stream()`
helper managers are not wrapped; call `record_llm_usage` with the final
message for those.
"""
from __future__ import annotations

import importlib
import time

_patched: list[tuple[type, str, object]] = []

_TARGETS = {
    "anthropic": (("anthropic.resources.messages", "Messages", False),
                  ("anthropic.resources.messages", "AsyncMessages", True)),
    "openai": (("openai.resources.chat.completions", "Completions", False),
               ("openai.resources.chat.completions", "AsyncCompletions", True)),
}


def _record(provider, kwargs, started, response=None, error=None):
    from celery_manager.llm import record_llm_usage
    record_llm_usage(kwargs.get("model"), provider=provider,
                     response=None if error is not None else response,
                     duration_ms=(time.perf_counter() - started) * 1000,
                     status="error" if error is not None else "ok")


_USAGE_KEYS = ("input_tokens", "output_tokens", "cache_read_input_tokens", "cache_creation_input_tokens",
               "prompt_tokens", "completion_tokens", "prompt_tokens_details")


class _StreamUsage:
    """Token counts gathered from a stream's events: Anthropic's
    `message_start` / `message_delta` and tool-use blocks, OpenAI's final
    chunk with `usage` (sent with `stream_options={"include_usage": True}`)."""

    def __init__(self, provider, kwargs, started):
        self.provider, self.kwargs, self.started = provider, kwargs, started
        self.model = kwargs.get("model")
        self.usage: dict = {}
        self.tool_calls = 0
        self.tool_indexes: set = set()
        self.done = False

    def observe(self, event) -> None:
        try:
            from celery_manager.llm import _get
            message = _get(event, "message")
            for source in (_get(message, "usage"), _get(event, "usage")):
                for key in _USAGE_KEYS:
                    value = _get(source, key)
                    if value is not None:
                        self.usage[key] = value
            self.model = _get(message, "model") or _get(event, "model") or self.model
            if _get(_get(event, "content_block"), "type") == "tool_use":
                self.tool_calls += 1
            for choice in _get(event, "choices") or ():
                for call in _get(_get(choice, "delta"), "tool_calls") or ():
                    self.tool_indexes.add(_get(call, "index"))
        except Exception:  # noqa: BLE001, S110 - an odd event must not break the caller's stream
            pass

    def finish(self, error=None) -> None:
        if self.done:
            return
        self.done = True
        from celery_manager.llm import record_llm_usage, usage_from_response
        found = usage_from_response({"model": self.model, "usage": self.usage}) if self.usage else {}
        record_llm_usage(self.model, provider=self.provider,
                         input_tokens=found.get("input_tokens"), output_tokens=found.get("output_tokens"),
                         cache_read_tokens=found.get("cache_read_tokens"),
                         cache_write_tokens=found.get("cache_write_tokens"),
                         tool_calls=self.tool_calls + len(self.tool_indexes),
                         duration_ms=(time.perf_counter() - self.started) * 1000,
                         status="error" if error is not None else "ok")


class _Stream:
    """Wraps a streamed response: passes every event through and records
    usage once, when the stream is exhausted, closed, left as a context
    manager, or collected unconsumed (then with the tokens seen so far)."""

    def __init__(self, stream, usage: _StreamUsage):
        self._cm_stream, self._cm_usage = stream, usage

    def __iter__(self):
        return self

    def __next__(self):
        try:
            event = next(self._cm_stream)
        except StopIteration:
            self._cm_usage.finish()
            raise
        except Exception as exc:
            self._cm_usage.finish(exc)
            raise
        self._cm_usage.observe(event)
        return event

    def __enter__(self):
        enter = getattr(self._cm_stream, "__enter__", None)
        if enter is not None:
            enter()
        return self

    def __exit__(self, *exc):
        self._cm_usage.finish(exc[1])
        leave = getattr(self._cm_stream, "__exit__", None)
        return leave(*exc) if leave is not None else None

    def close(self):
        self._cm_usage.finish()
        close = getattr(self._cm_stream, "close", None)
        if close is not None:
            close()

    def __getattr__(self, name):
        if name.startswith("_cm_"):
            raise AttributeError(name)
        return getattr(self._cm_stream, name)

    def __del__(self):
        try:
            self._cm_usage.finish()
        except Exception:  # noqa: BLE001, S110 - never raise from a finaliser
            pass


class _AsyncStream(_Stream):
    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            event = await self._cm_stream.__anext__()
        except StopAsyncIteration:
            self._cm_usage.finish()
            raise
        except Exception as exc:
            self._cm_usage.finish(exc)
            raise
        self._cm_usage.observe(event)
        return event

    async def __aenter__(self):
        enter = getattr(self._cm_stream, "__aenter__", None)
        if enter is not None:
            await enter()
        return self

    async def __aexit__(self, *exc):
        self._cm_usage.finish(exc[1])
        leave = getattr(self._cm_stream, "__aexit__", None)
        return await leave(*exc) if leave is not None else None

    async def close(self):
        self._cm_usage.finish()
        close = getattr(self._cm_stream, "close", None)
        if close is not None:
            result = close()
            if hasattr(result, "__await__"):
                await result


def _wrap_stream(response, provider, kwargs, started, is_async):
    usage = _StreamUsage(provider, kwargs, started)
    if is_async:
        if hasattr(response, "__anext__"):
            return _AsyncStream(response, usage)
    elif hasattr(response, "__next__") or hasattr(response, "__iter__"):
        if not hasattr(response, "__next__"):
            response = iter(response)
        return _Stream(response, usage)
    usage.finish()
    return response


def _wrap(cls, provider, is_async):
    original = cls.create
    if is_async:
        async def create(self, *args, **kwargs):
            started = time.perf_counter()
            try:
                response = await original(self, *args, **kwargs)
            except Exception as exc:
                _record(provider, kwargs, started, error=exc)
                raise
            if kwargs.get("stream"):
                return _wrap_stream(response, provider, kwargs, started, True)
            _record(provider, kwargs, started, response=response)
            return response
    else:
        def create(self, *args, **kwargs):
            started = time.perf_counter()
            try:
                response = original(self, *args, **kwargs)
            except Exception as exc:
                _record(provider, kwargs, started, error=exc)
                raise
            if kwargs.get("stream"):
                return _wrap_stream(response, provider, kwargs, started, False)
            _record(provider, kwargs, started, response=response)
            return response
    cls.create = create
    _patched.append((cls, "create", original))


def instrument(anthropic: bool = True, openai: bool = True) -> list[str]:
    """Patch the installed SDKs once per process. Returns what was patched."""
    done = []
    for provider, wanted in (("anthropic", anthropic), ("openai", openai)):
        if not wanted or any(p[0].__module__.startswith(provider) for p in _patched):
            continue
        try:
            for module_name, class_name, is_async in _TARGETS[provider]:
                _wrap(getattr(importlib.import_module(module_name), class_name), provider, is_async)
        except (ImportError, AttributeError):
            continue
        done.append(provider)
    return done


def uninstrument() -> None:
    while _patched:
        cls, name, original = _patched.pop()
        setattr(cls, name, original)
