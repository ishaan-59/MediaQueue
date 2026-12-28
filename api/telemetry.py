"""Measure ASGI body handling separately from the client's final receipt."""

from time import perf_counter_ns
from uuid import UUID, uuid4

from telemetry import span


def _request_id(scope):
    for name, value in scope.get("headers", ()):
        if name == b"x-request-id" and len(value) <= 36:
            try:
                return UUID(value.decode("ascii"))
            except (UnicodeError, ValueError):
                break
    return uuid4()


class TimingMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        with span("api.request", method=scope["method"]) as timing:
            if not timing.enabled:
                await self.app(scope, receive, send)
                return
            timing.bind(request_id=_request_id(scope))
            await self._observe(scope, receive, send, timing)

    async def _observe(self, scope, receive, send, timing):
        request_bytes = response_bytes = receive_ns = 0
        status = first_send = response_ns = None
        request_complete = response_complete = disconnected = delegated = False

        async def observed_receive():
            nonlocal request_bytes, request_complete, receive_ns, disconnected
            started = perf_counter_ns()
            message = await receive()
            receive_ns += perf_counter_ns() - started
            if message["type"] == "http.request":
                request_bytes += len(message.get("body", b""))
                request_complete = not message.get("more_body", False)
            elif message["type"] == "http.disconnect" and not response_complete:
                disconnected = True
            return message

        async def observed_send(message):
            nonlocal status, first_send, response_bytes, response_complete, response_ns, disconnected, delegated
            kind = message["type"]
            if kind == "http.response.start":
                status = message["status"]
                first_send = perf_counter_ns()
            try:
                await send(message)
            except OSError:
                disconnected = True
                raise
            if kind == "http.response.body":
                response_bytes += len(message.get("body", b""))
                if not message.get("more_body", False):
                    response_complete = True
                    response_ns = perf_counter_ns() - first_send if first_send is not None else None
            elif kind == "http.response.pathsend":
                delegated = True

        try:
            await self.app(scope, observed_receive, observed_send)
        finally:
            route = scope.get("route")
            identifiers = scope.get("path_params", {})
            for key in ("workflow_id", "artifact_id"):
                if key in identifiers:
                    try:
                        timing.bind(**{key: UUID(str(identifiers[key]))})
                    except ValueError:
                        pass
            timing.set(
                route=getattr(route, "path", "unmatched"),
                http_status=status,
                request_bytes=request_bytes,
                request_complete=request_complete,
                receive_wait_ns=receive_ns,
                response_bytes=None if delegated else response_bytes,
                response_complete=response_complete,
                response_send_ns=response_ns,
                delegated=delegated,
                disconnected=disconnected,
                error_category=scope.get("mediaqueue.error")
                or (f"http_{status}" if status and status >= 400 else None),
                result=(
                    "disconnected"
                    if disconnected
                    else "delegated" if delegated else "complete" if response_complete else "incomplete"
                ),
            )
