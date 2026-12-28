"""HTTP request bounds, multipart parsing, and public error handling."""

import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path

import psycopg
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from python_multipart.exceptions import MultipartParseError
from starlette.datastructures import UploadFile
from starlette.formparsers import MultiPartException, MultiPartParser, parse_options_header
from starlette.requests import ClientDisconnect

from artifact_storage import ArtifactError, ArtifactStorage, StorageConfigurationError
from telemetry import span
from workflow import WorkflowValidationError
from workflow_spec import SemanticValidationError, UnsupportedOperationError


logger = logging.getLogger(__name__)
MULTIPART_OVERHEAD = 64 * 1024
MULTIPART_HEADER_LIMIT = 16 * 1024
UPLOAD_BODY = {
    "requestBody": {
        "required": True,
        "content": {"multipart/form-data": {"schema": {
            "type": "object", "required": ["file"],
            "properties": {"file": {"type": "string", "format": "binary"}},
        }}},
    },
}


class APIError(HTTPException):
    def __init__(self, status: int, code: str, detail: str, *, headers: dict[str, str] | None = None):
        super().__init__(status_code=status, detail=detail, headers=headers)
        self.code = code


def _integer_setting(name: str, default: int, maximum: int) -> int:
    try:
        value = int(os.environ.get(name, str(default)))
        if 0 < value <= maximum:
            return value
    except ValueError:
        pass
    raise APIError(503, "api_configuration", f"Set {name} to a positive integer at most {maximum}.")


@dataclass(frozen=True)
class SubmissionLimits:
    tasks: int
    dependencies: int
    parameter_bytes: int


def submission_limits() -> SubmissionLimits:
    return SubmissionLimits(
        _integer_setting("MEDIAQUEUE_MAX_WORKFLOW_TASKS", 64, 1000),
        _integer_setting("MEDIAQUEUE_MAX_WORKFLOW_DEPENDENCIES", 256, 10000),
        _integer_setting("MEDIAQUEUE_MAX_TASK_PARAMETER_BYTES", 8192, 1024 * 1024),
    )


def maximum_upload_bytes() -> int:
    return _integer_setting("MEDIAQUEUE_MAX_UPLOAD_BYTES", 512 * 1024**2, 100 * 1024**3)


def thumbnail_wait_seconds() -> int:
    return _integer_setting("MEDIAQUEUE_THUMBNAIL_WAIT_SECONDS", 30, 120)


def database_url() -> str:
    configured = os.environ.get("DATABASE_URL")
    if not configured:
        raise APIError(503, "database_configuration", "Set DATABASE_URL for the workflow catalog.")
    try:
        options = conninfo_to_dict(configured).get("options", "")
        return make_conninfo(configured, connect_timeout=3, options=f"{options} -c statement_timeout=8000".strip())
    except psycopg.ProgrammingError as exc:
        raise APIError(503, "database_configuration", "DATABASE_URL is invalid.") from exc


def artifact_storage() -> ArtifactStorage:
    root = os.environ.get("MEDIAQUEUE_STORAGE_ROOT")
    if not root:
        raise StorageConfigurationError("Set MEDIAQUEUE_STORAGE_ROOT to the bound catalog root")
    try:
        return ArtifactStorage(Path(root))
    except ArtifactError as exc:
        raise StorageConfigurationError("Cannot open the configured artifact root") from exc


def _body_too_large() -> APIError:
    return APIError(413, "request_too_large", "Request exceeds its configured size limit.")


def _check_content_length(request: Request, maximum: int) -> None:
    declared = request.headers.get("content-length")
    if declared is None:
        return
    if not declared.isascii() or not declared.isdecimal():
        raise APIError(400, "invalid_request", "Invalid Content-Length.")
    digits = declared.lstrip("0") or "0"
    if len(digits) > 20 or int(digits) > maximum:
        raise _body_too_large()


def _unique_object(pairs):
    values = {}
    for name, value in pairs:
        if name in values:
            raise APIError(422, "invalid_request", "JSON object keys must be unique.")
        values[name] = value
    return values


class _JSONRequest(Request):
    async def json(self):
        raw = await self.body()
        with span("api.json_decode", bytes=len(raw)):
            return json.loads(raw, object_pairs_hook=_unique_object)


class LimitedJSONRoute(APIRoute):
    """Bound JSON before FastAPI parses it, including chunked requests."""

    def get_route_handler(self):
        original = super().get_route_handler()

        async def handle(request: Request):
            maximum = _integer_setting("MEDIAQUEUE_MAX_WORKFLOW_BYTES", 256 * 1024, 4 * 1024**2)
            _check_content_length(request, maximum)
            size = 0

            async def receive():
                nonlocal size
                message = await request.receive()
                if message["type"] == "http.request":
                    size += len(message.get("body", b""))
                    if size > maximum:
                        raise _body_too_large()
                return message

            return await original(_JSONRequest(request.scope, receive))

        return handle


class _MultipartLimitExceeded(MultiPartException):
    pass


class _UploadParser(MultiPartParser):
    complete = False
    header_bytes = 0

    def _count_header_bytes(self, start: int, end: int) -> None:
        self.header_bytes += end - start
        if self.header_bytes > MULTIPART_HEADER_LIMIT:
            raise MultiPartException("Multipart headers are too large")

    def on_header_field(self, data: bytes, start: int, end: int) -> None:
        self._count_header_bytes(start, end)
        super().on_header_field(data, start, end)

    def on_header_value(self, data: bytes, start: int, end: int) -> None:
        self._count_header_bytes(start, end)
        super().on_header_value(data, start, end)

    def on_end(self) -> None:
        self.complete = True


async def upload_file(request: Request):
    """Accept exactly one file and close its spool on success or failure."""
    limit = maximum_upload_bytes()
    maximum = limit + MULTIPART_OVERHEAD
    _check_content_length(request, maximum)
    content_type, _ = parse_options_header(request.headers.get("content-type"))
    if content_type != b"multipart/form-data":
        raise APIError(400, "malformed_upload", "Send multipart form data with one file field.")

    async def chunks():
        size = 0
        try:
            async for chunk in request.stream():
                size += len(chunk)
                if size > maximum:
                    raise _MultipartLimitExceeded("Upload body is too large")
                yield chunk
        except ClientDisconnect as exc:
            raise MultiPartException("Upload ended before its final boundary") from exc
        if not parser.complete:
            raise MultiPartException("Upload ended before its final boundary")

    parser = _UploadParser(request.headers, chunks(), max_files=1, max_fields=0)
    try:
        with span("api.multipart"):
            form = await parser.parse()
    except _MultipartLimitExceeded as exc:
        raise _body_too_large() from exc
    except (MultiPartException, MultipartParseError) as exc:
        raise APIError(400, "malformed_upload", "Send exactly one complete multipart file field named file.") from exc
    except OSError as exc:
        raise APIError(503, "upload_unavailable", "Temporary upload storage is unavailable.") from exc

    try:
        field = form.get("file")
        if not isinstance(field, UploadFile) or not field.size:
            raise APIError(422, "invalid_upload", "A nonempty file field is required.")
        if field.size > limit:
            raise _body_too_large()
        yield field
    finally:
        await form.close()


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(APIError)
    async def api_error(request, exc):
        request.scope["mediaqueue.error"] = exc.code
        return JSONResponse({"code": exc.code, "detail": exc.detail}, status_code=exc.status_code, headers=exc.headers)

    @app.exception_handler(RequestValidationError)
    async def invalid_request(request, exc):
        request.scope["mediaqueue.error"] = "invalid_request"
        # Avoid echoing raw input, which can include media metadata and non-finite numbers.
        issues = [
            {"location": [str(part).encode("utf-8", "backslashreplace").decode()[:120] for part in issue["loc"]],
             "type": issue["type"]}
            for issue in exc.errors()[:16]
        ]
        return JSONResponse({"code": "invalid_request", "detail": "Request validation failed.", "issues": issues}, status_code=422)

    @app.exception_handler(WorkflowValidationError)
    @app.exception_handler(SemanticValidationError)
    async def invalid_workflow(request, exc):
        code = "invalid_graph" if isinstance(exc, WorkflowValidationError) else "invalid_workflow"
        if isinstance(exc, UnsupportedOperationError):
            code = "unsupported_operation"
        return await api_error(request, APIError(422, code, str(exc)[:512]))

    @app.exception_handler(ArtifactError)
    async def invalid_storage(request, exc):
        logger.warning("Artifact access failed", exc_info=exc)
        if isinstance(exc, StorageConfigurationError):
            return await api_error(request, APIError(503, "storage_configuration", "Artifact storage is not bound or available."))
        return await api_error(request, APIError(500, "storage_integrity", "Managed artifact storage is inconsistent."))

    @app.exception_handler(psycopg.Error)
    async def database_error(request, exc):
        logger.warning("Workflow database request failed", exc_info=exc)
        if isinstance(exc, (psycopg.OperationalError, psycopg.errors.QueryCanceled,
                            psycopg.errors.LockNotAvailable, psycopg.errors.UndefinedTable)):
            return await api_error(request, APIError(503, "database_unavailable", "The workflow database is unavailable."))
        return await api_error(request, APIError(500, "database_error", "The database could not complete the request."))
