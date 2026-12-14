import contextvars
from logging import getLogger

from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware

from app.config import config

logger = getLogger(__name__)

_CLIENT_ERROR_LOG_LEVELS = frozenset({"warning", "error"})

ctx_trace_id = contextvars.ContextVar("trace_id")
ctx_request = contextvars.ContextVar("request")
ctx_response = contextvars.ContextVar("response")


# Inbound HTTP requests on the platform will have a `x-cdp-request-id` header.
# This can be used to follow a single request across multiple services.
# TraceIdMiddleware handles extracting the tracing header and persisting it
# for the duration of the request in the ContextVar `ctx_trace_id`.
class TraceIdMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        req_trace_id = request.headers.get(config.tracing_header, None)
        if req_trace_id:
            ctx_trace_id.set(req_trace_id)

        ctx_request.set({"url": str(request.url), "method": request.method})

        response = await call_next(request)
        ctx_response.set({"status_code": response.status_code})

        if response.status_code >= 400:
            level = "warning" if response.status_code < 500 else "error"
            # A route can raise a client error to "error" where its failures
            # need the attention a 5xx gets. It cannot lower a 5xx, and only
            # the levels below are honoured, so a typo cannot turn a client
            # error into a 500 here.
            requested = getattr(request.state, "error_log_level", None)
            if response.status_code < 500 and requested in _CLIENT_ERROR_LOG_LEVELS:
                level = requested
            detail = getattr(request.state, "error_detail", None)
            facts = getattr(request.state, "error_log_facts", None)
            msg = "HTTP %d: %s %s" + (" - %s" if detail else "")
            args = (response.status_code, request.method, request.url.path)
            if detail:
                args = (*args, detail)
            # Facts a route gathered about the rejected input, as key=value.
            if facts:
                msg += " [%s]"
                args = (*args, " ".join(f"{k}={v}" for k, v in facts.items()))
            getattr(logger, level)(msg, *args)

        return response
