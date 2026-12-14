"""Errors that tell TraceIdMiddleware how to log a client error."""

from typing import Literal

from fastapi import HTTPException

type LogFacts = dict[str, str | int | bool]
type ClientErrorLogLevel = Literal["warning", "error"]


class LoggedHTTPException(HTTPException):
    """A client error whose log line carries more than the response does.

    Attributes:
        log_facts: What is known of the rejected input, logged as key=value and
            never returned, so it must not hold any part of the input itself.
        log_level: The level to log at. A client error is logged as a warning
            unless a failure needs the attention a 5xx gets.
    """

    def __init__(
        self,
        status_code: int,
        detail: object,
        *,
        log_facts: LogFacts | None = None,
        log_level: ClientErrorLogLevel = "warning",
    ) -> None:
        super().__init__(status_code=status_code, detail=detail)
        self.log_facts = log_facts
        self.log_level = log_level
