"""One JSON object per log line, in the shape Cloud Logging understands."""

import json
import logging
import os
import sys


class JsonFormatter(logging.Formatter):
    def __init__(self, **context):
        super().__init__()
        self.context = context

    def format(self, record: logging.LogRecord) -> str:
        body = {"severity": record.levelname, "message": record.getMessage(), **self.context,
                **getattr(record, "fields", {})}
        if record.exc_info:
            body["exception"] = self.formatException(record.exc_info)
        return json.dumps(body, default=str)


def configure(service: str, **context) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service=service, **context))
    log = logging.getLogger(service)
    log.handlers, log.propagate = [handler], False
    log.setLevel(os.getenv("LOG_LEVEL", "INFO"))
