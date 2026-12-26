import contextlib
import logging
import os
import socket
import time
from collections.abc import Callable
from typing import Any, TypeVar

with contextlib.suppress(ImportError):  # Module not available when building docs
    from kola.kola import KolaConnector, KolaIOError

logger = logging.getLogger("kola")
T = TypeVar("T")


class Q(object):
    def __init__(
        self,
        host: str,
        port: int,
        user: str = "",
        passwd: str = "",
        enable_tls: bool = False,
        retries: int = 0,
        timeout: int = 0,
        max_message_bytes: int = 256 * 1024 * 1024,
        *,
        first_arg_as_symbol: bool = False,
    ):
        if not user:
            try:
                user = os.getlogin()
            except Exception:
                user = "unknown"
        if (not host) or host == socket.gethostname():
            host = "127.0.0.1"
        self.host = host
        self.port = port
        self.user = user
        self.retries = retries
        self._first_arg_as_symbol = first_arg_as_symbol
        self.q = KolaConnector(
            host, port, user, passwd, enable_tls, timeout, 5, max_message_bytes
        )

    def connect(self):
        self.q.connect()

    def disconnect(self):
        self.q.shutdown()

    def _retry_io(self, operation: Callable[[], T]) -> T:
        attempt = 0
        while True:
            try:
                return operation()
            except KolaIOError as error:
                if attempt >= self.retries:
                    raise
                delay = 2**attempt
                logger.info(
                    "IPC connection or receive failed (%s), retrying in %s seconds",
                    error,
                    delay,
                )
                time.sleep(delay)
                attempt += 1

    def sync(self, expr: str, *args, as_symbol: bool | None = None) -> Any:
        if as_symbol is None:
            as_symbol = self._first_arg_as_symbol
        if self.retries > 0:
            self._retry_io(self.connect)
        # A lost response doesn't tell us whether q executed the request.
        return self.q.sync(expr, *args, as_symbol=as_symbol)

    def asyn(self, expr: str, *args, as_symbol: bool | None = None) -> None:
        if as_symbol is None:
            as_symbol = self._first_arg_as_symbol
        if self.retries > 0:
            self._retry_io(self.connect)
        self.q.asyn(expr, *args, as_symbol=as_symbol)

    def receive(self) -> Any:
        reconnect = False

        def receive_from_connection():
            nonlocal reconnect
            if reconnect:
                self.connect()
            reconnect = True
            return self.q.receive()

        return self._retry_io(receive_from_connection)
