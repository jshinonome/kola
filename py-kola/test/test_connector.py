from unittest.mock import Mock, call

import pytest

from kola import KolaError, KolaIOError, Q
from kola.kola import KolaConnector


def test_async_call_propagates_connection_error():
    connector = KolaConnector("localhost", 5000, "", "", False, 0, 4)

    with pytest.raises(KolaError, match="IPC capability"):
        connector.asyn("1+1")


@pytest.mark.parametrize("method", ["sync", "asyn"])
@pytest.mark.parametrize("default_as_symbol", [False, True])
def test_request_can_override_connection_symbol_default(method, default_as_symbol):
    conn = Q("localhost", 5000, first_arg_as_symbol=default_as_symbol)
    conn.q = Mock()
    send = getattr(conn, method)

    send("lookup", 7)
    send("lookup", 7, as_symbol=not default_as_symbol)
    send("lookup", 7)

    assert getattr(conn.q, method).call_args_list == [
        call("lookup", 7, as_symbol=default_as_symbol),
        call("lookup", 7, as_symbol=not default_as_symbol),
        call("lookup", 7, as_symbol=default_as_symbol),
    ]


@pytest.mark.parametrize("method", ["sync", "asyn"])
@pytest.mark.parametrize("as_symbol", [False, True])
def test_does_not_replay_query_after_an_io_error(method, as_symbol, monkeypatch):
    conn = Q("localhost", 5000, retries=2)
    conn.q = Mock()
    operation = getattr(conn.q, method)
    operation.side_effect = KolaIOError("connection lost after transmission")
    backoff = Mock()
    monkeypatch.setattr("kola.q.time.sleep", backoff)

    with pytest.raises(KolaIOError, match="connection lost"):
        getattr(conn, method)("update", as_symbol=as_symbol)

    conn.q.connect.assert_called_once()
    operation.assert_called_once_with("update", as_symbol=as_symbol)
    backoff.assert_not_called()


def test_retry_count_is_additional_connection_attempts(monkeypatch):
    conn = Q("localhost", 5000, retries=1)
    conn.q = Mock()
    conn.q.connect.side_effect = KolaIOError("unreachable")
    backoff = Mock()
    monkeypatch.setattr("kola.q.time.sleep", backoff)

    with pytest.raises(KolaIOError, match="unreachable"):
        conn.sync("update")

    assert conn.q.connect.call_count == 2
    conn.q.sync.assert_not_called()
    backoff.assert_called_once_with(1)


def test_receive_can_retry_a_failed_reconnect(monkeypatch):
    conn = Q("localhost", 5000, retries=2)
    conn.q = Mock()
    conn.q.receive.side_effect = [KolaIOError("receive failed"), 42]
    conn.q.connect.side_effect = [KolaIOError("first reconnect failed"), None]
    backoff = Mock()
    monkeypatch.setattr("kola.q.time.sleep", backoff)

    assert conn.receive() == 42
    assert conn.q.receive.call_count == 2
    assert conn.q.connect.call_count == 2
    assert backoff.call_args_list == [call(1), call(2)]
