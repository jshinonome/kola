import importlib

import polars as pl
import pytest

from kola import KolaError, QType, read_binary6, serialize_as_ipc_bytes6


@pytest.mark.parametrize(
    "module", ["kola", "kola.exceptions", "kola.type", "kola.util"]
)
def test_star_exports(module):
    exports = {}
    exec(f"from {module} import *", exports)
    api = importlib.import_module(module)
    for name in api.__all__:
        assert exports[name] is getattr(api, name)


def test_char_vector_preserves_raw_bytes():
    data = b"\x00\x80\xff"
    frame = serialize_as_ipc_bytes6("sync", False, data)
    assert frame[8:] == b"\x0a\x00\x03\x00\x00\x00" + data


def test_guid_alias_encodes_a_guid_vector():
    data = bytes(range(16))
    value = pl.Series("id", [data], dtype=QType.Guid)
    frame = serialize_as_ipc_bytes6("sync", False, value)
    assert frame[8:] == b"\x02\x00\x01\x00\x00\x00" + data


def test_rejects_circular_and_deep_values():
    items = []
    items.append(items)
    with pytest.raises(ValueError, match="Cyclic"):
        serialize_as_ipc_bytes6("sync", False, items)

    value = 0
    for _ in range(65):
        value = [value]
    with pytest.raises(ValueError, match="nested too deeply"):
        serialize_as_ipc_bytes6("sync", False, value)

    shared = [42]
    assert serialize_as_ipc_bytes6("sync", False, [shared, shared])


@pytest.mark.parametrize(
    ("data", "message"),
    [(b"", "Incomplete q table header"), (b"kxzipped", "compressed table footer")],
)
def test_short_table_returns_a_python_error(tmp_path, data, message):
    path = tmp_path / "short-table"
    path.write_bytes(data)
    with pytest.raises(KolaError, match=message):
        read_binary6(str(path))
