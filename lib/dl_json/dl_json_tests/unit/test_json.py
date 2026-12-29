import json
from unittest import mock

import pytest

import dl_json


@pytest.mark.parametrize(
    ("value", "string_json", "bytes_json"),
    [
        ("foo", '"foo"', b'"foo"'),
        (1, "1", b"1"),
        (1.1, "1.1", b"1.1"),
        (True, "true", b"true"),
        (False, "false", b"false"),
        (None, "null", b"null"),
        ([1, 2, 3], "[1,2,3]", b"[1,2,3]"),
        ({"a": 1, "b": 2}, '{"a":1,"b":2}', b'{"a":1,"b":2}'),
        ({"a": [1, 2, 3], "b": {"c": 4}}, '{"a":[1,2,3],"b":{"c":4}}', b'{"a":[1,2,3],"b":{"c":4}}'),
    ],
    ids=[
        "str",
        "int",
        "float",
        "bool-true",
        "bool-false",
        "none",
        "list",
        "dict",
        "nested",
    ],
)
def test_json(
    value: dl_json.JsonSerializable,
    string_json: str,
    bytes_json: bytes,
) -> None:
    assert dl_json.dumps_bytes(value) == bytes_json
    assert dl_json.loads_bytes(bytes_json) == value
    assert dl_json.dumps_str(value) == string_json
    assert dl_json.loads_str(string_json) == value


def test_dump_float_nan() -> None:
    assert dl_json.dumps_bytes(float("nan")) == b"null"
    assert dl_json.dumps_str(float("nan")) == "null"


def test_dump_float_inf() -> None:
    assert dl_json.dumps_bytes(float("inf")) == b"null"
    assert dl_json.dumps_str(float("inf")) == "null"


def test_dump_float_neg_inf() -> None:
    assert dl_json.dumps_bytes(float("-inf")) == b"null"
    assert dl_json.dumps_str(float("-inf")) == "null"


def test_dump_str_human_readable() -> None:
    assert dl_json.dumps_str_human_readable({"a": 1, "b": 2}) == '{\n  "a": 1,\n  "b": 2\n}'


def test_compact_utf8_json() -> None:
    value = {"ключ": ["значение", "🙂"]}
    serialized = '{"ключ":["значение","🙂"]}'
    assert dl_json.dumps_str(value) == serialized
    assert dl_json.dumps_bytes(value) == serialized.encode("utf-8")
    assert dl_json.loads_bytes(bytearray(serialized, "utf-8")) == value
    assert dl_json.loads_bytes(memoryview(serialized.encode("utf-8"))) == value


def test_nested_non_finite_numbers() -> None:
    value: dl_json.JsonSerializable = {
        "NaN": [float("nan"), "NaN", {"Infinity": float("inf")}, (float("-inf"), "-Infinity")]
    }
    expected = '{"NaN":[null,"NaN",{"Infinity":null},[null,"-Infinity"]]}'
    assert dl_json.dumps_str(value) == expected
    assert dl_json.dumps_bytes(value) == expected.encode("utf-8")


@pytest.mark.parametrize(
    "value",
    ['{"value":NaN}', "[Infinity]", "[-Infinity]", "1e400", b'"\xff"', b"\xff\xfe[\x00]\x00", r'"\ud800"'],
)
def test_loads_reject_invalid_json(value: str | bytes) -> None:
    with pytest.raises(json.JSONDecodeError):
        dl_json.loads_str(value)


def test_loads_reports_decoder_recursion_as_invalid_json() -> None:
    with (
        mock.patch.object(json.JSONDecoder, "decode", side_effect=RecursionError),
        pytest.raises(json.JSONDecodeError, match="Maximum JSON nesting depth exceeded"),
    ):
        dl_json.loads_str("[]")


def test_loads_escaped_surrogate_pair() -> None:
    assert dl_json.loads_str(r'"\ud83d\ude42"') == "🙂"


def test_dumps_reject_unpaired_surrogates() -> None:
    for dump in (dl_json.dumps_str, dl_json.dumps_bytes):
        with pytest.raises(TypeError):
            dump("\ud800")
