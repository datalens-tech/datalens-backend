import json
import math
import re
import typing

import dl_json.types as json_types

_compact_encoder = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"), allow_nan=False)
_non_finite_encoder = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"))
_string_or_non_finite = re.compile(r'"(?:[^"\\]|\\.)*"|NaN|[-]?Infinity')


def _encode(obj: json_types.JsonSerializable) -> str:
    try:
        return _compact_encoder.encode(obj)
    except ValueError:
        # match quoted strings as a unit so their contents are preserved
        encoded = _non_finite_encoder.encode(obj)
        return _string_or_non_finite.sub(
            lambda match: match[0] if match[0].startswith('"') else "null",
            encoded,
        )


def dumps_bytes(obj: json_types.JsonSerializable) -> bytes:
    try:
        return _encode(obj).encode("utf-8")
    except UnicodeEncodeError as error:
        raise TypeError("JSON strings must contain valid UTF-8") from error


def dumps_str(obj: json_types.JsonSerializable) -> str:
    return dumps_bytes(obj).decode("utf-8")


def _reject_constant(value: str) -> typing.NoReturn:
    raise json.JSONDecodeError("Invalid JSON constant", value, 0)


def _parse_finite_float(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise json.JSONDecodeError("JSON number is out of range", value, 0)
    return number


_strict_decoder = json.JSONDecoder(parse_constant=_reject_constant, parse_float=_parse_finite_float)


def loads_str(obj: str | bytes | bytearray | memoryview) -> typing.Any:
    try:
        if isinstance(obj, str):
            obj.encode("utf-8")
        elif isinstance(obj, (bytes, bytearray, memoryview)):
            obj = bytes(obj).decode("utf-8")
        else:
            raise json.JSONDecodeError("Expected str, bytes, bytearray or memoryview", "", 0)
        result = _strict_decoder.decode(obj)
        if "\\u" in obj:
            # check that escaped Unicode also decodes to valid UTF-8
            _compact_encoder.encode(result).encode("utf-8")
    except UnicodeError as error:
        raise json.JSONDecodeError("Invalid UTF-8", "", 0) from error
    except RecursionError as error:
        raise json.JSONDecodeError("Maximum JSON nesting depth exceeded", "", 0) from error
    return result


loads_bytes = loads_str


def dumps_str_human_readable(obj: json_types.JsonSerializable) -> str:
    return json.dumps(obj, indent=2)
