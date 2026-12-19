"""Standard-library readers for uploaded CSV/JSON files and JSON REST sources."""
import csv
import codecs
import ipaddress
import json
import math
import os
import socket
from http.client import HTTPConnection, HTTPSConnection
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse, urljoin
from urllib.request import (HTTPHandler, HTTPSHandler, HTTPRedirectHandler, ProxyHandler, Request,
                            build_opener)


def _reject_json_constant(value):
    raise ValueError(f"Invalid non-finite JSON value: {value}")


def _finite_float(value):
    number = float(value)
    if not math.isfinite(number):
        _reject_json_constant(value)
    return number


def _record_list(value):
    if isinstance(value, list):
        records = value
    elif isinstance(value, dict):
        records = next(
            (value[key] for key in ("records", "items", "results", "data")
             if isinstance(value.get(key), list)),
            None)
        if records is None:
            records = [value]
    else:
        raise ValueError("JSON source must contain an object or an array of objects")
    if any(not isinstance(record, dict) for record in records):
        raise ValueError("Every JSON record must be an object")
    return records


def json_records(data):
    try:
        value = json.loads(data, parse_constant=_reject_json_constant, parse_float=_finite_float)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Invalid JSON input: {exc}") from exc
    yield from _record_list(value)


def iter_file_records(path, file_format):
    if file_format == "csv":
        with open(path, newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            if not reader.fieldnames:
                raise ValueError("CSV file must include a header row")
            if len(set(reader.fieldnames)) != len(reader.fieldnames):
                raise ValueError("CSV headers must be unique")
            for record in reader:
                if None in record:
                    raise ValueError("CSV row contains more values than its header")
                yield record
        return
    if file_format == "json":
        with open(path, "rb") as handle:
            yield from iter_json_records(handle)
        return
    raise ValueError("Unsupported dataset format")


def iter_json_records(handle):
    text_decoder = codecs.getincrementaldecoder("utf-8-sig")()
    decoder = json.JSONDecoder(parse_constant=_reject_json_constant, parse_float=_finite_float)
    buffer = ""
    eof = False

    def read_more():
        nonlocal buffer, eof
        chunk = handle.read(64 * 1024)
        if chunk:
            buffer += text_decoder.decode(chunk)
        else:
            buffer += text_decoder.decode(b"", final=True)
            eof = True

    while not buffer and not eof:
        read_more()
    probe = buffer.lstrip()
    if not probe.startswith("["):
        handle.seek(0)
        yield from json_records(handle.read())
        return
    buffer = probe[1:]
    first, expecting_value = True, True
    while True:
        buffer = buffer.lstrip()
        if not buffer and not eof:
            read_more()
            continue
        if not buffer:
            raise ValueError("JSON array ended before its closing bracket")
        if expecting_value:
            if buffer[0] == "]":
                if not first:
                    raise ValueError("JSON array cannot have a trailing comma")
                buffer = buffer[1:]
                break
            try:
                record, end = decoder.raw_decode(buffer)
            except json.JSONDecodeError as exc:
                if eof:
                    raise ValueError(f"Invalid JSON input: {exc}") from exc
                read_more()
                continue
            if not isinstance(record, dict):
                raise ValueError("Every JSON record must be an object")
            buffer = buffer[end:]
            first, expecting_value = False, False
            yield record
            continue
        if buffer[0] == ",":
            buffer = buffer[1:]
            expecting_value = True
        elif buffer[0] == "]":
            buffer = buffer[1:]
            break
        else:
            raise ValueError("Expected a comma or closing bracket in JSON array")

    while buffer.strip() == "" and not eof:
        read_more()
    if buffer.strip():
        raise ValueError("Unexpected content after JSON array")


def validate_api_url(url):
    parsed = urlparse(url)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname
            or parsed.username or parsed.password):
        raise ValueError("REST URL must be an HTTP(S) URL without embedded credentials")
    if os.environ.get("MINIFLOW_ALLOW_PRIVATE_API") == "1":
        return
    try:
        addresses = {item[4][0] for item in socket.getaddrinfo(
            parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80))}
    except OSError as exc:
        raise ValueError(f"Could not resolve REST host: {exc}") from exc
    if not addresses or any(not _public_ip(address) for address in addresses):
        raise ValueError(
            "REST URLs must resolve to public IP addresses. "
            "Set MINIFLOW_ALLOW_PRIVATE_API=1 only for trusted private APIs.")


def _public_ip(address):
    ip = ipaddress.ip_address(address)
    return ip.is_global and not (ip.is_multicast or ip.is_reserved or ip.is_unspecified)


def _connect_to_validated_ip(address, timeout, source_address):
    if os.environ.get("MINIFLOW_ALLOW_PRIVATE_API") == "1":
        return socket.create_connection(address, timeout, source_address)
    candidates = socket.getaddrinfo(*address, type=socket.SOCK_STREAM)
    if not candidates or any(not _public_ip(item[4][0]) for item in candidates):
        raise OSError("REST destination must be a public address")
    error = None
    for family, kind, protocol, _name, endpoint in candidates:
        connection = socket.socket(family, kind, protocol)
        try:
            connection.settimeout(timeout)
            if source_address:
                connection.bind(source_address)
            connection.connect(endpoint)
            return connection
        except OSError as exc:
            connection.close()
            error = exc
    raise OSError("Could not connect to a validated REST address") from error


class _PinnedHTTPConnection(HTTPConnection):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._create_connection = _connect_to_validated_ip


class _PinnedHTTPSConnection(HTTPSConnection):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._create_connection = _connect_to_validated_ip


class _PublicHTTPHandler(HTTPHandler):
    def http_open(self, req):
        return self.do_open(_PinnedHTTPConnection, req)


class _PublicHTTPSHandler(HTTPSHandler):
    def https_open(self, req):
        return self.do_open(_PinnedHTTPSConnection, req, context=self._context)


class _ValidatedRedirects(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        validate_api_url(urljoin(request.full_url, new_url))
        return super().redirect_request(
            request, response, code, message, headers, new_url)


def fetch_json_records(url, timeout=10, max_bytes=10 * 1024 * 1024):
    validate_api_url(url)
    request = Request(url, headers={"Accept": "application/json"})
    opener = build_opener(ProxyHandler({}), _PublicHTTPHandler(), _PublicHTTPSHandler(), _ValidatedRedirects())
    try:
        response_context = opener.open(request, timeout=timeout)
    except (HTTPError, URLError, OSError) as exc:
        raise ValueError(f"REST request failed: {exc}") from exc
    with response_context as response:
        content_type = response.headers.get("Content-Type", "")
        if "json" not in content_type.lower():
            raise ValueError("REST endpoint did not return a JSON content type")
        data = response.read(max_bytes + 1) if max_bytes else response.read()
    if max_bytes and len(data) > max_bytes:
        raise ValueError(f"REST response exceeds {max_bytes} bytes")
    return list(json_records(data))


def preview_records(path=None, file_format=None, records=None, limit=20):
    if records is None and file_format == "csv":
        with open(path, newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            if not reader.fieldnames:
                raise ValueError("CSV file must include a header row")
            if len(set(reader.fieldnames)) != len(reader.fieldnames):
                raise ValueError("CSV headers must be unique")
            preview = []
            for record in reader:
                if None in record:
                    raise ValueError(
                        "CSV row contains more values than its header")
                preview.append(record)
                if len(preview) >= limit:
                    break
            return reader.fieldnames, preview
    iterator = iter_file_records(path, file_format) if records is None else iter(records)
    headers, preview = [], []
    for record in iterator:
        if not isinstance(record, dict):
            raise ValueError("Every dataset record must be an object")
        for key in record:
            if not isinstance(key, str):
                raise ValueError("Dataset column names must be strings")
            if key not in headers:
                headers.append(key)
        if len(preview) < limit:
            preview.append(record)
    return headers, preview


def iter_records(path=None, file_format=None, api_records=None):
    if api_records is not None:
        yield from api_records
    else:
        yield from iter_file_records(path, file_format)


def encode_json(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False)


def decode_json(value):
    if isinstance(value, (dict, list)):
        return value
    if value is None:
        return None
    return json.loads(value)


DATABASE_SOURCES = {
    "assets.company_machines": ("hostname",),
    "warehouse.daily_attacks": ("day", "attack_type"),
    "warehouse.clean_attacks": ("ts", "src_ip", "dst_ip"),
}


def database_records(source):
    """Read a configured table through a known logical database role."""
    import db
    if not isinstance(source, str) or source not in DATABASE_SOURCES:
        raise ValueError("Unknown database source")
    role, table = source.split(".")
    ordering = ",".join(DATABASE_SOURCES[source])
    with db.connection(role) as con:
        # All identifiers come from the constants above.
        cursor = con.execute(f"SELECT * FROM {table} ORDER BY {ordering}")
        while rows := cursor.fetchmany(500):
            for row in rows:
                yield dict(row)
