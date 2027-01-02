"""Synchronous HTTP acknowledgements for the private, pinned storage path."""
from contextlib import closing
from http.client import HTTPConnection
import json
import re
from urllib.parse import urlsplit

MAX_ACK = 4096


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate acknowledgement field")
    return result


def check_framing(response, *, empty=False):
    lengths = response.headers.get_all("Content-Length", [])
    transfer = response.headers.get_all("Transfer-Encoding", [])
    if (len(lengths) > 1 or lengths and not re.fullmatch(r"[0-9]{1,19}", lengths[0]) or
            transfer and (lengths or len(transfer) != 1 or transfer[0].lower() != "chunked")):
        raise OSError("ambiguous acknowledgement framing")
    if empty and (transfer or lengths and int(lengths[0]) or response.read(1)):
        raise OSError("expected empty Core acknowledgement")


def check_collector(response):
    encodings = response.headers.get_all("Content-Encoding", ["identity"])
    if (response.status != 200 or len(response.headers.get_all("Content-Type", [])) != 1 or
            len(encodings) != 1 or encodings[0].lower() != "identity" or
            response.headers.get_content_type() != "application/json"):
        raise OSError("unexpected Collector response")
    check_framing(response)
    length = response.length
    data = response.read(MAX_ACK + 1)
    if len(data) > MAX_ACK or (length is not None and len(data) != length):
        raise OSError("invalid Collector response length")
    try:
        ack = json.loads(data.decode("utf-8"), object_pairs_hook=unique_object)
    except (ValueError, RecursionError):
        raise OSError("invalid Collector JSON") from None
    if not isinstance(ack, dict) or ack.keys() - {"partialSuccess"}:
        raise OSError("invalid Collector acknowledgement")
    partial = ack.get("partialSuccess", {})
    if (not isinstance(partial, dict)
            or partial.keys() - {"rejectedLogRecords", "errorMessage"}
            or not isinstance(partial.get("errorMessage", ""), str)):
        raise OSError("invalid Collector partial success")
    count = partial.get("rejectedLogRecords", 0)
    if not ((type(count) is int and count == 0) or count == "0"):
        raise OSError("unconfirmed Collector batch")


def send(url, data, *, core_token=None):
    # Private Compose origins only. Do not follow redirects or inherit proxies.
    target = urlsplit(url)
    core = core_token is not None
    headers = {"Content-Type": "text/plain" if core else "application/json"}
    if core:
        headers["Authorization"] = "Bearer " + core_token
    path = target.path + ("?" + target.query if target.query else "")
    with closing(HTTPConnection(target.hostname, target.port, timeout=5 if core else 8)) as client:
        client.request("POST", path, data, headers)
        with client.getresponse() as response:
            if core:
                if response.status != 204:
                    raise OSError("Core did not confirm the write")
                check_framing(response, empty=True)
            else:
                check_collector(response)
