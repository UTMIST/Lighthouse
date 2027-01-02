"""Exercise the private HTTP boundaries without starting a server."""
from email.message import Message
from http.client import HTTPResponse
from io import BytesIO
import os
import unittest
from unittest.mock import Mock, patch

from rollups.store import Influx, MAX_DRAIN_BYTES

EMPTY = b'{"pending":0,"oldest_pending_ns":null}'


class Response(BytesIO):
    def __init__(self, data=EMPTY, status=200, content="application/json"):
        super().__init__(data)
        self.status = status
        self.headers = Message()
        self.headers["Content-Type"] = content


class Responses(unittest.TestCase):
    def setUp(self):
        self.store = Influx.__new__(Influx)
        self.store.intake = "http://intake:4318"
        self.store.url = "http://influxdb:8181"
        self.store.token = "fixture"

    def test_only_exact_empty_or_valid_pending_drains_are_accepted(self):
        with patch("rollups.store.urlopen") as send:
            valid = Response()
            valid.headers["Content-Length"] = str(len(EMPTY))
            send.return_value = valid
            self.assertEqual(self.store.drained_through(100), 100)
            send.return_value = Response(b'{"pending":1,"oldest_pending_ns":42}')
            self.assertEqual(self.store.drained_through(100), 41)
            for response in (Response(status=202), Response(status=302), Response(content="text/plain"),
                             Response(EMPTY + b" " * MAX_DRAIN_BYTES), Response(b"{}"), Response(b"[]"),
                             Response(b'{"pending":1,"pending":0,"oldest_pending_ns":null}'),
                             Response(b'{"pending":0,"oldest_pending_ns":1,"oldest_pending_ns":null}'),
                             Response(b'{"pending":0,"oldest_pending_ns":null,"error":"unknown"}'),
                             Response(b'{"pending":false,"oldest_pending_ns":null}'),
                             Response(b'{"pending":1,"oldest_pending_ns":true}'),
                             Response(b'{"pending":1,"oldest_pending_ns":101}'),
                             Response(b'{"pending":0,"oldest_pending_ns":0}')):
                send.return_value = response
                with self.subTest(data=response.getvalue()[:80]), self.assertRaises(ValueError):
                    self.store.drained_through(100)

    def test_ambiguous_framing_or_nonempty_core_write_stops_the_reader(self):
        with patch("rollups.store.urlopen") as send:
            for pairs in [[("Content-Length", "999")], [("Content-Length", "bad")],
                          [("Content-Encoding", "gzip")],
                          [("Content-Encoding", "identity"), ("Content-Encoding", "identity")],
                          [("Content-Length", "37"), ("Content-Length", "37")],
                          [("Content-Length", "37"), ("Transfer-Encoding", "chunked")],
                          [("Content-Type", "application/json")]]:
                response = Response()
                for name, value in pairs:
                    response.headers[name] = value
                send.return_value = response
                with self.assertRaises(ValueError):
                    self.store.drained_through(100)
            for response in (Response(b"error", 204), Response(b"", 204)):
                if not response.getvalue():
                    response.headers["Content-Length"] = "5"
                send.return_value = response
                with self.assertRaises(ValueError):
                    self.store.request("/write", b"point", "text/plain", expected=204)

    def test_private_origins_never_follow_redirects_or_environment_proxies(self):
        for core in (False, True):
            # Exercise urllib's actual redirect logic against a synthetic wire response.
            wire = b"HTTP/1.1 302 Found\r\nLocation: http://elsewhere/\r\nContent-Length: 0\r\n\r\n"
            socket = Mock()
            socket.makefile.return_value = BytesIO(wire)
            redirect = HTTPResponse(socket)
            redirect.begin()
            with patch.dict(os.environ, {"http_proxy": "http://example.invalid"}), \
                    patch("http.client.HTTPConnection") as connection:
                connection.return_value.getresponse.return_value = redirect
                with self.assertRaises((OSError, RuntimeError)):
                    if core:
                        self.store.request("/write", b"point", "text/plain", expected=204)
                    else:
                        self.store.drained_through(100)
                self.assertEqual(connection.call_count, 1)
                self.assertEqual(connection.call_args.args[0], "influxdb:8181" if core else "intake:4318")
