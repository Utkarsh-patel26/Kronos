import base64
import json
import unittest
from unittest.mock import patch, MagicMock
from io import BytesIO
import urllib.error

from kronos import KronosClient, KronosClientException

class TestKronosClientMock(unittest.TestCase):
    @patch('urllib.request.OpenerDirector.open')
    def test_put(self, mock_open):
        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.read.return_value = b'{"status":"committed","index":5}'
        mock_response.__enter__.return_value = mock_response
        mock_open.return_value = mock_response

        client = KronosClient("http://localhost:8081")
        res = client.put("x", "hello")
        self.assertEqual(res["status"], "committed")
        self.assertEqual(res["index"], 5)

        req = mock_open.call_args[0][0]
        self.assertEqual(req.method, "PUT")
        self.assertEqual(req.get_header("Content-type"), "application/octet-stream")
        self.assertEqual(req.data, b"hello")

    @patch('urllib.request.OpenerDirector.open')
    def test_get(self, mock_open):
        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.read.return_value = b"value_bytes"
        mock_response.__enter__.return_value = mock_response
        mock_open.return_value = mock_response

        client = KronosClient("http://localhost:8081")
        val = client.get("x")
        self.assertEqual(val, b"value_bytes")

        req = mock_open.call_args[0][0]
        self.assertEqual(req.method, "GET")

    @patch('urllib.request.OpenerDirector.open')
    def test_get_not_found(self, mock_open):
        mock_error = urllib.error.HTTPError(
            url="http://localhost:8081/keys/missing",
            code=404,
            msg="Not Found",
            hdrs={},
            fp=BytesIO(b'{"error":"not found"}')
        )
        mock_open.side_effect = mock_error

        client = KronosClient("http://localhost:8081")
        with self.assertRaises(KeyError):
            client.get("missing")

    @patch('urllib.request.OpenerDirector.open')
    def test_cas(self, mock_open):
        mock_response = MagicMock()
        mock_response.status = 200
        mock_response.read.return_value = b'{"status":"committed","index":6}'
        mock_response.__enter__.return_value = mock_response
        mock_open.return_value = mock_response

        client = KronosClient("http://localhost:8081")
        res = client.cas("x", "old_val", "new_val")
        self.assertEqual(res["status"], "committed")

        req = mock_open.call_args[0][0]
        self.assertEqual(req.method, "POST")
        self.assertEqual(req.get_header("Content-type"), "application/json")
        body = json.loads(req.data.decode("utf-8"))
        self.assertEqual(body["expected"], base64.b64encode(b"old_val").decode("utf-8"))
        self.assertEqual(body["value"], base64.b64encode(b"new_val").decode("utf-8"))

    @patch('urllib.request.OpenerDirector.open')
    def test_redirect_307(self, mock_open):
        mock_redirect = urllib.error.HTTPError(
            url="http://localhost:8081/keys/x",
            code=307,
            msg="Temporary Redirect",
            hdrs={"Location": "http://localhost:8082/keys/x"},
            fp=BytesIO(b'{"error":"not leader"}')
        )
        mock_ok = MagicMock()
        mock_ok.status = 200
        mock_ok.read.return_value = b'{"status":"committed","index":7}'
        mock_ok.__enter__.return_value = mock_ok

        mock_open.side_effect = [mock_redirect, mock_ok]

        client = KronosClient("http://localhost:8081")
        res = client.put("x", "val")
        self.assertEqual(res["index"], 7)
        self.assertIn("http://localhost:8082", client.endpoints)

if __name__ == '__main__':
    unittest.main()
