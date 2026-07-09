import base64
import json
import random
import string
import urllib.request
import urllib.error
import urllib.parse
import time

class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def http_error_301(self, req, fp, code, msg, hdrs):
        return None
    def http_error_302(self, req, fp, code, msg, hdrs):
        return None
    def http_error_303(self, req, fp, code, msg, hdrs):
        return None
    def http_error_307(self, req, fp, code, msg, hdrs):
        return None

class KronosClientException(Exception):
    def __init__(self, code, message, body=None):
        super().__init__(f"Kronos Client Error: status={code}, message={message}, body={body}")
        self.code = code
        self.message = message
        self.body = body

class KronosClient:
    def __init__(self, endpoints, auth_token=None):
        if isinstance(endpoints, str):
            self.endpoints = [e.strip() for e in endpoints.split(",") if e.strip()]
        else:
            self.endpoints = list(endpoints)
        self.auth_token = auth_token
        self.opener = urllib.request.build_opener(NoRedirectHandler())

    def _generate_idempotency_key(self):
        return "".join(random.choices(string.ascii_letters + string.digits, k=16))

    def _request(self, method, url_path, body=None, headers=None, query_params=None, redirect_count=0):
        if redirect_count > 5:
            raise KronosClientException(307, "Too many redirect hops")

        if headers is None:
            headers = {}
        if self.auth_token:
            headers["Authorization"] = f"Bearer {self.auth_token}"

        # Convert query parameters
        qs = ""
        if query_params:
            qs = "?" + urllib.parse.urlencode({k: v for k, v in query_params.items() if v is not None})

        # Try endpoints sequentially on network error
        last_error = None
        for endpoint in self.endpoints:
            target_url = urllib.parse.urljoin(endpoint, url_path) + qs
            req = urllib.request.Request(target_url, data=body, headers=headers, method=method)

            try:
                with self.opener.open(req) as resp:
                    code = resp.status
                    resp_headers = resp.headers
                    resp_body = resp.read()

                    if code in (301, 302, 303, 307):
                        loc = resp_headers.get("Location")
                        if not loc:
                            raise KronosClientException(code, "Redirect Location header missing")
                        # Resolve relative locations
                        next_url = urllib.parse.urljoin(target_url, loc)
                        # Parse the relative path from next_url
                        parsed = urllib.parse.urlparse(next_url)
                        next_path = parsed.path
                        next_qs = parsed.query
                        next_query_params = urllib.parse.parse_qs(next_qs)
                        # Flatten parse_qs lists
                        next_query_params = {k: v[0] for k, v in next_query_params.items()}

                        # The redirect destination endpoint should be treated as a candidate
                        redirect_endpoint = f"{parsed.scheme}://{parsed.netloc}"
                        if redirect_endpoint not in self.endpoints:
                            self.endpoints.insert(0, redirect_endpoint)

                        return self._request(
                            method=method,
                            url_path=next_path,
                            body=body,
                            headers=headers,
                            query_params=next_query_params,
                            redirect_count=redirect_count + 1
                        )
                    
                    return code, resp_headers, resp_body

            except urllib.error.HTTPError as e:
                # HTTP errors (e.g. 404, 400, 410, 403, 503) might carry redirect info in headers
                code = e.code
                resp_headers = e.headers
                resp_body = e.read()

                if code in (301, 302, 303, 307):
                    loc = resp_headers.get("Location")
                    if loc:
                        next_url = urllib.parse.urljoin(target_url, loc)
                        parsed = urllib.parse.urlparse(next_url)
                        next_path = parsed.path
                        next_query_params = {k: v[0] for k, v in urllib.parse.parse_qs(parsed.query).items()}

                        redirect_endpoint = f"{parsed.scheme}://{parsed.netloc}"
                        if redirect_endpoint not in self.endpoints:
                            self.endpoints.insert(0, redirect_endpoint)

                        return self._request(
                            method=method,
                            url_path=next_path,
                            body=body,
                            headers=headers,
                            query_params=next_query_params,
                            redirect_count=redirect_count + 1
                        )

                # Return client errors directly to caller instead of failing over
                if code < 500:
                    raise KronosClientException(code, e.reason, resp_body)

                last_error = KronosClientException(code, e.reason, resp_body)
            except urllib.error.URLError as e:
                # Connection refused, timeout, dns resolution errors - failover to next endpoint
                last_error = e

        if last_error:
            raise last_error
        raise KronosClientException(500, "No endpoints available")

    def put(self, key, value, ttl=None, idempotency_key=None):
        if isinstance(value, str):
            value_bytes = value.encode("utf-8")
        else:
            value_bytes = bytes(value)

        headers = {
            "Content-Type": "application/octet-stream",
            "Idempotency-Key": idempotency_key or self._generate_idempotency_key()
        }
        query_params = {"ttl": ttl} if ttl is not None else None

        code, _, resp_body = self._request(
            method="PUT",
            url_path=f"/keys/{key}",
            body=value_bytes,
            headers=headers,
            query_params=query_params
        )
        return json.loads(resp_body.decode("utf-8"))

    def get(self, key, at=None, consistency=None):
        query_params = {}
        if at is not None:
            query_params["at"] = at
        if consistency is not None:
            query_params["consistency"] = consistency

        try:
            code, _, resp_body = self._request(
                method="GET",
                url_path=f"/keys/{key}",
                query_params=query_params
            )
            return resp_body
        except KronosClientException as e:
            if e.code == 404:
                raise KeyError(key)
            raise e

    def delete(self, key, idempotency_key=None):
        headers = {
            "Idempotency-Key": idempotency_key or self._generate_idempotency_key()
        }
        code, _, resp_body = self._request(
            method="DELETE",
            url_path=f"/keys/{key}",
            headers=headers
        )
        return json.loads(resp_body.decode("utf-8"))

    def cas(self, key, expected, value, idempotency_key=None):
        if expected is None:
            expected_b64 = ""
        elif isinstance(expected, str):
            expected_b64 = base64.b64encode(expected.encode("utf-8")).decode("utf-8")
        else:
            expected_b64 = base64.b64encode(bytes(expected)).decode("utf-8")

        if isinstance(value, str):
            value_b64 = base64.b64encode(value.encode("utf-8")).decode("utf-8")
        else:
            value_b64 = base64.b64encode(bytes(value)).decode("utf-8")

        body_dict = {"expected": expected_b64, "value": value_b64}
        body_bytes = json.dumps(body_dict).encode("utf-8")

        headers = {
            "Content-Type": "application/json",
            "Idempotency-Key": idempotency_key or self._generate_idempotency_key()
        }

        code, _, resp_body = self._request(
            method="POST",
            url_path=f"/keys/{key}/cas",
            body=body_bytes,
            headers=headers
        )
        return json.loads(resp_body.decode("utf-8"))

    def watch(self, key, rev=0, timeout_ms=5000):
        query_params = {"rev": rev, "timeoutMs": timeout_ms}
        code, _, resp_body = self._request(
            method="GET",
            url_path=f"/watch/{key}",
            query_params=query_params
        )
        return json.loads(resp_body.decode("utf-8"))

    def watch_prefix(self, prefix, rev=0, timeout_ms=5000):
        query_params = {"prefix": prefix, "rev": rev, "timeoutMs": timeout_ms}
        code, _, resp_body = self._request(
            method="GET",
            url_path="/watch",
            query_params=query_params
        )
        return json.loads(resp_body.decode("utf-8"))

    def backup(self, at, filepath):
        query_params = {"at": at}
        code, _, resp_body = self._request(
            method="GET",
            url_path="/admin/backup",
            query_params=query_params
        )
        with open(filepath, "wb") as f:
            f.write(resp_body)
