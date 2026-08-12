"""Transport — Connect-over-httpx client for Sentinel's decision endpoint.

Go analog of sdk/go/client/transport.go.

Connect is the right transport for the same reasons as the Go and TypeScript references:
it is built directly on HTTP/1.1 (stdlib-equivalent), which is exactly the "stdlib host
language" issue #33 names.

connectrpc (the real Connect library for Python, 0.11.1 on PyPI) requires Python >=3.10,
incompatible with this SDK's 3.9 floor. A hand-written httpx transport is the pragmatic
choice: it issues a POST with ``Content-Type: application/proto`` and
``Connect-Protocol-Version: 1``, encodes the request as raw protobuf bytes, and decodes
the response the same way. Connect error envelopes are always JSON, parsed with the stdlib
``json`` module.

Revisit when the Python floor moves to 3.10+ and connectrpc becomes available.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Callable, Optional

import httpx

if TYPE_CHECKING:
    pass


_CONNECT_PROTOCOL_VERSION = "1"
_DECIDE_PATH = "/sentinel.probe.v1.SentinelDecisionService/Decide"


class ConnectError(Exception):
    """A Connect-protocol error returned by the server.

    Carries the Connect code (e.g. ``"unavailable"``) and the server-side message, so the
    enforcement gate can classify it distinctly from a raw transport error.
    """

    def __init__(self, code: str, message: str):
        self.code = code
        self.message = message
        super().__init__(f"connect-{code}: {message}")


class TransportOptions:
    """Configure the Connect client for Sentinel's decision endpoint.

    Attributes:
        base_url: Base URL of the Sentinel decision endpoint, e.g.
            ``"http://sentinel.local:7070"``.
        http_client: Optional ``httpx.Client`` to issue requests with. Defaults to a new
            ``httpx.Client`` when ``None``. Hosts override it to install timeouts,
            connection pools, or auth.
    """

    def __init__(self, base_url: str, http_client: Optional[httpx.Client] = None):
        self.base_url = base_url
        self.http_client = http_client


class SentinelClient:
    """A Connect client for ``SentinelDecisionService``.

    The ``decide`` method performs the actual RPC over httpx with binary protobuf framing.
    It is the analog of the Go SDK's generated ``probev1connect.SentinelDecisionServiceClient``
    — hand-written here because the Python Connect library requires Python 3.10+.
    """

    def __init__(self, options: TransportOptions):
        self._base_url = options.base_url.rstrip("/")
        self._client = options.http_client if options.http_client is not None else httpx.Client()

    def decide(self, request):
        """Perform the Decide RPC.

        Encodes the request as binary protobuf, POSTs it with ``application/proto`` content
        type, and decodes the response. A non-2xx response is parsed as a Connect error
        envelope (always JSON) and raised as ``ConnectError``.
        """
        wire = request.SerializeToString()
        url = self._base_url + _DECIDE_PATH
        resp = self._client.post(
            url,
            content=wire,
            headers={
                "Content-Type": "application/proto",
                "Connect-Protocol-Version": _CONNECT_PROTOCOL_VERSION,
            },
        )
        if resp.status_code != 200:
            self._raise_connect_error(resp)
        from sentinel.probe.v1 import decision_pb2

        response = decision_pb2.DecideResponse()
        response.ParseFromString(resp.content)
        return response

    @staticmethod
    def _raise_connect_error(resp: httpx.Response) -> None:
        """Parse a Connect error envelope from a non-2xx response.

        Connect error envelopes are always JSON with ``code`` and ``message`` fields.
        """
        try:
            body = json.loads(resp.text)
        except (json.JSONDecodeError, ValueError):
            raise ConnectError("unknown", f"HTTP {resp.status_code}: {resp.text[:200]}") from None
        code = body.get("code", "unknown")
        message = body.get("message", resp.text)
        raise ConnectError(code, message)


def decide_func(
    client: SentinelClient,
) -> Callable[..., tuple, None]:
    """Adapt a ``SentinelClient`` to the enforcement gate's ``Decide`` dependency shape.

    The enforcement package takes a plain callable ``(request) -> (response, error)``
    rather than the client object, so it stays testable without a transport. This is the
    adapter between the two, mirroring the Go SDK's ``DecideFunc``.
    """

    def _decide(request):
        try:
            response = client.decide(request)
            return response, None
        except Exception as e:
            return None, e

    return _decide
