"""The ``Authorization: Bearer`` header a Probe presents to Sentinel (#457, #705).

Absent, no header is sent: a loopback Sentinel without ``SENTINEL_API_TOKENS_FILE``
accepts unauthenticated exports.
"""

from __future__ import annotations

import re
from typing import Optional

# RFC 6750 b64token: 1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "+" / "/" ) *"=",
# the same check Sentinel applies.
_B64TOKEN = re.compile(r"[A-Za-z0-9\-._~+/]+=*")


def bearer_headers(token: Optional[str]) -> dict[str, str]:
    """Return the ``Authorization`` header for ``token``, or none when it is ``None``.

    Raises:
        ValueError: ``token`` is blank or not an RFC 6750 ``b64token``, so a
            misconfigured Probe fails at construction, not on its first refused
            export. The message never carries the token.
    """
    if token is None:
        return {}
    trimmed = token.strip()
    if trimmed == "":
        raise ValueError("bearer token must not be blank")
    if _B64TOKEN.fullmatch(trimmed) is None:
        raise ValueError("bearer token must be an RFC 6750 b64token")
    return {"Authorization": f"Bearer {trimmed}"}
