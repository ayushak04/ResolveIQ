"""Local intake authentication: server-configured origins mapped to key digests."""
from dataclasses import dataclass
import hashlib
import hmac
import json
import re

from fastapi import HTTPException, Request, Security
from fastapi.security import APIKeyHeader

from db.session import settings

api_key_header = APIKeyHeader(name="X-API-Key", scheme_name="IntakeAPIKey", auto_error=False,
    description="Integration API key. Local development only; never put this key in a URL.")


@dataclass(frozen=True)
class APIIntegration:
    origin: str


def _registry():
    """Reject the whole registry on ambiguity; never print configuration values."""
    def unique_pairs(pairs):
        result = {}
        for name, value in pairs:
            if name in result:
                raise ValueError("Duplicate integration identifier")
            result[name] = value
        return result
    try:
        raw = settings.api_integrations.get_secret_value() if settings.api_integrations is not None else ""
        if not raw or len(raw) > 16_384:
            raise ValueError("Missing or oversized registry")
        data = json.loads(raw, object_pairs_hook=unique_pairs)
        if not isinstance(data, dict) or not 1 <= len(data) <= 32:
            raise ValueError("Invalid registry shape")
        digests = set()
        for origin, digest in data.items():
            if not isinstance(origin, str) or not 1 <= len(origin) <= 64 or origin != origin.strip() or "\x00" in origin:
                raise ValueError("Invalid origin")
            if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest) or digest in digests:
                raise ValueError("Invalid or ambiguous key digest")
            digests.add(digest)
        return data
    except (ValueError, TypeError, AttributeError):
        raise HTTPException(status_code=503, detail="API intake authentication is unavailable.") from None


async def get_api_integration(request: Request, key: str | None = Security(api_key_header)) -> APIIntegration:
    registry = _registry()  # Missing configuration fails closed on new routes only.
    if len(request.headers.getlist("x-api-key")) != 1 or key is None or not 32 <= len(key) <= 256 or any(not 33 <= ord(c) <= 126 for c in key):
        raise HTTPException(status_code=401, detail="Invalid or missing API credentials.", headers={"WWW-Authenticate":"ApiKey"})
    presented = hashlib.sha256(key.encode("ascii")).hexdigest()
    match = None
    for origin, digest in registry.items():
        if hmac.compare_digest(presented, digest):
            match = origin
    if match is None:
        raise HTTPException(status_code=401, detail="Invalid or missing API credentials.", headers={"WWW-Authenticate":"ApiKey"})
    return APIIntegration(origin=match)
