"""System health documentation and endpoint.

GET /health → {"status": "ok", "version": "1.0.0"}

Used by liveness probes (Docker / Kubernetes / load balancers) to confirm
the app process is responsive. No DB or Redis touched intentionally —
this endpoint must succeed even when downstream services are degraded.
"""

from fastapi import APIRouter


router = APIRouter(tags=["System Health"])

VERSION = "1.0.0"


@router.get(
    "/health",
    summary="Check API Health",
    description=(
        "Confirms that the ResolveIQ API is responding and returns its version. "
        "Does not check PostgreSQL, Redis, or the AI provider."
    ),
)
async def health() -> dict[str, str]:
    return {"status": "ok", "version": VERSION}
