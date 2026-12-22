"""UTC normalization after Pydantic has validated timezone awareness."""
from datetime import datetime, timezone


def normalize_utc(value: datetime) -> datetime:
    try:
        return value.astimezone(timezone.utc)
    except OverflowError:
        raise ValueError("Timestamp is outside the supported UTC range") from None
