from datetime import datetime, tzinfo


class NoOffset(tzinfo):
    """A timezone attached to a datetime that supplies no UTC offset."""

    def utcoffset(self, dt: datetime | None) -> None:
        return None

    def dst(self, dt: datetime | None) -> None:
        return None

    def tzname(self, dt: datetime | None) -> None:
        return None
