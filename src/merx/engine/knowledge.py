"""When the contents of one raw file could first have been known (D-029).

Kept apart from ``merx.engine.stage`` so that it imports nothing but the standard
library and the readers: the same rule then runs wherever the raw files are parsed,
including a Spark job with no DuckDB installed (D-034).
"""

from datetime import datetime
from typing import Protocol

from merx.engine.formats import ReadResult


class Landed(Protocol):
    """What the rule needs to know about a raw file: where it came from and when."""

    @property
    def origin(self) -> str: ...

    @property
    def fetched_at_utc(self) -> datetime: ...


def knowledge_time_for(landed: Landed, read: ReadResult) -> datetime:
    """When we could first have known this file's contents.

    For a file we downloaded, that is when we fetched it. For a copy taken from a web
    archive it is the capture time — unless the file states a release date later than
    its own capture, which is impossible and means the capture time is wrong. Observed
    2026-10-18: the archive's oldest copy of EIA's Texas gas production spreadsheet is
    stamped 2011-07-06 and holds a file whose Contents sheet says it was released
    2017-01-31. Trusting the stamp would place five years of later revisions before the
    values they replaced, and "as known on" would answer with data from the future.

    Where the release date is used it is taken as midnight UTC, because a release date
    is a date; that is earlier than the real moment within the day, which keeps it a
    lower bound on when the content could have been known.
    """
    fetched = landed.fetched_at_utc
    if landed.origin != "archive" or read.release_date is None:
        return fetched
    released = datetime.combine(read.release_date, datetime.min.time())
    return released if released > fetched else fetched
