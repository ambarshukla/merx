"""Which URL, window and partition a fetch uses: the rules shared by every runtime.

Kept free of the orchestrator so that the Fabric notebooks can import them too, and a
partition means the same thing wherever it is fetched (D-038).
"""

from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from merx.contracts import Contract
from merx.contracts.model import MonthlyPartitions
from merx.sources import carbon, elexon


def partition_url(contract: Contract, partition: str | None) -> str:
    """The URL for one partition: a year in the path, or a padded date range."""
    url = contract.source.url
    p = contract.source.partitions
    if partition is None or p is None:
        return url
    if isinstance(p, MonthlyPartitions):
        year, month = (int(part) for part in partition.split("-"))
        first = date(year, month, 1)
        next_first = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
        pad = timedelta(days=p.pad_days)
        return url.replace("{from}", f"{first - pad}T00:00Z").replace(
            "{to}", f"{next_first + pad}T00:00Z"
        )
    return url.replace("{year}", partition)


def partition_window(contract: Contract, partition: str) -> tuple[datetime, datetime]:
    """The padded instants a monthly partition covers."""
    p = contract.source.partitions
    assert isinstance(p, MonthlyPartitions)
    year, month = (int(part) for part in partition.split("-"))
    first = datetime(year, month, 1, tzinfo=UTC)
    next_first = (
        datetime(year + 1, 1, 1, tzinfo=UTC)
        if month == 12
        else datetime(year, month + 1, 1, tzinfo=UTC)
    )
    pad = timedelta(days=p.pad_days)
    return first - pad, next_first + pad


def monthly_partition_at(contract: Contract, when: datetime) -> str:
    """The month a daily refresh at ``when`` fetches: the current month in the
    contract's own timezone."""
    return when.astimezone(ZoneInfo(contract.schedule.timezone)).strftime("%Y-%m")


# Sources that answer a date range, but a narrower one than a padded month, so the
# partition is fetched in chunks and kept as one raw file.
CHUNKED_FETCH = {
    "elexon_mid": elexon.fetch_range,
    "carbon_intensity": carbon.fetch_range,
}


def fetch_range(contract: Contract, get: Callable[[str], bytes], partition: str) -> bytes:
    """One monthly partition of a chunked source, as the single document it lands as."""
    start, end = partition_window(contract, partition)
    return CHUNKED_FETCH[contract.source.format](get, contract.source.url, start, end)
