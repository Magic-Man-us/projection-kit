"""Compare identical file-backed pages. Timings are observations, never pass criteria."""

from contextlib import closing
from pathlib import Path
from statistics import median
from time import perf_counter

import pytest
from pydantic import BaseModel

from projection_kit import Row
from projection_kit.contracts.catalog import Catalog, LocalIndex
from projection_kit.contracts.models import Cursor, Frame
from projection_kit.query.models import Predicate, View
from projection_kit.query.sqlite import configure_indexes, read
from projection_kit.replica.sqlite import Replica


class _Ticket(BaseModel):
    status: str
    updated_at: int
    body: str


@pytest.mark.integration
@pytest.mark.benchmark
@pytest.mark.parametrize("size", [10_000, 100_000])
def test_local_pages(tmp_path: Path, size: int) -> None:
    catalog = Catalog.from_model(_Ticket, include={"status", "updated_at"})
    view = View(
        filter=Predicate(field="status", op="eq", value="open"),
        sort="updated_at",
        direction="desc",
        limit=50,
    )
    deep = view.model_copy(update={"offset": size * 3 // 20})
    rows = tuple(
        Row[_Ticket](
            key=f"{i:07}",
            topics=frozenset({"a"}),
            value=_Ticket(
                status="open" if i % 5 == 1 else "closed", updated_at=i * 317 % size, body="x" * 250
            ),
        )
        for i in range(size)
    )
    with closing(Replica(_Ticket, tmp_path / "tickets.db")) as replica:
        snapshot = Frame[_Ticket](start=None, through=Cursor(binding="a", seq=1), upserts=rows)
        started = perf_counter()
        replica.apply(snapshot)
        print(f"{size} rows, snapshot {(perf_counter() - started) * 1000:.2f} ms")

        def measure(label: str, page: View) -> tuple[Row[_Ticket], ...]:
            expected = read(replica, catalog, page)
            samples = []
            for _ in range(7):
                start = perf_counter()
                result = read(replica, catalog, page)
                samples.append((perf_counter() - start) * 1000)
                assert result == expected
            print(f"{label}: {median(samples):.3f} ms")
            return expected

        first = measure("no index", view)
        configure_indexes(replica, catalog, ("updated_at",))
        assert measure("sort only", view) == first
        configure_indexes(replica, catalog, ("status", "updated_at"))
        assert measure("separate", view) == first
        later = measure("separate, offset", deep)
        assert len(first) == len(later) == view.limit
        spec = LocalIndex(fields=("status", "updated_at"), direction="desc")
        configure_indexes(replica, catalog, (spec,))
        assert measure("compound", view) == first
        assert measure("compound, offset", deep) == later
        previous = read(
            replica, catalog, view.model_copy(update={"offset": deep.offset - 1, "limit": 1})
        )
        assert measure("compound, cursor", view.following(previous[0])) == later
