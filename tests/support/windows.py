"""Resumable source fixture shared by windows and executable guides."""

from datetime import UTC, datetime

from projection_kit.ingestion.windows import Progress, WindowPage

NOW = datetime(2026, 1, 1, tzinfo=UTC)


class Source:
    def __init__(self) -> None:
        self.pages: list[WindowPage[str]] = []
        self.saved: Progress | None = None
        self.fail = False
        self.verified: list[str] = []
        self.calls: list[tuple[datetime | None, datetime | None, str | None]] = []

    async def fetch(
        self, since: datetime | None, until: datetime | None, cursor: str | None
    ) -> WindowPage[str]:
        self.calls.append((since, until, cursor))
        return self.pages.pop(0)

    async def persist(self, rows: list[str], progress: Progress | None) -> None:
        if self.fail:
            raise TimeoutError
        if progress:
            self.saved = progress

    async def keys(self) -> set[str]:
        return {"present", "missing"}

    def key(self, row: str) -> str:
        return row

    async def verify(self, key: str) -> None:
        if self.fail:
            raise TimeoutError
        self.verified.append(key)
