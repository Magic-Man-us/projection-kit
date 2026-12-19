"""Disposable reporting schema for PostgreSQL mirror examples and recovery tests."""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import Column, MetaData, Table, Text
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.schema import CreateSchema, DropSchema

from projection_kit.storage.server import database


@asynccontextmanager
async def reporting(*columns: Column[Any]) -> AsyncIterator[tuple[AsyncEngine, Table]]:
    url = os.getenv("PG_TEST_URL")
    if not url:
        pytest.skip("requires disposable PostgreSQL")
    db = database(url)
    schema = "report_" + uuid4().hex
    table = Table(
        "tickets",
        MetaData(schema=schema),
        Column("id", Text, primary_key=True),
        *columns,
    )

    try:
        async with db.begin() as conn:
            await conn.execute(CreateSchema(schema))
            await conn.run_sync(table.create)
        yield db, table
    finally:
        async with db.begin() as conn:
            await conn.execute(DropSchema(schema, cascade=True, if_exists=True))
        await db.dispose()
