import asyncio
import uuid

import pytest_asyncio
from beanie import Document, init_beanie
from pymongo import AsyncMongoClient

from tests.tasks import (
    SimpleTask,
    TaskWithDirectDependency,
    TaskWithAllOfDependency,
    TaskWithAnyOfDependency,
    TaskWithOptionalDependency,
    TaskWithOptionalAllOfDependency,
    TaskWithOptionalAnyOfDependency,
    SimpleScheduledTask,
    AnotherSimpleTask,
    SimpleTaskWithLongProcessingTime,
    ScheduledTaskWithInterval,
)

ALL_MODELS: list[type[Document]] = [
    SimpleTask,
    TaskWithDirectDependency,
    TaskWithAllOfDependency,
    TaskWithAnyOfDependency,
    TaskWithOptionalDependency,
    TaskWithOptionalAllOfDependency,
    TaskWithOptionalAnyOfDependency,
    SimpleScheduledTask,
    AnotherSimpleTask,
    SimpleTaskWithLongProcessingTime,
    ScheduledTaskWithInterval,
]


@pytest_asyncio.fixture(scope="function")
async def db_name() -> str:
    """Generate a unique database name per test."""
    return f"beanie_queue_test_{uuid.uuid4().hex}"


@pytest_asyncio.fixture(scope="function")
async def mongo_client(db_name: str):
    """Create an async MongoDB client for tests.

    Uses pymongo's native AsyncMongoClient (Beanie 2.x).
    Retries ping with exponential backoff to wait for availability.

    Yields:
        AsyncMongoClient ready to use.
    """
    uri = "mongodb://localhost:27017"
    client = AsyncMongoClient(uri, appname="pytest-session")

    for attempt in range(10):
        try:
            await client.admin.command({"ping": 1})
            break
        except Exception:
            if attempt == 9:
                raise
            await asyncio.sleep(0.5 * (attempt + 1))

    yield client

    await client.drop_database(db_name)
    client.close()


@pytest_asyncio.fixture(autouse=True, scope="function")
async def init(db_name: str, mongo_client: AsyncMongoClient):
    """Initialize Beanie for each test with all registered models.

    Uses an isolated database name to guarantee independence between
    concurrent or parameterized tests.
    """
    test_db = mongo_client.get_database(db_name)
    await init_beanie(database=test_db, document_models=ALL_MODELS)

    yield

    for model in ALL_MODELS:
        await model.get_pymongo_collection().drop()
        await model.get_pymongo_collection().drop_indexes()
