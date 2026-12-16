#!/usr/bin/env python
# -*- coding: utf-8 -*-

import concurrent.futures

import pytest

from dolt_annex.replicated_db.dolt import DatabaseConnection
from dolt_annex.util.test_util import EnvironmentForTest


@pytest.mark.asyncio
async def test_connection_pool_reuses_connections_across_threads(setup: EnvironmentForTest):
    """Verify that ConnectionPool reuses idle connections across different threads."""
    async with DatabaseConnection.open(setup.config) as conn:
        pool = conn.dolt.pool

        with pool.checkout() as main_thread_conn:
            main_conn_id = id(main_thread_conn)

        def checkout_in_worker() -> int:
            with pool.checkout() as worker_conn:
                with worker_conn.cursor() as cursor:
                    cursor.execute("SELECT 1")
                    assert cursor.fetchone() == (1,)
                return id(worker_conn)

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            worker_conn_id = executor.submit(checkout_in_worker).result()

        assert worker_conn_id == main_conn_id


@pytest.mark.asyncio
async def test_connection_pool_prefers_matching_branch_and_closes_cleanly(setup: EnvironmentForTest):
    """Verify branch-aware reuse and that close() closes idle and late-returned connections."""
    async with DatabaseConnection.open(setup.config) as conn:
        pool = conn.dolt.pool

        # Acquire two connections simultaneously and switch one to test_dataset.
        p1 = pool.acquire("gallery-dl")
        p2 = pool.acquire("test_dataset")
        assert p1.connection is not p2.connection

        pool.release(p1)
        pool.release(p2)

        # Requesting gallery-dl should prefer p1 (already on gallery-dl) even though p2 was released last.
        reacquired = pool.acquire("gallery-dl")
        assert reacquired.connection is p1.connection

        # Closing the pool closes idle connections immediately and closes in-flight ones on release.
        pool.close()
        assert not p2.connection.open

        pool.release(reacquired)
        assert not reacquired.connection.open

        with pytest.raises(RuntimeError, match="ConnectionPool is closed"):
            pool.acquire()
