#!/usr/bin/env python
# -*- coding: utf-8 -*-

"""Functionality for interacting with the Dolt server."""

from contextlib import contextmanager
from dataclasses import dataclass
import logging
import os
from pathlib import Path
import threading
import time
from typing import List, Optional

from typing_extensions import Any, Dict, Tuple

from plumbum import local
import pymysql

from dolt_annex.config.base import DoltConfig

logger = logging.getLogger(__name__)


@dataclass
class PooledConnection:
    """A pooled MySQL connection along with its currently checked-out Dolt branch."""
    connection: pymysql.connections.Connection
    branch: str


class ConnectionPool:
    """
    A thread-safe pool of MySQL connections to a Dolt SQL server.

    Connections can be checked out and reused across threads while tracking each
    connection's active Dolt branch so `DOLT_CHECKOUT` is only executed when needed.
    """

    db_config: Dict[str, Any]
    initial_branch: str
    _pool: List[PooledConnection]
    _lock: threading.Lock
    _closed: bool

    def __init__(self, db_config: Dict[str, Any]):
        self.db_config = db_config
        self._pool = []
        self._lock = threading.Lock()
        self._closed = False

        connection = pymysql.connect(**db_config)
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT ACTIVE_BRANCH()")
                res = cursor.fetchone()
                assert res is not None
                self.initial_branch = res[0]
            connection.commit()
        except Exception:
            self._safe_close(connection)
            raise

        self._pool.append(PooledConnection(connection=connection, branch=self.initial_branch))

    def acquire(self, branch: Optional[str] = None) -> PooledConnection:
        """Check out a connection from the pool, switching it to `branch` if requested."""
        pooled: Optional[PooledConnection] = None

        with self._lock:
            if self._closed:
                raise RuntimeError("ConnectionPool is closed")
            if branch is not None:
                for i in range(len(self._pool) - 1, -1, -1):
                    candidate = self._pool[i]
                    if candidate.branch == branch:
                        self._pool.pop(i)
                        if candidate.connection.open:
                            pooled = candidate
                            break
            while pooled is None and self._pool:
                candidate = self._pool.pop()
                if candidate.connection.open:
                    pooled = candidate

        if pooled is None:
            pooled = PooledConnection(
                connection=pymysql.connect(**self.db_config),
                branch=self.initial_branch,
            )

        if branch is not None and pooled.branch != branch:
            try:
                with pooled.connection.cursor() as cursor:
                    cursor.execute("call DOLT_CHECKOUT(%s, '--')", (branch,))
                    cursor.fetchall()
                pooled.connection.commit()
                pooled.branch = branch
            except Exception:
                self._safe_close(pooled.connection)
                raise

        return pooled

    def release(self, pooled: PooledConnection, *, reusable: bool = True) -> None:
        """Return a connection to the pool, or close it if unusable or the pool is closed."""
        if reusable and pooled.connection.open:
            with self._lock:
                if not self._closed:
                    self._pool.append(pooled)
                    return
        self._safe_close(pooled.connection)

    @contextmanager
    def checkout(self, branch: Optional[str] = None):
        """Context manager that checks out a connection on `branch` and returns it on exit."""
        pooled = self.acquire(branch)
        reusable = False
        try:
            yield pooled.connection
            reusable = True
        finally:
            self.release(pooled, reusable=reusable)

    def close(self) -> None:
        """Mark the pool closed and close all idle connections."""
        with self._lock:
            self._closed = True
            pooled_connections = self._pool[:]
            self._pool.clear()
        for pooled in pooled_connections:
            self._safe_close(pooled.connection)

    @staticmethod
    def _safe_close(connection: pymysql.connections.Connection) -> None:
        if connection.open:
            try:
                connection.close()
            except Exception:
                pass


class DoltTransaction:
    """A handle for executing multiple statements within a single SQL transaction on one connection."""

    def __init__(self, connection: pymysql.connections.Connection):
        self._connection = connection

    def execute(self, sql: str, values = None) -> None:
        with self._connection.cursor() as cursor:
            cursor.execute(sql, values)
            cursor.fetchall()

    def executemany(self, sql: str, values: List[List[Any]]) -> None:
        if not values:
            return
        with self._connection.cursor() as cursor:
            cursor.executemany(sql, values)


class DoltSqlServer:
    """A connection to a Dolt SQL server."""
    dolt_config: DoltConfig
    db_config: Dict[str, Any]
    pool: ConnectionPool
    active_branch: str
    db_name: str
    dolt_server_process: Any

    def __init__(self, dolt_config: DoltConfig, dolt_db_name: str, db_config: Dict[str, Any]):
        self.dolt_config = dolt_config
        self.db_config = db_config
        self.db_name = dolt_db_name

        if dolt_config.spawn_dolt_server:
            self.dolt_server_process, self.pool = self.spawn_dolt_server(dolt_config.dolt_dir)
        else:
            self.dolt_server_process = None
            self.pool = ConnectionPool(db_config)

        self.active_branch = self.pool.initial_branch

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.pool.close()
        if self.dolt_server_process:
            self.dolt_server_process.terminate()

    def spawn_dolt_server(self, dolt_dir: Path) -> Tuple[Any, ConnectionPool]:
        if self.dolt_config.dolt_binary:
            if not self.dolt_config.dolt_binary.exists():
                logger.error("Dolt binary not found at specified path: %s", str(self.dolt_config.dolt_binary))
                raise FileNotFoundError(f"Dolt binary not found at specified path: {self.dolt_config.dolt_binary}")
            if not os.access(self.dolt_config.dolt_binary, os.X_OK):
                logger.error("Dolt binary is not executable: %s", str(self.dolt_config.dolt_binary))
                raise PermissionError(f"Dolt binary is not executable: {self.dolt_config.dolt_binary}")
            dolt = local[self.dolt_config.dolt_binary]
        else:
            if "dolt" not in local:
                logger.error("Dolt binary not found in local environment.")
                raise FileNotFoundError("Dolt binary not found in local environment.")
            dolt = local.cmd.dolt
        dolt = dolt.with_cwd(dolt_dir)
        args = []
        if "port" in self.db_config:
            args.extend(["-P", str(self.db_config["port"])])
        if "unix_socket" in self.db_config:
            args.extend(["--socket", self.db_config["unix_socket"]])
        if (server_logfile := os.getenv("DA_SERVER_LOGFILE")) is not None:
            dolt = (dolt > server_logfile)
        if (server_err_logfile := os.getenv("DA_SERVER_ERR_LOGFILE")) is not None:
            dolt = (dolt >= server_err_logfile)
        dolt_server_process = dolt.popen(["sql-server", *args], start_new_session=True)
        delay = 0.01
        while True:
            try:
                return dolt_server_process, ConnectionPool(self.db_config)
            except Exception as e:
                logger.debug("Waiting for SQL server: %s", str(e))
                time.sleep(delay)
                delay = min(delay * 2, 0.5)

    @contextmanager
    def new_connection(self):
        """Get a pooled connection to the Dolt SQL server on the active branch."""
        with self.pool.checkout(self.active_branch) as connection:
            yield connection

    @contextmanager
    def transaction(self, branch: Optional[str] = None):
        """Execute multiple statements within a single SQL transaction on one connection."""
        target_branch = branch if branch is not None else self.active_branch
        with self.pool.checkout(target_branch) as conn:
            with conn.cursor() as cursor:
                cursor.execute("START TRANSACTION;")
            try:
                yield DoltTransaction(conn)
                with conn.cursor() as cursor:
                    cursor.execute("COMMIT;")
                conn.commit()
            except Exception:
                try:
                    with conn.cursor() as cursor:
                        cursor.execute("ROLLBACK;")
                    conn.rollback()
                except Exception:
                    pass
                raise

    def executemany(self, sql: str, values: List[List[Any]], commit = True):
        if not values:
            return
        with self.pool.checkout(self.active_branch) as conn:
            with conn.cursor() as cursor:
                cursor.executemany(sql, values)
                if commit:
                    cursor.execute("COMMIT;")
                    conn.commit()
    
    def execute(self, sql: str, values = None, commit = True):
        with self.pool.checkout(self.active_branch) as conn:
            with conn.cursor() as cursor:
                cursor.execute(sql, values)
                cursor.fetchall()
                if commit:
                    cursor.execute("COMMIT;")
                    conn.commit()

    def query(self, sql: str, values = ()):
        """
        Stream rows for a SQL query using an unbuffered cursor on a dedicated pooled connection.

        Checking out a separate connection per active query allows callers to execute nested
        queries or interleaved writes/flushes while iterating without truncating an active
        unbuffered result set.
        """
        pooled = self.pool.acquire(self.active_branch)
        cursor = pooled.connection.cursor(pymysql.cursors.SSCursor)
        batch_size = 1000
        drained = False
        try:
            cursor.execute(sql, values)
            while True:
                res = cursor.fetchmany(batch_size)
                if len(res) < batch_size:
                    drained = True
                if not res:
                    break
                yield from res
        finally:
            reusable = False
            if drained:
                try:
                    cursor.close()
                    pooled.connection.commit()
                    reusable = True
                except Exception:
                    reusable = False
            self.pool.release(pooled, reusable=reusable)

    def commit(self, branch: str, amend: bool = False):
        with self.set_branch(branch):
            try:
                if amend:
                    self.execute("call DOLT_COMMIT('-a', '--amend');")
                else:
                    self.execute("call DOLT_COMMIT('-a', '-m', 'partial import');")
            except pymysql.err.OperationalError as e:
                if "nothing to commit" not in str(e):
                    raise

    def maybe_create_branch(self, branch: str, start_point: str = "HEAD"):
        """
        Return the named branch, creating it from start_point if it doesn't exist.

        The returned branch can be used as a context manager to switch back to the original branch
        when done. This is useful for creating a branch and then switching to it.
        """
        # Kind of a hack, but we may need to pull the start point branch from upstream if it doesn't exist locally.
        # But the start point may also not be a branch, so...
        try:
            with DoltBranch(self, start_point):
                pass
        except pymysql.err.OperationalError as e:
            raise DoltException(f"Failed to find start point {start_point}") from e

        with self.pool.checkout(self.active_branch) as conn:
            with conn.cursor() as cursor:
                try:
                    cursor.execute("call DOLT_BRANCH(%s, %s);", (branch, start_point))
                    cursor.fetchall()
                except pymysql.err.OperationalError as e:
                    if "already exists" not in str(e):
                        raise DoltException(f"Failed to create branch {branch} from {start_point}: {e}") from e
        return DoltBranch(self, branch)
        
    def set_branch(self, branch: str):
        """
        Set the active branch to the given branch.
        
        This can be used as a context manager to automatically switch
        back to the previous branch when done."""
        return DoltBranch(self, branch)

    def pull_branch(self, branch: str, remote_name: str, start_point: str):
        """
        Pull `branch` from the Dolt remote `remote_name` and merge it into the local `branch`.

        Raises DoltException if the pull fails or leaves unresolved conflicts (in which case the merge is aborted).
        """
        with self.maybe_create_branch(branch, start_point):
            self.commit(branch)
            with self.pool.checkout(self.active_branch) as conn:
                with conn.cursor() as cursor:
                    try:
                        cursor.execute("call DOLT_PULL(%s, %s)", (remote_name, branch))
                    except pymysql.err.OperationalError as e:
                        if "not found" in str(e):
                            return
                        raise DoltException(f"Failed to pull {branch} from {remote_name}: {e}") from e
                    res = cursor.fetchone()
                    if res is not None and self._conflict_count(res) > 0:
                        # Dolt normally rolls conflicting pulls back itself.
                        # But in the event allow_conflicts is set, abort the merge to clean up.
                        try:
                            cursor.execute("call DOLT_MERGE('--abort');")
                        except pymysql.err.OperationalError:
                            pass
                        raise DoltException(f"Failed to pull {branch} from {remote_name}: unresolvable conflicts detected")

    def push_branch(self, branch: str, remote_name: str, start_point: str):
        """
        Push `branch` to the Dolt remote `remote_name`.

        If the push is rejected, the remote branch is merged into the local branch and the push is retried once.
        Raises DoltException if the push still fails.
        """
        self.commit(branch)
        with self.set_branch(branch):
            try:
                self._try_push(branch, remote_name)
                return
            except pymysql.err.OperationalError:
                pass

            # In the event of a conflict, attempt merging first.
            logger.debug("Push of %s to %s was rejected, attempting to merge and retry", branch, remote_name)
            self.pull_branch(branch, remote_name, start_point)
            try:
                self._try_push(branch, remote_name)
            except pymysql.err.OperationalError as e:
                raise DoltException(f"Failed to push {branch} to {remote_name} after merge") from e

    def _try_push(self, branch: str, remote_name: str) -> bool:
        """Attempt to push the branch once. Returns False if the remote rejected the push."""
        with self.pool.checkout(self.active_branch) as conn:
            with conn.cursor() as cursor:
                cursor.execute("call DOLT_PUSH(%s, %s)", (remote_name, branch))
                res = cursor.fetchone()
                assert res is not None
                status = res[0]
                return status == 0

    @staticmethod
    def _conflict_count(result_row) -> int:
        """Extract the conflict count from a DOLT_PULL / DOLT_MERGE result row, if present."""
        # DOLT_PULL and DOLT_MERGE return (fast_forward, conflicts, ...) in Dolt's result schema.
        if len(result_row) >= 2 and isinstance(result_row[1], int):
            return result_row[1]
        return 0

    def get_revision(self, ref: str):
        with self.pool.checkout(self.active_branch) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT DOLT_HASHOF(%s);", (ref,))
                res = cursor.fetchone()
                assert res is not None
                return res[0]

    def merge(self, branch: str):
        """Merge the given branch into the current branch."""
        self.commit(branch, amend=False)
        with self.pool.checkout(self.active_branch) as conn:
            with conn.cursor() as cursor:
                try:
                    cursor.execute("call DOLT_MERGE(%s);", (branch,))
                except pymysql.err.OperationalError as e:
                    if "nothing to merge" not in str(e):
                        raise DoltException(f"Failed to merge {branch} into {self.active_branch}") from e
                res = cursor.fetchone()
                assert res is not None
                _, _, conflicts, _ = res
                if conflicts > 0:
                    cursor.execute("call DOLT_MERGE('--abort');")
                    raise DoltException(f"Failed to merge {branch} into {self.active_branch}: unresolvable conflicts detected")
        
class DoltException(Exception):
    """Exception raised for errors when executing Dolt commands."""

class DoltBranch:
    """Represents a branch in a Dolt repository.
    
    This can be used as a context manager to switch to the branch
    and automatically switch back to the previous branch when done.
    """

    previous_branches: list[str]

    def __init__(self, dolt: DoltSqlServer, branch: str):
        self.dolt = dolt
        self.branch = branch
        self.previous_branches = []

    def __enter__(self):
        with self.dolt.pool.checkout(self.branch):
            pass
        self.previous_branches.append(self.dolt.active_branch)
        self.dolt.active_branch = self.branch
        return self.dolt.set_branch(self.branch)

    def __exit__(self, exc_type, exc_value, traceback):
        self.dolt.active_branch = self.previous_branches.pop()
