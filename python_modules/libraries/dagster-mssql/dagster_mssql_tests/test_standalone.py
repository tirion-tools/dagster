"""End-to-end checks that run against a released dagster, without dagster's test harness.

The rest of the suite leans on `dagster_tests.storage_tests.utils` and
`dagster._utils.test.mssql_instance`, neither of which ships in a released `dagster`. So
this module builds its own connection string and exercises the behaviours that
`dagster_mssql/_compat.py` is responsible for restoring, which is what a vendored build
has to get right.

It passes in the monorepo too, where `_compat` is inert -- which is the point: the same
assertions should hold whether core carries the changes or `_compat` applies them.
"""

import os
import threading

import pytest
import sqlalchemy as db
from dagster._core.definitions.events import AssetKey, AssetMaterialization
from dagster._core.events import DagsterEvent, DagsterEventType, StepMaterializationData
from dagster._core.events.log import EventLogEntry
from dagster._core.storage.dagster_run import DagsterRun, DagsterRunStatus
from dagster._core.utils import make_new_run_id
from dagster_mssql import MSSQLEventLogStorage, MSSQLRunStorage, MSSQLScheduleStorage
from dagster_mssql.utils import get_conn_string

NON_ASCII = "café-日本語-🎉"


@pytest.fixture(scope="module")
def conn_string():
    host = os.environ.get("MSSQL_TEST_DB_HOST", "127.0.0.1")
    return get_conn_string(
        username="sa",
        password=os.environ.get("MSSQL_TEST_PASSWORD", "Dagster!Passw0rd"),
        hostname=host,
        db_name="test",
        params={"TrustServerCertificate": "yes"},
    )


@pytest.fixture(scope="module")
def run_storage(conn_string):
    return MSSQLRunStorage.create_clean_storage(conn_string)


@pytest.fixture(scope="module")
def event_log(conn_string):
    return MSSQLEventLogStorage.create_clean_storage(conn_string)


def _materialization(run_id: str, key: AssetKey) -> EventLogEntry:
    return EventLogEntry(
        error_info=None,
        user_message="",
        level="debug",
        run_id=run_id,
        timestamp=1700000000.0,
        dagster_event=DagsterEvent(
            DagsterEventType.ASSET_MATERIALIZATION.value,
            "nonce",
            event_specific_data=StepMaterializationData(AssetMaterialization(asset_key=key)),
        ),
    )


class TestCompatApplied:
    def test_schema_matches_patched_core(self):
        """Every column `_compat` is responsible for must end up NVARCHAR on SQL Server."""
        from dagster_mssql import _compat
        from sqlalchemy.dialects import mssql

        wrong = []
        for table_name, columns in _compat.NVARCHAR_COLUMNS.items():
            for table in _compat._tables_named(table_name):  # noqa: SLF001
                for column_name, length in columns.items():
                    rendered = table.c[column_name].type.compile(dialect=mssql.dialect())
                    expected = f"NVARCHAR({length if length else 'max'})"
                    if rendered != expected:
                        wrong.append(f"{table_name}.{column_name}: {rendered} != {expected}")
        assert not wrong, wrong

    def test_secondary_indexes_patched_in_every_metadata(self):
        """`secondary_indexes` is declared once per metadata object; all must be patched.

        A name-keyed lookup silently patches one and leaves the others as VARCHAR.
        """
        from dagster_mssql import _compat
        from sqlalchemy.dialects import mssql

        tables = _compat._tables_named("secondary_indexes")  # noqa: SLF001
        assert len(tables) == 3, f"expected 3 secondary_indexes tables, found {len(tables)}"
        for table in tables:
            assert table.c["name"].type.compile(dialect=mssql.dialect()) == "NVARCHAR(512)"

    def test_event_log_seams_exist(self):
        from dagster._core.storage.event_log.sql_event_log import SqlEventLogStorage

        assert hasattr(SqlEventLogStorage, "_asset_key_startswith")
        assert hasattr(SqlEventLogStorage, "_store_asset_event_and_tags")

    def test_config_schema_available(self):
        from dagster._core.storage.config import mssql_config

        assert mssql_config() is not None


class TestNonAsciiAtRest:
    """Read the column directly, not through serdes.

    Dagster's serdes escapes non-ASCII into pure-ASCII JSON escapes before it reaches the
    database, so a round-trip through `run_body` passes even when the column is mangling
    characters. Run tags are stored as raw strings and are where the damage would show.
    """

    def test_run_tags_round_trip(self, run_storage, conn_string):
        run_id = make_new_run_id()
        run_storage.add_run(
            DagsterRun(
                job_name="job",
                run_id=run_id,
                tags={"unicode_key": NON_ASCII},
                status=DagsterRunStatus.NOT_STARTED,
            )
        )
        engine = db.create_engine(conn_string)
        try:
            with engine.connect() as conn:
                stored = conn.execute(
                    db.text("SELECT [value] FROM run_tags WHERE [key] = 'unicode_key'")
                ).scalar()
        finally:
            engine.dispose()
        assert stored == NON_ASCII, f"stored as {stored!r}; column is not NVARCHAR"

    def test_asset_key_round_trip(self, event_log):
        key = AssetKey([NON_ASCII])
        event_log.store_event(_materialization(make_new_run_id(), key))
        assert key in event_log.all_asset_keys()


class TestAssetKeyPrefixFilter:
    """T-SQL treats `[` as a LIKE metacharacter and every serialized asset key starts with
    one, so an unescaped prefix filter silently matches nothing.
    """

    def test_prefix_filter_returns_matches(self, event_log):
        for path in (["alpha", "one"], ["alpha", "two"], ["beta", "three"]):
            event_log.store_event(_materialization(make_new_run_id(), AssetKey(path)))

        alpha = event_log.get_asset_keys(prefix=["alpha"])
        assert len(alpha) == 2, f"prefix filter returned {alpha}"
        assert all(k.path[0] == "alpha" for k in alpha)


class TestUpsertsUnderConcurrency:
    def test_concurrent_asset_writes_survive(self, event_log, conn_string):
        """Deadlocks are expected here; the retry is what makes them survivable."""
        storages = [MSSQLEventLogStorage(conn_string) for _ in range(4)]
        errors = []
        barrier = threading.Barrier(4)

        def worker(i):
            try:
                barrier.wait()
                for j in range(6):
                    storages[i].store_event(
                        _materialization(make_new_run_id(), AssetKey([f"concurrent_{i}_{j}"]))
                    )
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert not errors, f"concurrent writes failed: {errors[:2]!r}"

    def test_cursor_upsert(self, run_storage):
        run_storage.set_cursor_values({"a": "1", "b": "2"})
        run_storage.set_cursor_values({"a": "10"})
        assert run_storage.get_cursor_values({"a", "b"}) == {"a": "10", "b": "2"}


def test_all_three_storages_construct(conn_string):
    """The schedule storage has no other coverage in this module."""
    schedule_storage = MSSQLScheduleStorage.create_clean_storage(conn_string)
    assert schedule_storage.all_instigator_state() == []
    schedule_storage.upgrade()


class TestCompatGuard:
    """A guard that cannot fire is worse than no guard: it reads as reassurance."""

    def test_fires_on_missing_column(self, monkeypatch):
        from dagster_mssql import _compat

        monkeypatch.setitem(
            _compat.NVARCHAR_COLUMNS, "run_tags", {"key": 256, "renamed_upstream": 256}
        )
        with pytest.raises(_compat.DagsterMSSQLCompatError, match="renamed_upstream"):
            _compat.verify_core_shape()

    def test_fires_on_missing_index(self, monkeypatch):
        from dagster_mssql import _compat

        monkeypatch.setitem(_compat.FILTERED_UNIQUE_INDEXES, "idx_removed_upstream", ("a",))
        with pytest.raises(_compat.DagsterMSSQLCompatError, match="idx_removed_upstream"):
            _compat.verify_core_shape()

    def test_message_names_the_supported_range(self, monkeypatch):
        """Whoever hits this is mid-upgrade and needs to know what to do about it."""
        from dagster_mssql import _compat

        monkeypatch.setitem(_compat.NVARCHAR_COLUMNS, "run_tags", {"gone": 1})
        with pytest.raises(_compat.DagsterMSSQLCompatError) as exc:
            _compat.verify_core_shape()
        assert ">=1.13.17,<1.14" in str(exc.value)

    def test_quiet_when_core_matches(self):
        from dagster_mssql import _compat

        _compat.verify_core_shape()

    def test_install_is_idempotent(self):
        from dagster_mssql import _compat

        _compat.install()
        _compat.install()
