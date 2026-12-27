import unittest
from types import SimpleNamespace
from unittest import mock

from sync_to_neon import (
    ATS_HARD_BYTES,
    ATS_MAX_ROWS,
    ATS_SOFT_BYTES,
    CONNECT_KWARGS,
    _connect_project,
    _is_transient_db_error,
    _run_project_tx,
    _safe_fail_run,
    plan_shards,
)


class ShardPlanningTests(unittest.TestCase):
    def test_existing_id_is_pinned_and_new_rows_use_room(self):
        stats = {9: {"rows": ATS_MAX_ROWS, "bytes": 700_000_000},
                 10: {"rows": 0, "bytes": 8_000_000},
                 11: {"rows": 0, "bytes": 8_000_000}}
        assignments, counts = plan_shards(["existing", "a", "b"], {"existing": 9}, stats)
        self.assertEqual(assignments["existing"], 9)
        self.assertEqual(set((assignments["a"], assignments["b"])), {10, 11})
        self.assertEqual(counts, {9: 0, 10: 1, 11: 1})

    def test_empty_database_baseline_is_not_charged_per_job(self):
        ids = [f"id-{i}" for i in range(4000)]
        assigned, counts = plan_shards(ids, {}, {10: {"rows": 1, "bytes": 8_000_000}})
        self.assertEqual(len(assigned), 4000)
        self.assertEqual(counts[10], 4000)

    def test_full_projects_fail_without_assigning_new_jobs(self):
        with self.assertRaisesRegex(RuntimeError, "storage budgets"):
            plan_shards(["new"], {}, {9: {"rows": 100, "bytes": ATS_SOFT_BYTES}})

    def test_existing_project_over_hard_limit_fails(self):
        with self.assertRaisesRegex(RuntimeError, "hard storage limit"):
            plan_shards(["existing"], {"existing": 9},
                        {9: {"rows": 10, "bytes": ATS_HARD_BYTES}})


class ReconnectResilienceTests(unittest.TestCase):
    def _fake_psycopg(self):
        class FakeOperationalError(Exception):
            pass

        class FakeInterfaceError(Exception):
            pass

        return SimpleNamespace(
            OperationalError=FakeOperationalError,
            InterfaceError=FakeInterfaceError,
            connect=mock.Mock(return_value="conn"),
        )

    def test_connect_project_passes_keepalives(self):
        fake = self._fake_psycopg()
        row_factory = object()
        res = _connect_project(fake, "postgresql://example/db", row_factory)
        self.assertEqual(res, "conn")
        fake.connect.assert_called_once_with(
            "postgresql://example/db",
            row_factory=row_factory,
            **CONNECT_KWARGS,
        )
        self.assertEqual(CONNECT_KWARGS["keepalives"], 1)
        self.assertGreater(CONNECT_KWARGS["keepalives_idle"], 0)

    def test_transient_error_reconnects_and_retries_without_double_count(self):
        fake = self._fake_psycopg()
        targets = {9: "stale-conn"}
        reconnected = []
        sleeps = []
        written_calls = []

        def reconnect(project):
            reconnected.append(project)
            return "fresh-conn"

        calls = []

        def tx(conn):
            calls.append(conn)
            if conn == "stale-conn":
                raise fake.OperationalError("SSL connection has been closed unexpectedly")
            written_calls.append(500)
            return 500

        out = _run_project_tx(9, targets, reconnect, tx, fake, sleep_fn=sleeps.append)
        self.assertEqual(out, 500)
        self.assertEqual(calls, ["stale-conn", "fresh-conn"])
        self.assertEqual(reconnected, [9])
        self.assertEqual(targets[9], "fresh-conn")
        self.assertEqual(sleeps, [2.0])
        self.assertEqual(written_calls, [500])

    def test_non_transient_runtime_error_does_not_retry(self):
        fake = self._fake_psycopg()
        self.assertFalse(_is_transient_db_error(RuntimeError("SSL connection has been closed"), fake))
        reconnect = mock.Mock()
        with self.assertRaisesRegex(RuntimeError, "hard storage limit"):
            _run_project_tx(
                9,
                {9: "conn"},
                reconnect,
                lambda _c: (_ for _ in ()).throw(RuntimeError("hard storage limit")),
                fake,
                sleep_fn=lambda _s: None,
            )
        reconnect.assert_not_called()

    def test_safe_fail_run_swallows_dead_socket_rollback(self):
        dead_conn = mock.Mock()
        dead_conn.closed = False
        dead_conn.rollback.side_effect = OSError("the connection is lost")

        closed_conn = mock.Mock()
        closed_conn.closed = True

        live_conn = mock.Mock()
        live_conn.closed = False

        _safe_fail_run({9: dead_conn, 10: closed_conn, 11: live_conn}, {9, 10, 11}, "run-1")

        dead_conn.execute.assert_not_called()
        closed_conn.rollback.assert_not_called()
        live_conn.rollback.assert_called_once()
        live_conn.execute.assert_called_once()
        live_conn.commit.assert_called_once()


if __name__ == "__main__":
    unittest.main()
