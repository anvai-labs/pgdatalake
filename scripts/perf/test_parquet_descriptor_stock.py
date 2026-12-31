"""Check the PM14 cluster setup without PostgreSQL, AWS or the installed dependencies."""

import os
import sys
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import parquet_descriptor_emulator as emulator


class StockFixtureTest(unittest.TestCase):
    def setUp(self):
        self.bindir = Path(__file__).resolve().parent
        self.env = {"AWS_EMULATOR_BIN": __file__, "PARQUET_FORK_BIN": str(self.bindir)}
        self.version = "190001"
        self.handler = "$libdir/anvai_lake_fdw"
        self.commands = []

    def sql(self, statement):
        self.commands.append(" ".join(statement.split()))
        if "server_version_num" in statement:
            return self.version
        if "probin" in statement:
            return self.handler
        if "unix_socket_directories" in statement:
            return "socket"

    def start(self):
        aws = SimpleNamespace(REGION="test", emulator=lambda _: nullcontext(({}, {}, None)))
        cluster = Mock(return_value=nullcontext(self.sql))
        dependencies = {
            "glue-emulator-read-check": aws,
            "fdw-file-open-admission-check": SimpleNamespace(cluster=cluster, root="test"),
            "embedded_reader_fixture": Mock(),
            "psycopg": Mock(), "psutil": Mock(), "pyarrow": Mock(), "pyarrow.parquet": Mock(),
        }
        with (
            patch.dict(os.environ, self.env, clear=True),
            patch.object(sys, "path", sys.path.copy()),
            patch.dict(sys.modules, dependencies),
            patch.object(emulator, "fixture", return_value=SimpleNamespace()),
            patch("subprocess.check_output", return_value=str(self.bindir)),
        ):
            sys.modules.pop("parquet_descriptor_check", None)
            with emulator.installed_fixture("test") as (study, _, _, _, bindir, stack):
                if self.env.get("PARQUET_STOCK_19") == "1":
                    self.assertIsNot(study.start, sys.modules["parquet_descriptor_check"].start)
                host, _ = study.start(stack, bindir, "catalog", "storage", 1)
                self.assertEqual(host, "socket")
        return cluster.call_args.args[1].name

    def test_fork_default(self):
        self.assertEqual(self.start(), "lakehouse.so")
        self.assertIn("CREATE EXTENSION lakehouse;", " ".join(self.commands))
        self.assertNotIn("CREATE FUNCTION", " ".join(self.commands))

    def test_stock_uses_installed_extension_and_private_diagnostics(self):
        self.env["PARQUET_STOCK_19"] = "1"
        self.assertEqual(self.start(), "anvai_lake_fdw.so")
        sql = " ".join(self.commands)
        self.assertIn("CREATE EXTENSION lakehouse;", sql)
        self.assertNotIn("CREATE SCHEMA", sql)
        ddl, = (statement for statement in self.commands if "CREATE FUNCTION" in statement)
        self.assertTrue(ddl.startswith("BEGIN;") and ddl.endswith("COMMIT;"))
        for name in ("cache_memory_stats", "request_stats"):
            self.assertIn(f"CREATE FUNCTION lakehouse.{name}() RETURNS jsonb", ddl)
            self.assertIn(f"AS '$libdir/anvai_lake_fdw', 'pg_lakehouse_{name}'", ddl)
            self.assertIn(f"REVOKE ALL ON FUNCTION lakehouse.{name}() FROM PUBLIC", ddl)

    def test_stock_rejects_wrong_major_or_module_before_diagnostics(self):
        self.env["PARQUET_STOCK_19"] = "1"
        for self.version, self.handler in (
            ("180006", "$libdir/anvai_lake_fdw"),
            ("200000", "$libdir/anvai_lake_fdw"),
            ("190001", "$libdir/lakehouse"),
        ):
            with self.subTest(version=self.version, handler=self.handler):
                with self.assertRaises(ValueError):
                    self.start()
                self.assertNotIn("CREATE FUNCTION", " ".join(self.commands))
