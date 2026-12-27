"""Result contract for the fixed stock TPC-DS corpus."""

from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import unittest
from zipfile import ZipFile

from stock_results import compare, corpus, judge, witness


class Contract(unittest.TestCase):
    def test_receipt(self):
        directory = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"
        inputs = (directory / "stock-native-inputs-sf10.json").read_bytes()
        with ZipFile(directory / "stock-results-sf10.zip") as archive:
            data = json.loads(archive.read("results.json"))
            extra = json.loads(archive.read("extra.json"))
            indexed = json.loads(archive.read("indexed.json"))
        self.assertEqual(data["inputs_sha256"], sha256(inputs).hexdigest())
        self.assertEqual(data["source"], "d3e56f857a78a133fc7910577aea4f2715e22bd6")
        pins = {k: v["snapshot_id"] for k, v in json.loads(inputs)["before"].items()}
        pins.update(inventory="0A000", ship_mode="0A000")
        for run in (data, extra, indexed):
            self.assertEqual(run["before"], pins)
            self.assertEqual(run["after"], pins)
            self.assertEqual(run["settings"], data["settings"])
        native, foreign = data["settings"]
        self.assertEqual(native["enable_nestloop"], "off")
        self.assertEqual(foreign["lakehouse.cte_pivot"], "on")
        for arm in (native, foreign):
            self.assertEqual(arm["statement_timeout"], "3min")
        cases = corpus()
        self.assertEqual(set(data["cases"]), set(map(str, cases)))
        missing = {1, 6, 33, 35, 85, 96}
        self.assertEqual(set(indexed["cases"]), {"6", "35", "96"})
        self.assertEqual(set(extra["cases"]), set(map(str, missing)))
        for i, (query, order) in cases.items():
            case = data["cases"][str(i)]
            with self.subTest(i=i):
                self.assertEqual(case["sql_sha256"], sha256(query.encode()).hexdigest())
                if i in missing:
                    self.assertEqual(case["status"], "INCOMPLETE")
                    self.assertEqual((case["phase"], case["state"]), ("native", "57014"))
                    self.assertNotIn("candidate", case)
                    self.assertRegex(extra["cases"][str(i)]["sha256"], "^[0-9a-f]{64}$")
                    if str(i) not in indexed["cases"]:
                        continue
                    prior = case
                    case = indexed["cases"][str(i)]
                    self.assertEqual(prior["sql_sha256"], case["sql_sha256"])
                    self.assertEqual(extra["cases"][str(i)], case["candidate"])
                self.assertEqual(case["status"], "MATCH")
                a, b = case["native"], case["candidate"]
                self.assertEqual(a, b)
                self.assertRegex(a["sha256"], "^[0-9a-f]{64}$")
                self.assertRegex(a["sequence_sha256"], "^[0-9a-f]{64}$")
                self.assertEqual(bool(order), "witness" in case)
                if order:
                    rank = case["witness"]
                    self.assertEqual(rank["types"], [[20, -1], *a["types"]])
                    self.assertEqual(rank["rows"], {63: 147, 69: 101}.get(i, a["rows"]))

    def test_repeat(self):
        directory = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"
        inputs = (directory / "stock-native-inputs-sf10.json").read_bytes()
        with ZipFile(directory / "stock-results-sf10.zip") as archive:
            first, extra, indexed, run = (json.loads(archive.read(name + ".json"))
                                          for name in ("results", "extra", "indexed", "repeat"))
        pinned = json.loads(inputs)
        self.assertEqual(run["source"], "9d6d8cb3fcc38588dbdc28d7cbf4bba51de0f136")
        self.assertEqual(run["inputs_sha256"], sha256(inputs).hexdigest())
        self.assertEqual(run["settings"], first["settings"])
        self.assertEqual(run["bindings_after"],
                         {k: v["snapshot_id"] for k, v in pinned["before"].items()})
        cases, open_files = corpus(), {1, 33, 85}
        self.assertEqual(set(run["cases"]), set(map(str, cases)))
        for i, (query, _) in cases.items():
            case, key = run["cases"][str(i)], str(i)
            with self.subTest(i=i):
                self.assertEqual(case["sql_sha256"], sha256(query.encode()).hexdigest())
                if i in open_files:
                    self.assertEqual(case["status"], "NO_REFERENCE")
                    self.assertEqual(case["candidate"], extra["cases"][key])
                else:
                    native = indexed["cases"].get(key, first["cases"][key])["native"]
                    self.assertEqual(case["status"], "MATCH")
                    self.assertEqual(case["candidate"], native)
        load = run["native_load"]
        self.assertTrue(load["unchanged_after"])
        for part in ("tables", "rows"):
            self.assertEqual(set(load[part]), {
                "catalog_returns", "customer", "customer_address", "date_dim",
                "store", "store_returns", "web_returns"})
        for name, identity in load["tables"].items():
            self.assertEqual(identity, pinned["before"][name])
            self.assertEqual(load["rows"][name], pinned["rows"][name])
        single = run["single_pass"]["cases"]
        self.assertEqual(set(single), set(map(str, open_files)))
        for key, case in single.items():
            self.assertEqual(case["sql_sha256"], sha256(cases[int(key)][0].encode()).hexdigest())
        self.assertEqual((single["1"]["status"], single["1"]["phase"], single["1"]["state"]),
                         ("INCOMPLETE", "native", "57014"))
        for key in ("33", "85"):
            self.assertEqual((single[key]["status"], single[key]["order_check"]),
                             ("MATCH", "full_key"))
            self.assertEqual(single[key]["native"], single[key]["candidate"])
            self.assertEqual(single[key]["candidate"], run["cases"][key]["candidate"])
        average = re.compile(r"\(\s*select avg\(ctr_total_return\)\*1\.2\s+from customer_total_return"
                             r" ctr2\s+where ctr1\.(\w+)\s*=\s*ctr2\.\1\s*\)", re.I)
        self.assertEqual(set(run["rewrite"]), set(map(str, open_files)))
        for key, case in run["rewrite"].items():
            query = cases[int(key)][0]
            (group,) = average.findall(query)
            outer = "from customer_total_return ctr1"
            query = average.sub("g.a", query)
            self.assertEqual(query.count(outer), 1)
            self.assertEqual(case["sql"], query.replace(
                outer, f"{outer} join (select {group} as k, avg(ctr_total_return)*1.2 as a"
                f" from customer_total_return group by {group}) g on g.k = ctr1.{group}"))
            self.assertEqual(case["native_rewrite"], run["cases"][key]["candidate"])

    def test_full_key(self):
        from stock_results import full_key

        rows = [("A", 1), ("A", 2), ("A", 2), ("A", None),
                ("a", 0), ("é", -1), (None, 0)]
        self.assertEqual(full_key(rows, rows), "MATCH")
        self.assertEqual(full_key(rows, rows[::-1]), "MISMATCH")
        self.assertEqual(full_key(rows[::-1], rows[::-1]), "INVALID_REFERENCE")
        self.assertEqual(full_key(rows, rows[:-1]), "MISMATCH")
        self.assertEqual(full_key([(Decimal("1.00"),)], [(Decimal("1"),)]), "MATCH")
        self.assertEqual(full_key([], []), "MATCH")
        self.assertEqual(full_key([(None,), ("a",)], []), "INVALID_REFERENCE")
        with self.assertRaises(ValueError):
            full_key([(True,)], [(1,)])
        with self.assertRaises(ValueError):
            full_key([(Decimal("NaN"),)], [])

    def test_corpus(self):
        cases = corpus()
        self.assertEqual(list(cases), list(range(1, 104)))
        self.assertEqual(sum(bool(order) for sql, order in cases.values()), 93)
        self.assertEqual(sum("WITH TIES" in (witness(sql, order) or "")
                             for sql, order in cases.values()), 81)

    def test_order_and_boundary(self):
        a, b, c, d = [(1, None), (1, "b"), (2, "c"), (2, "d")]
        ranks = [(1, *a), (1, *b), (2, *c), (2, *c), (2, *d)]
        native = [a, b, c, c]
        self.assertEqual(judge(native, [b, a, c, c], ranks, 4), "MATCH")
        self.assertEqual(judge(native, [b, a, d, c], ranks, 4), "TIE_VARIANT")
        for bad in [[a, b, d, d], [a, b, c], [a, b, c, c, d],
                    [a, a, c, c], [c, b, a, c], [a, b, c, (3, "z")]]:
            self.assertEqual(judge(native, bad, ranks, 4), "MISMATCH")
        self.assertEqual(judge(native[::-1], native[::-1], ranks, 4), "INVALID_REFERENCE")
        self.assertEqual(judge([], [], [], 100), "MATCH")
        self.assertEqual(judge([], [a], [], 100), "MISMATCH")
        self.assertEqual(judge([a, b], [b, a], ranks[:2], None), "MATCH")

    def test_unordered(self):
        exact = Decimal("123456789012345678901234567890.0100")
        rows = [(exact,), (None,), (None,)]
        self.assertEqual(judge(rows, [(None,), (Decimal(str(exact)[:-2]),), (None,)], None, None), "MATCH")
        for bad in [[(exact,), (None,)], [(exact,), (None,), (0,)],
                    [(Decimal("123456789012345678901234567890.02"),), (None,), (None,)]]:
            self.assertEqual(judge(rows, bad, None, None), "MISMATCH")
        self.assertEqual(judge([(1,)], [(True,)], None, None), "MISMATCH")


@unittest.skipUnless(os.getenv("R1_TEST_DSN"), "needs a disposable PG19 database")
class Stock(unittest.TestCase):
    def setUp(self):
        import psycopg
        self.db = psycopg.connect(os.environ["R1_TEST_DSN"])
        self.addCleanup(self.db.close)
        self.db.execute("CREATE SCHEMA sample")
        self.db.execute("SET LOCAL search_path = sample, pg_catalog")

    def create_tables(self):
        from psycopg import sql

        fixture = Path(__file__).resolve().parents[2] / "specs/lakehouse/modules/fixtures"
        columns = json.loads((fixture / "stock-native-inputs-sf10.json").read_bytes())["columns"]
        for table, fields in columns.items():
            defs = sql.SQL(", ").join(sql.SQL("{} {}").format(sql.Identifier(k), sql.SQL(t))
                                      for k, t in fields)
            self.db.execute(sql.SQL("CREATE TABLE {} ({})").format(sql.Identifier(table), defs))

    def test_single_pass(self):
        self.create_tables()
        self.db.execute("""
            CREATE SCHEMA candidate;
            INSERT INTO date_dim(d_date_sk,d_year) VALUES (1,2000),(2,2001);
            INSERT INTO store(s_store_sk,s_state) VALUES (1,'TN');
            INSERT INTO customer_address(ca_address_sk,ca_state)
                VALUES (1,'AR'),(2,'TN');
            INSERT INTO customer(c_customer_sk,c_customer_id,c_current_addr_sk)
                SELECT i, 'é', 1 FROM generate_series(1,202) i
                UNION ALL SELECT i+202, 'A', 2 FROM generate_series(1,202) i;
            INSERT INTO store_returns(sr_returned_date_sk,sr_store_sk,
                                      sr_customer_sk,sr_fee)
                SELECT 1,1,i,i%2 FROM generate_series(1,202) i;
            INSERT INTO web_returns(wr_returned_date_sk,wr_returning_addr_sk,
                                    wr_returning_customer_sk,wr_return_amt)
                SELECT 1,1,i,i%2 FROM generate_series(1,202) i;
            INSERT INTO catalog_returns(cr_returned_date_sk,cr_returning_addr_sk,
                                        cr_returning_customer_sk,cr_return_amt_inc_tax)
                SELECT 2,2,i+202,i%2 FROM generate_series(1,202) i
        """)
        for table in ("customer", "customer_address", "date_dim", "store",
                      "store_returns", "web_returns", "catalog_returns"):
            self.db.execute(f"CREATE TABLE candidate.{table} AS TABLE sample.{table}")
        cases = corpus()
        for i in (1, 33, 85):
            args = (self.db, self.db, *cases[i], "sample", "candidate")
            regular = compare(*args)
            self.assertEqual(regular["witness"]["rows"], 101)
            result = compare(*args, single_pass=True)
            self.assertEqual(result["status"], "MATCH")
            self.assertEqual(result["native"]["rows"], 100)
            self.assertEqual(result["native"], regular["native"])
            self.assertNotIn("witness", result)
        self.db.execute("DELETE FROM candidate.customer")
        self.assertEqual(compare(*args, single_pass=True)["status"], "MISMATCH")
        with self.assertRaises(ValueError):
            compare(self.db, self.db, *cases[2], "sample", "candidate", single_pass=True)
        self.db.execute('ALTER TABLE sample.customer ALTER c_customer_id TYPE text COLLATE "C"')
        with self.assertRaises(ValueError):
            compare(*args, single_pass=True)

    def test_all_statements(self):
        self.create_tables()
        for number, (query, order) in corpus().items():
            with self.subTest(number=number):
                self.db.execute("EXPLAIN " + query)
                if order:
                    self.db.execute("EXPLAIN " + witness(query, order))

    def test_incomplete(self):
        self.db.execute("CREATE SCHEMA candidate")
        self.db.execute("CREATE TABLE t(k int)")
        result = compare(self.db, self.db, "SELECT k FROM t", "", "sample", "candidate")
        self.assertEqual(result["status"], "INCOMPLETE")
        self.assertEqual(result["phase"], "candidate")
        self.assertEqual(result["state"], "42P01")
        self.assertEqual(result["native"]["rows"], 0)
        self.assertNotIn("candidate", result)

    def test_nulls_and_descending(self):
        self.db.execute("CREATE SCHEMA candidate")
        self.db.execute("CREATE TABLE t(k int, v text)")
        self.db.execute("INSERT INTO t VALUES (1,'x'), (2,NULL), (2,'z'), (NULL,'null')")
        self.db.execute("CREATE VIEW candidate.t AS SELECT * FROM sample.t")
        sql = "SELECT k, v FROM t ORDER BY k DESC"
        self.assertEqual(compare(self.db, self.db, sql, "c1 DESC", "sample", "candidate")["status"], "MATCH")
        self.assertEqual(compare(self.db, self.db, sql, "c1", "sample", "candidate")["status"],
                         "INVALID_REFERENCE")

    def test_fetch(self):
        self.db.execute("CREATE SCHEMA candidate")
        for schema in ("sample", "candidate"):
            self.db.execute(f"CREATE TABLE {schema}.t(k int, v numeric)")
            self.db.execute(f"INSERT INTO {schema}.t SELECT 1, n FROM generate_series(1, 101) n")
        sql = "SELECT k, v FROM t ORDER BY k LIMIT 100"
        result = compare(self.db, self.db, sql, "c1", "sample", "candidate")
        self.assertIn(result["status"], {"MATCH", "TIE_VARIANT"})
        self.assertEqual(result["witness"]["rows"], 101)
        self.db.execute("ALTER TABLE candidate.t ALTER COLUMN v TYPE numeric(8,2)")
        self.assertEqual(compare(self.db, self.db, sql, "c1", "sample", "candidate")["status"], "TYPE_MISMATCH")


if __name__ == "__main__":
    unittest.main()
