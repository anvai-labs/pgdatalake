import unittest

from gen_tpcds import CASTS, TABLES, select_sql


class GeneratorTests(unittest.TestCase):
    def test_the_export_is_the_full_set_of_24_tables(self):
        self.assertEqual(len(TABLES), 24)
        self.assertEqual(len(set(TABLES)), 24)
        self.assertIn("inventory", TABLES)
        self.assertIn("ship_mode", TABLES)

    def test_a_table_without_corrections_exports_every_column_as_is(self):
        self.assertEqual(select_sql("store_sales", ["ss_sold_date_sk", "ss_quantity"]),
                         "SELECT * FROM store_sales")

    def test_the_corrected_columns_are_cast_and_the_others_kept_in_order(self):
        self.assertEqual(
            select_sql("inventory", ["inv_date_sk", "inv_item_sk", "inv_warehouse_sk",
                                     "inv_quantity_on_hand"]),
            "SELECT CAST(inv_date_sk AS INTEGER) AS inv_date_sk, "
            "CAST(inv_item_sk AS INTEGER) AS inv_item_sk, "
            "CAST(inv_warehouse_sk AS INTEGER) AS inv_warehouse_sk, inv_quantity_on_hand "
            "FROM inventory")

    def test_every_correction_names_the_tpc_ds_types_of_that_table(self):
        self.assertEqual(set(CASTS), {"inventory"})
        self.assertEqual(set(CASTS["inventory"]),
                         {"inv_date_sk", "inv_item_sk", "inv_warehouse_sk"})
        self.assertTrue(all(sql == "INTEGER" for sql in CASTS["inventory"].values()))

    def test_a_correction_for_a_missing_column_is_refused(self):
        with self.assertRaises(SystemExit):
            select_sql("inventory", ["inv_date_sk"])


if __name__ == "__main__":
    unittest.main()
