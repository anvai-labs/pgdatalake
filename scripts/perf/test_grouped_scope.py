"""Only qualified, identically bound executions can contribute filter counts."""
from dataclasses import replace
from unittest import TestCase
from unittest.mock import patch

from grouped_scope import IntEquality, classify, scope, predict


class Scope(TestCase):
    def setUp(self):
        self.args = dict(visibility="owner", profile="reader", table="uuid", snapshot=501,
                         template="shape", bindings=(IntEquality(2, 42), IntEquality(2, 42)))
        self.source = scope(**self.args)

    def test_single_dimension_change_invalidates_before_forecast(self):
        self.assertIsNotNone(self.source)
        self.assertEqual(self.source, scope(**self.args))
        for field, value in (("visibility", "other"), ("profile", "policy"), ("table", "replacement"),
                             ("snapshot", 502), ("template", "changed"),
                             ("bindings", (IntEquality(2, 42), IntEquality(2, 41))),
                             ("bindings", (IntEquality(3, 42), IntEquality(2, 42)))):
            target = scope(**dict(self.args, **{field: value}))
            self.assertNotEqual(target, self.source)
            with patch("grouped_scope.subprocess.run") as runner:
                self.assertIsNone(predict(None, self.source, target))
                runner.assert_not_called()

    def test_unsupported_semantics_and_absent_proof(self):
        for other in (IntEquality(1, None), IntEquality(1, True), IntEquality(1, 2**31),
                      IntEquality(1, -2**31-1), IntEquality(1, 3.0), IntEquality(0, 1),
                      IntEquality("x::bigint", 1), ("int8eq", 1, 2), ("is not distinct from", 1, 2)):
            bindings = (self.args["bindings"][0], other)
            self.assertIsNone(classify(bindings))
            self.assertIsNone(scope(**dict(self.args, bindings=bindings)))
        self.assertIsNone(predict(None, None, None))
        for field, value in (("visibility", ""), ("profile", None), ("snapshot", True), ("table", "")):
            self.assertIsNone(scope(**dict(self.args, **{field: value})))

    @patch("grouped_scope.subprocess.run")
    def test_use_exact_scope_even_when_tokens_are_equal(self, runner):
        moved = scope(**dict(self.args, bindings=(IntEquality(2, 41), IntEquality(2, 41))))
        self.assertEqual(classify(moved.bindings), classify(self.source.bindings))
        sample = dict(groups=10, consumers=[[9, 3, 7], [8, 3, 7]], equality=3)
        self.assertIsNone(predict(sample, self.source, moved))
        self.assertIsNone(predict(None, self.source, self.source))
        self.assertIsNone(predict(sample, self.source, replace(self.source, snapshot=501.0)))
        runner.assert_not_called()
        runner.return_value.stdout = "3 3"
        self.assertEqual(predict(sample, self.source, self.source), [3, 3])
        self.assertEqual(runner.call_args.args[0][-10:],
                         ["--equality", "10", "2", "1", "3", "7", "2", "1", "3", "7"])

    def test_tokens_are_local_to_a_producer_and_never_literal_values(self):
        self.assertEqual(classify((IntEquality(8, -90), IntEquality(8, -90),
                                   IntEquality(8, 400), IntEquality(9, -90))),
                         [(8, 1), (8, 1), (8, 2), (9, 1)])
