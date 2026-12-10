import unittest

from export import pin_rounding


class RoundingTest(unittest.TestCase):
    def test_restores_amounts_and_preserves_coordinates(self):
        metric = {"instance": "a"}
        histogram = {
            "count": "3",
            "sum": "2",
            "buckets": [[1, "-1", "1", "3.0000000000000004"]],
        }
        result = [{"metric": metric, "values": [[10, "1.0000000000000002"]],
                   "histograms": [[20, histogram]]}]
        check = {"resultType": "matrix", "result": result, "warnings": ["warning"]}
        record = {"expr": "example", "checks": [check]}
        historical = {"expr": "example", "decimals": ["1", "3", "2"], "checks": [[0, 1, 2, 1]]}

        pin_rounding(record, historical)

        self.assertEqual(check, {
            "resultType": "matrix", "warnings": ["warning"],
            "result": [{"metric": {"instance": "a"}, "values": [[10, "1"]],
                        "histograms": [[20, {"count": "3", "sum": "2",
                                             "buckets": [[1, "-1", "1", "3"]]}]]}],
        })

    def test_rejects_values_beyond_rounding_or_with_invalid_encoding(self):
        historical = {"expr": "example", "decimals": ["100"], "checks": [[0]]}
        for value in ("100.00000001", "NaN", "1_00", 100):
            with self.subTest(value=value):
                result = [{"metric": {}, "value": [10, value]}]
                record = {"expr": "example", "checks": [{"result": result}]}
                with self.assertRaisesRegex(ValueError, "sample value changed"):
                    pin_rounding(record, historical)

    def test_rejects_changed_directive_or_sample_count(self):
        historical = {"expr": "example", "decimals": ["100"], "checks": [[0]]}
        with self.assertRaisesRegex(ValueError, "directive expression or derived check count changed"):
            pin_rounding({"expr": "different", "checks": [{}]}, historical)
        record = {"expr": "example", "checks": [{"result": []}]}
        with self.assertRaisesRegex(ValueError, "sample value count changed"):
            pin_rounding(record, historical)


if __name__ == "__main__":
    unittest.main()
