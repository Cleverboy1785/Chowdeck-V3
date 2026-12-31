import time
import unittest

import x_watcher


class TestCodeExtraction(unittest.TestCase):
    def test_yellot1d3mtn_from_multiline_tweet(self):
        text = (
            "If you missed yesterday's own, MTN brought another one for you today.\n\n"
            "Enjoy ₦2,500 off Chowdeck order with YELLOT1D3MTN.\n"
            "It's valid for today only!\n\n"
            "#YelloTide #12DaysOfYelloTide"
        )
        self.assertEqual(x_watcher.extract_codes_from_text(text), ["YELLOT1D3MTN"])

    def test_standalone_mtnyellotid(self):
        self.assertEqual(x_watcher.extract_codes_from_text("MTNYELLOTID"), ["MTNYELLOTID"])

    def test_standalone_mtnyellotid3(self):
        self.assertEqual(x_watcher.extract_codes_from_text("MTNYELLOTID3"), ["MTNYELLOTID3"])

    def test_wallet_and_100k_false_positives(self):
        text = "Fund your WALLET today for 100K giveaway! #YelloTide #12DaysOfYelloTide"
        self.assertEqual(x_watcher.extract_codes_from_text(text), [])

    def test_meal_voucher_amount_false_positive(self):
        text = "Claim your ₦2,500 meal voucher now on Chowdeck!"
        self.assertEqual(x_watcher.extract_codes_from_text(text), [])


class TestStaleTweetGuards(unittest.IsolatedAsyncioTestCase):
    async def test_max_seen_id_skips_old_ids(self):
        store = {
            "seen.json": {
                "ids": ["500"],
                "initialized": True,
                "max_seen_id": {"boss": 1000},
            },
            "disp.json": {"codes": {}},
        }
        dispatched = []

        def load_json(path):
            return store[path]

        def save_json(path, data):
            store[path] = data

        watcher = x_watcher.XWatcher(
            on_code_detected=lambda code, *a: dispatched.append(code),
            load_json=load_json,
            save_json=save_json,
            seen_file="seen.json",
            dispatched_file="disp.json",
            cfg={"max_tweet_age_minutes": 10},
        )
        now = time.time()
        await watcher.handle_new_tweets([
            {
                "id": "999",
                "text": "Use DECK11",
                "author": "boss",
                "target_handle": "boss",
                "created_ts": now,
            },
            {
                "id": "1001",
                "text": "Use DECK12",
                "author": "boss",
                "target_handle": "boss",
                "created_ts": now,
            },
        ])
        self.assertEqual(dispatched, ["DECK12"])
        self.assertEqual(store["seen.json"]["max_seen_id"]["boss"], 1001)

    async def test_old_tweet_age_marked_seen_without_firing(self):
        store = {
            "seen.json": {"ids": [], "initialized": True, "max_seen_id": {}},
            "disp.json": {"codes": {}},
        }
        dispatched = []

        watcher = x_watcher.XWatcher(
            on_code_detected=lambda code, *a: dispatched.append(code),
            load_json=lambda p: store[p],
            save_json=lambda p, d: store.__setitem__(p, d),
            seen_file="seen.json",
            dispatched_file="disp.json",
            cfg={"max_tweet_age_minutes": 10},
        )
        now = time.time()
        old = {
            "id": "2000",
            "text": "Use OLDCODE1",
            "author": "boss",
            "target_handle": "boss",
            "created_ts": now - 3600,
        }
        await watcher.handle_new_tweets([old])
        self.assertEqual(dispatched, [])
        self.assertIn("2000", store["seen.json"]["ids"])
        self.assertEqual(store["seen.json"]["max_seen_id"]["boss"], 2000)
        fresh = {
            "id": "2001",
            "text": "Use FRESH12",
            "author": "boss",
            "target_handle": "boss",
            "created_ts": now,
        }
        await watcher.handle_new_tweets([fresh])
        self.assertEqual(dispatched, ["FRESH12"])


class TestPeakHoursParsing(unittest.TestCase):
    def test_range(self):
        self.assertEqual(x_watcher.normalize_peak_hours("9-23")[0], "9-23")
        self.assertIsNone(x_watcher.normalize_peak_hours("9-23")[1])

    def test_single_integer_becomes_all_day_with_warning(self):
        norm, warning = x_watcher.normalize_peak_hours("20")
        self.assertEqual(norm, "0-23")
        self.assertIsNotNone(warning)

    def test_id_targets_allowed_in_target_user_names(self):
        watcher = x_watcher.XWatcher(
            on_code_detected=lambda *a: None,
            load_json=lambda p: {},
            save_json=lambda p, d: None,
            seen_file="s.json",
            dispatched_file="d.json",
            cfg={"target_user_names": ["id:12345", "@Elladeyforyou"]},
        )
        self.assertEqual(
            watcher._handles_for("fxtwitter"),
            ["id:12345", "Elladeyforyou"],
        )


if __name__ == "__main__":
    unittest.main()
