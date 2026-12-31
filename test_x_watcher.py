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

    def test_known_live_codes(self):
        for code in ("EATNGOBF", "DETH34HER", "MTNYELLOTID", "MTNYELLOTID3"):
            self.assertEqual(x_watcher.extract_codes_from_text(code), [code])

    def test_elladeyforyou_tweet_still_extracts(self):
        text = (
            "If you missed yesterday's own, MTN brought another one for you today.\n\n"
            "Enjoy ₦2,500 off Chowdeck order with YELLOT1D3MTN.\n"
            "It's valid for today only!\n\n#YelloTide #12DaysOfYelloTide"
        )
        self.assertEqual(x_watcher.extract_codes_from_text(text), ["YELLOT1D3MTN"])

    def test_exe_eris_third_party_tweet_yields_none(self):
        text = (
            "anonapi got attacked and drained last week, lost 1m and forced to "
            "raise prices. 10% of weekly revenue goes to affected users. "
            "1214 users eligible."
        )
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


class FakeRes:
    def __init__(self, status, body):
        import json as _json
        self.status_code = status
        self._body = body
        self.text = _json.dumps(body) if isinstance(body, (dict, list)) else str(body)

    def json(self):
        return self._body


class FakeClient:
    def __init__(self, handler):
        self.handler = handler
        self.urls = []

    async def get(self, url, **kwargs):
        self.urls.append(url)
        return self.handler(url)


class TestFxTwitterFetch(unittest.IsolatedAsyncioTestCase):
    async def test_no_count_and_id_route_and_payload_parsing(self):
        now = int(time.time())

        def handler(url):
            if url.endswith("/2/profile/SomeUser"):
                return FakeRes(200, {"user": {"id": "12345"}})
            if "/2/profile/id:12345/statuses" in url:
                return FakeRes(200, {"code": 200, "results": [
                    {"id": "101", "text": "MTNYELLOTID3", "created_timestamp": now,
                     "author": {"screen_name": "SomeUser", "id": "12345"},
                     "media": {}},
                    {"id": "102", "text": "Use DETH34HER", "created_timestamp": now,
                     "author": {"screen_name": "exe_eris", "id": "99"},
                     "quote": {"id": "55"}, "media": {}},
                ]})
            return FakeRes(404, {"code": 404, "message": "not found"})

        cfg = {"fxtwitter_base": "https://api.fxtwitter.com"}
        client = FakeClient(handler)
        tweets, err = await x_watcher.fetch_fxtwitter(client, cfg, "SomeUser", media=False)
        self.assertIsNone(err)
        self.assertEqual(client.urls, [
            "https://api.fxtwitter.com/2/profile/SomeUser",
            "https://api.fxtwitter.com/2/profile/id:12345/statuses?with_replies=1",
        ])
        self.assertTrue(all("count=20" not in u for u in client.urls))
        self.assertEqual([t["id"] for t in tweets], ["101"])
        self.assertEqual(tweets[0]["created_ts"], float(now))
        self.assertEqual(tweets[0]["photos"], [])
        self.assertEqual(cfg["_fx_user_id_cache"]["someuser"], "12345")

    async def test_media_fallback_logged_without_resetting_statuses_failures(self):
        logs = []

        def handler(url):
            if "/statuses" in url:
                return FakeRes(500, {"code": 500, "message": "boom", "results": []})
            if "/media" in url:
                return FakeRes(200, {"code": 200, "results": [
                    {"id": "201", "text": "EATNGOBF", "created_timestamp": int(time.time()),
                     "author": {"screen_name": "MrBee1785", "id": "185"}, "media": {}}
                ]})
            return FakeRes(404, {"code": 404})

        watcher = x_watcher.XWatcher(
            on_code_detected=lambda *a: None,
            load_json=lambda p: {},
            save_json=lambda p, d: None,
            seen_file="s.json", dispatched_file="d.json",
            cfg={"target_user_names": ["MrBee1785"], "fxtwitter_base": "https://api.fxtwitter.com"},
            logger=logs.append,
        )
        watcher.client = FakeClient(handler)
        tweets = []
        ok = await watcher._poll_fxtwitter(tweets, cycle=1)
        self.assertTrue(ok)
        self.assertEqual(watcher._statuses_consecutive_failures, 1)
        self.assertTrue(any("media fallback MrBee1785 http=200 count=1" in l for l in logs))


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
