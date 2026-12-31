import base64
import json
import time
import unittest
from unittest.mock import patch

import bot


def make_jwt(exp):
    def enc(obj):
        raw = json.dumps(obj, separators=(",", ":")).encode()
        return base64.urlsafe_b64encode(raw).decode().rstrip("=")
    return f"{enc({'alg': 'HS256', 'typ': 'JWT'})}.{enc({'exp': exp, 'sub': '1'})}.sig"


class FakeRes:
    def __init__(self, status, body):
        self.status_code = status
        self._body = body
        self.text = json.dumps(body) if isinstance(body, (dict, list)) else str(body)

    def json(self):
        return self._body


class FakeClient:
    def __init__(self, responses):
        self.responses = responses
        self.urls = []

    async def get(self, url, **kwargs):
        self.urls.append(url)
        for suffix, res in self.responses.items():
            if url.endswith(suffix):
                return res
        return FakeRes(404, {"message": "not found"})


class TestVouchers(unittest.IsolatedAsyncioTestCase):
    def test_filters_expired_and_invalid_vouchers(self):
        now = 1800000000.0
        payload = {"status": "success", "data": [
            {"code": "DECK11", "title": "N500 off", "is_valid": 1,
             "expiry_time": "2099-10-31T23:59:59.000Z", "usage_count": 0,
             "maximum_usage_count": 1, "voucher_worth": 50000, "vendor_ids": [102555]},
            {"code": "FREESHIP", "title": "Free delivery", "is_valid": 1,
             "expiry_time": "2099-01-01T00:00:00.000Z", "usage_count": 0,
             "maximum_usage_count": 3},
            {"code": "OLDCODE", "title": "Expired", "is_valid": 1,
             "expiry_time": "2020-01-01T00:00:00.000Z", "usage_count": 0},
        ]}
        parsed = bot.parse_vouchers(payload, now=now)
        self.assertEqual([v["code"] for v in parsed], ["DECK11", "FREESHIP"])
        self.assertIn("WAT", parsed[0]["expiry_text"])

    async def test_active_slot_zero_vouchers(self):
        token = make_jwt(time.time() + 86400)
        entry = {"token": token, "phone": "09138972820"}
        res = FakeRes(200, {"data": []})
        old = bot._CD_CLIENT
        bot._CD_CLIENT = FakeClient({"/customer/promo-code": res})
        try:
            info = await bot.fetch_slot_vouchers(entry)
        finally:
            bot._CD_CLIENT = old
        self.assertTrue(info["available"])
        self.assertEqual(info["vouchers"], [])

    async def test_active_slot_two_valid_one_expired(self):
        token = make_jwt(time.time() + 86400)
        payload = {"data": [
            {"code": "A11111", "title": "V1", "is_valid": 1, "expiry_time": "2099-01-01T00:00:00Z"},
            {"code": "B22222", "title": "V2", "is_valid": 1, "expiry_time": "2099-01-01T00:00:00Z"},
            {"code": "C33333", "title": "V3", "is_valid": 1, "expiry_time": "2020-01-01T00:00:00Z"},
        ]}
        old = bot._CD_CLIENT
        bot._CD_CLIENT = FakeClient({"/customer/promo-code": FakeRes(200, payload)})
        try:
            info = await bot.fetch_slot_vouchers({"token": token})
        finally:
            bot._CD_CLIENT = old
        self.assertEqual([v["code"] for v in info["vouchers"]], ["A11111", "B22222"])


class TestHealthStates(unittest.IsolatedAsyncioTestCase):
    def _patch_store(self, entry):
        return patch.object(bot, "load_json", lambda path: {"u": {"1": entry}})

    async def test_expired_401_slot(self):
        entry = {"token": "aged", "phone": "4387985720"}
        async def fake_profile(token, cookies=None):
            return 401, None, {}, "`/customer/profile` → HTTP 401 — signed out"
        with self._patch_store(entry), \
             patch.object(bot, "chow_profile", fake_profile), \
             patch.object(bot, "refresh_slot_token", lambda *a, **k: _async_none()):
            r = await bot.probe_slot_token("u", 1, allow_refresh=False)
        self.assertEqual(r["state"], "expired")
        text = bot.format_accounts_health([r])
        self.assertIn("🔴 S1 · 4387985720", text)
        self.assertIn("Expired — sign in again with /login", text)

    async def test_transient_500_and_429_do_not_hit_profile(self):
        for status in (500, 429):
            old = bot._CD_CLIENT
            client = FakeClient({"/customer/profile": FakeRes(status, {"message": "err"})})
            bot._CD_CLIENT = client
            try:
                st, _phone, _data, _note = await bot.chow_profile("tok")
            finally:
                bot._CD_CLIENT = old
            self.assertEqual(st, status)
            self.assertEqual(client.urls, ["https://api.chowdeck.com/customer/profile"])
            entry = {"token": "tok", "phone": "4387985720"}
            async def fake_profile(token, cookies=None, s=status):
                return s, None, {}, "temporary"
            with self._patch_store(entry), \
                 patch.object(bot, "chow_profile", fake_profile):
                r = await bot.probe_slot_token("u", 1, allow_refresh=False)
            self.assertEqual(r["state"], "error")
            text = bot.format_accounts_health([r])
            self.assertIn(f"Temporary error (HTTP {status})", text)
            self.assertNotIn("404", text)

    async def test_active_slot_and_empty_and_label_and_jwt_exp(self):
        exp = time.time() + 86400 * 28 + 3600 * 14
        entry = {"token": make_jwt(exp), "phone": "09138972820"}
        async def fake_profile(token, cookies=None):
            return 200, "09138972820", {
                "_health": {"name": "Ismail Adedigba", "phone": "09138972820",
                            "path": "/customer/profile", "keys": ["id", "name"]}
            }, "ok"
        with self._patch_store(entry), \
             patch.object(bot, "chow_profile", fake_profile):
            r = await bot.probe_slot_token("u", 1, allow_refresh=False)
        r["vouchers_info"] = {"available": True, "vouchers": [{"code": "X"}]}
        empty = {"slot": "9", "state": "empty", "status": None, "entry": {}}
        text = bot.format_accounts_health([r, empty])
        self.assertIn("🟢 S1 · Ismail Adedigba (09138972820)", text)
        self.assertIn("Token: Active (expires 28d", text)
        self.assertIn("Vouchers: 1 active — see details below", text)
        self.assertIn("⚫ S9 · Empty", text)
        self.assertIn("Summary: 1 active · 0 expired · 0 errors · 1 empty", text)
        self.assertNotIn("S1Ismail", text)
        self.assertGreater(bot.token_seconds_left(entry["token"]), 86400 * 27)


async def _async_none(*args, **kwargs):
    return None


if __name__ == "__main__":
    unittest.main()
