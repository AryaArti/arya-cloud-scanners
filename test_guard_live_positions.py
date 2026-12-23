import types
import forecast_guard as fg

class R:
    def __init__(self, body, code=200):
        self.status_code = code
        self._b = body
    def json(self):
        return self._b

def fake_get(path, params=None, auth=True):
    if path == "/portfolio/positions":
        return R({"market_positions": [
            {"ticker": "KXRAIN-26DEC24-IND", "position_fp": "-1.00"},
            {"ticker": "KXBOXING-X", "position_fp": "1.00"},
            {"ticker": "KXRAIN-OLD", "position_fp": "0.00"},
        ]})
    if path == "/portfolio/orders":
        return R({"orders": [
            {"ticker": "KXLOWTNYC-26DEC24-T30", "book_side": "bid"},
            {"ticker": "KXRAIN-26DEC24-IND", "book_side": "bid"},
        ]})
    return R({}, 404)

def run():
    fake = types.SimpleNamespace(get=fake_get)
    import sys
    sys.modules["kalshi"] = fake
    cfg = {"watches": {
        "KXRAIN-26DEC23-WPB": {"side": "yes"},
        "KXRAIN-26DEC24-CHI": {"side": "yes"},
    }}
    orig = fg.load_json
    fg.load_json = lambda path, default: cfg if "watch_config" in str(path) else orig(path, default)
    w = fg.watched_tickers()
    assert w == {"KXRAIN-26DEC24-IND": "NO", "KXLOWTNYC-26DEC24-T30": "YES"}, w
    fg.live_weather_exposure_saved = fg.live_weather_exposure
    fg.live_weather_exposure = lambda: None
    w2 = fg.watched_tickers()
    assert w2 == {"KXRAIN-26DEC23-WPB": "YES", "KXRAIN-26DEC24-CHI": "YES"}, w2
    print("ok")

if __name__ == "__main__":
    run()
