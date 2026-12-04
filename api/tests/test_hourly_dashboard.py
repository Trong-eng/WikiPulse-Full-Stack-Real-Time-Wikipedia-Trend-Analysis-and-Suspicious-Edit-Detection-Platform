from datetime import datetime, timedelta, timezone
from fastapi.testclient import TestClient
from api.app.main import create_app

END = datetime(2026, 12, 4, 11, tzinfo=timezone.utc)


class Store:
    def health(self): return True
    def close(self): pass

    def get_hourly_snapshot(self, wiki):
        assert wiki == "enwiki"
        return {
            "end": END.isoformat(),
            "activity": [{
                "window_start": (END - timedelta(hours=1)).isoformat(),
                "window_end": END.isoformat(), "event_count": 5, "edit_count": 3,
                "new_page_count": 1, "bot_edit_count": 1, "anonymous_edit_count": 2,
            }],
            "rankings": {},
        }


def test_hourly_overview_preserves_window_and_missing_hour(settings):
    with TestClient(create_app(settings, store_factory=lambda _: Store())) as client:
        url = "/api/v2/hourly/overview"
        result = client.get(url, params={"wiki": "enwiki", "hours": 2})
        assert result.status_code == 200, result.text
        body = result.json()
        assert len(body["data"]) == 1
        assert datetime.fromisoformat(body["window_start"]) == END - timedelta(hours=2)
        assert datetime.fromisoformat(body["window_end"]) == END
        assert body["previous_data"] == []
        assert client.get(url, params={"wiki": "enwiki", "hours": 3}).status_code == 422


def test_hourly_overview_separates_previous_24_hours_without_changing_trending(settings):
    def row(hours_ago):
        return {"window_start": (END - timedelta(hours=hours_ago)).isoformat()}

    class HistoryStore(Store):
        def get_hourly_snapshot(self, wiki):
            return {**super().get_hourly_snapshot(wiki),
                    "activity": [row(hours) for hours in range(24, 0, -1)],
                    "activity_history": [row(hours) for hours in range(48, 24, -1)]}

    params = {"wiki": "enwiki", "hours": 24}
    with TestClient(create_app(settings, store_factory=lambda _: HistoryStore())) as client:
        overview = client.get("/api/v2/hourly/overview", params=params).json()
        assert overview["observed_hours"] == 24
        assert overview["data"] == [row(hours) for hours in range(24, 0, -1)]
        assert overview["previous_data"] == [row(hours) for hours in range(48, 24, -1)]
        overview = client.get("/api/v2/hourly/overview", params={**params, "hours": 2}).json()
        assert overview["previous_data"] == [row(4), row(3)]
        trending = client.get("/api/v2/hourly/trending", params=params).json()
        assert trending["observed_hours"] == 24 and "previous_data" not in trending
