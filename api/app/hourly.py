"""Read an atomic hourly analytics snapshot built from committed Silver events."""

from datetime import datetime, timedelta

from fastapi import APIRouter, HTTPException, Query, Request

from wikipulse_core.hourly import HOURLY_WINDOWS

router = APIRouter(prefix="/api/v2/hourly")


def _read(request, wiki, hours):
    if wiki not in request.app.state.hourly_wikis or hours not in HOURLY_WINDOWS:
        raise HTTPException(422, {"code": "INVALID_QUERY", "message": "Invalid wiki or hourly window"})
    try:
        snapshot = request.app.state.activity_store.get_hourly_snapshot(wiki)
    except Exception as exc:
        raise HTTPException(503, {"code": "DEPENDENCY_UNAVAILABLE",
                                  "message": "Kho thống kê theo giờ chưa sẵn sàng."}) from exc
    if snapshot is None:
        raise HTTPException(503, {"code": "DEPENDENCY_UNAVAILABLE",
                                  "message": "Chưa có thống kê theo giờ cho wiki này."})
    end = datetime.fromisoformat(snapshot["end"])
    start = end - timedelta(hours=hours)
    rows = [row for row in snapshot["activity"] if datetime.fromisoformat(row["window_start"]) >= start]
    envelope = {"wiki": wiki, "hours": hours, "window_start": start, "window_end": end,
                "observed_hours": len(rows), "pipeline_mode": request.app.state.hourly_mode}
    return snapshot, envelope, rows


@router.get("/overview")
def overview(request: Request, wiki: str, hours: int = 2):
    """Return hourly activity for the selected and immediately preceding UTC windows."""
    snapshot, envelope, rows = _read(request, wiki, hours)
    start = envelope["window_start"]
    previous_start = start - timedelta(hours=hours)
    previous = [row for row in snapshot.get("activity_history", []) + snapshot["activity"]
                if previous_start <= datetime.fromisoformat(row["window_start"]) < start]
    return {**envelope, "data": rows, "previous_data": previous}


@router.get("/trending")
def trending(request: Request, wiki: str, hours: int = 2, namespace: int | None = None,
             limit: int = Query(20, ge=1, le=100)):
    if namespace is not None and namespace not in range(4):
        raise HTTPException(422, {"code": "INVALID_QUERY", "message": "Unsupported namespace"})
    snapshot, envelope, _ = _read(request, wiki, hours)
    key = f"{hours}:{namespace if namespace is not None else 'all'}"
    rows = snapshot["rankings"].get(key, [])[:limit]
    return {**envelope, "data": rows, "page_activity": {
        row["page_key"]: [point for point in snapshot["page_activity"].get(row["page_key"], [])
                          if datetime.fromisoformat(point["window_start"]) >= envelope["window_start"]]
        for row in rows
    }}
