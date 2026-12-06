"""A small, timeout-bound client for the serving contract.

The client returns explicit states for the UI. It never fills missing activity
with zeros, retries silently, or substitutes fixture data for an API response.
"""

import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from math import isfinite
from typing import Any, Literal
from urllib.parse import quote

import httpx

ALLOWED_RISK_REASONS = ("LARGE_DELETION", "REVERT_PATTERN", "ANONYMOUS_EDIT")
DISCLAIMER_TEXT = "Điểm dùng để ưu tiên xem xét, không kết luận phá hoại."


@dataclass(frozen=True)
class APIResult:
    state: Literal["ok", "empty", "not_implemented", "unavailable", "error"]
    payload: dict[str, Any] | None = None
    status_code: int | None = None
    message: str = ""
    error_code: str | None = None


def _parse_error_detail(payload: dict[str, Any]) -> tuple[str | None, str | None]:
    detail = payload.get("detail")
    if isinstance(detail, dict):
        code = detail.get("code")
        message = detail.get("message")
        return (
            code if isinstance(code, str) else None,
            message if isinstance(message, str) else None,
        )
    return None, None


class APIClient:
    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 5.0,
        transport: httpx.BaseTransport | None = None,
    ):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.transport = transport

    def _policy2_client(self, wiki, *, timeout=None):
        internal = os.environ.get("DASHBOARD_ENWIKI_CONTINUITY_API_URL") if wiki == "enwiki" else None
        if not internal and timeout is None:
            return self
        return APIClient(internal or self.base_url, timeout=timeout or self.timeout, transport=self.transport)

    def _get(self, path: str, params: dict[str, Any] | None = None) -> APIResult:
        try:
            with httpx.Client(
                base_url=self.base_url, timeout=self.timeout, transport=self.transport
            ) as client:
                response = client.get(path, params=params)
        except httpx.TimeoutException:
            return APIResult(
                "unavailable", message="API phản hồi quá thời gian. Hãy thử làm mới."
            )
        except httpx.RequestError:
            return APIResult(
                "unavailable", message="Không thể kết nối API. Hãy kiểm tra System Status."
            )

        try:
            payload = response.json()
        except ValueError:
            return APIResult(
                "error",
                status_code=response.status_code,
                message=f"API HTTP {response.status_code} trả về JSON không hợp lệ.",
            )
        if not isinstance(payload, dict):
            return APIResult(
                "error",
                status_code=response.status_code,
                message="API trả về dữ liệu không đúng contract (cần JSON object).",
            )

        error_code, _ = _parse_error_detail(payload)

        if response.status_code == 501:
            return APIResult(
                "not_implemented",
                payload,
                501,
                "API HTTP 501 · Chưa triển khai.",
                error_code=error_code or "NOT_IMPLEMENTED",
            )
        if response.status_code >= 500:
            if error_code == "CAPACITY_EXCEEDED":
                return APIResult(
                    "error",
                    payload,
                    response.status_code,
                    "Dữ liệu cửa sổ vượt quá giới hạn 5.000 dòng, "
                    "vui lòng thu hẹp bộ lọc hoặc chọn cửa sổ khác.",
                    error_code=error_code,
                )
            return APIResult(
                "unavailable",
                payload,
                response.status_code,
                f"API HTTP {response.status_code} · Dịch vụ chưa sẵn sàng.",
                error_code=error_code,
            )
        if not response.is_success:
            if error_code == "EVENT_NOT_FOUND":
                msg = "Không tìm thấy sự kiện với event_id này (có thể đã hết hạn TTL 7 ngày)."
            elif error_code == "INVALID_QUERY":
                msg = (
                    f"Tham số truy vấn không hợp lệ (HTTP {response.status_code}). "
                    "Hãy kiểm tra wiki và các bộ lọc."
                )
            else:
                msg = f"Yêu cầu lỗi · API HTTP {response.status_code}."
            return APIResult(
                "error",
                payload,
                response.status_code,
                msg,
                error_code=error_code,
            )
        return APIResult("ok", payload, response.status_code)

    def get_activity(
        self, wiki: str = "enwiki", *, window: str | None = None, limit: int = 20
    ) -> APIResult:
        params: dict[str, Any] = {"wiki": wiki, "limit": limit}
        if window is not None:
            params["window"] = window
        result = self._get("/api/v1/activity", params)
        if result.state != "ok":
            return result
        if not _valid_activity(result.payload, wiki):
            return APIResult(
                "error",
                status_code=result.status_code,
                message="Phản hồi activity không đúng contract; chưa thể hiển thị chỉ số.",
            )
        if not result.payload["data"]:
            return APIResult("empty", result.payload, result.status_code)
        return result

    def get_health(self) -> APIResult:
        return self._get("/health")

    def _get_history(self, kind, wiki, *, start=None, end=None, period="day",
                     expected_version=None, limit=20) -> APIResult:
        from dashboard.history_contract import valid_response, window

        params = {"wiki": wiki}
        try:
            if (start is None) != (end is None) or kind == "recovery-jobs" and start is None:
                raise ValueError("both boundaries required")
            if start is not None:
                max_months = 12 if kind == "recovery-jobs" else 24
                lower, upper = window(start, end, max_months)
                params.update(start=lower.isoformat(), end=upper.isoformat())
            if kind == "revisions":
                if period not in ("day", "week", "month"):
                    raise ValueError("invalid period")
                params["period"] = period
            if kind == "recovery-jobs":
                if type(limit) is not int or not 1 <= limit <= 100:
                    raise ValueError("invalid limit")
                params["limit"] = limit
        except (ValueError, TypeError, OverflowError, AttributeError):
            months = 12 if kind == "recovery-jobs" else 24
            return APIResult("error", message=f"Khoảng lịch sử cần timezone và tối đa {months} tháng lịch.",
                             error_code="INVALID_QUERY")
        result = self._get(f"/api/v1/history/{kind}", params)
        if result.state != "ok":
            messages = {
                "HISTORY_NOT_FOUND": "Chưa có publication lịch sử cho wiki này.",
                "INVALID_QUERY": "Khoảng UTC không hợp lệ; kiểm tra scope và biên ngày publication.",
                "CAPACITY_EXCEEDED": "Truy vấn lịch sử vượt giới hạn; hãy thu hẹp khoảng yêu cầu.",
                "DEPENDENCY_UNAVAILABLE": "Nguồn lịch sử chưa sẵn sàng; chưa biết số revision.",
            }
            return APIResult(result.state, status_code=result.status_code,
                             message=messages.get(result.error_code, result.message),
                             error_code=result.error_code if result.error_code in {
                                 *messages, "NOT_IMPLEMENTED"} else None)
        if not valid_response(result.payload, kind, wiki, start, end, period, expected_version, limit):
            return APIResult("error", status_code=result.status_code,
                             message="Phản hồi lịch sử không đúng contract/scope/version; hãy tải lại.")
        return APIResult("empty" if not result.payload["data"] else "ok", result.payload,
                         result.status_code)

    def get_history_revisions(self, wiki: str, *, start: datetime | None = None,
                              end: datetime | None = None, period: str = "day",
                              expected_version: str | None = None) -> APIResult:
        return self._get_history("revisions", wiki, start=start, end=end, period=period,
                                 expected_version=expected_version)

    def get_history_continuity(self, wiki: str, *, start: datetime, end: datetime) -> APIResult:
        return self._get_continuity(wiki, start=start, end=end)

    def get_continuity_scope(self, wiki: str) -> APIResult:
        """Read scope metadata without substituting frozen publication bounds."""
        from dashboard.history_contract import utc

        result = self._get('/api/v2/history/continuity-scope', {'wiki': wiki})
        if result.state != 'ok':
            return APIResult(result.state, status_code=result.status_code,
                             message='Kho continuity chưa sẵn sàng; phạm vi chưa biết.',
                             error_code=result.error_code)
        payload = result.payload
        try:
            if (not isinstance(payload, dict) or set(payload) != {
                    'wiki', 'scope_start', 'tx', 'as_of', 'generation', 'policy_version'}
                    or payload['wiki'] != wiki or type(payload['generation']) is not int
                    or payload['generation'] < 1 or type(payload['policy_version']) is not int
                    or payload['policy_version'] != 1):
                raise ValueError('invalid scope')
            start, tx, now = (utc(payload[name]) for name in ('scope_start', 'tx', 'as_of'))
            if not start <= tx <= now:
                raise ValueError('invalid scope bounds')
        except (TypeError, ValueError, AttributeError, OverflowError, KeyError):
            return APIResult('error', status_code=result.status_code,
                             message='Phản hồi phạm vi continuity không hợp lệ.')
        return result

    def get_continuous_revisions(self, wiki: str, *, start: datetime, end: datetime,
                                 period: str = "day") -> APIResult:
        return self._get_continuity(wiki, start=start, end=end, period=period)

    def get_policy2_revisions(self, wiki: str, *, start: datetime, end: datetime,
                              period: str = 'day') -> APIResult:
        return self._get_continuity(wiki, start=start, end=end, period=period, policy_version=2)

    def _hourly_client(self):
        base_url = os.environ.get("DASHBOARD_HOURLY_API_URL")
        return APIClient(base_url, timeout=self.timeout, transport=self.transport) if base_url else self

    def get_hourly_overview(self, wiki: str, *, hours: int) -> APIResult:
        return self._hourly_client()._get("/api/v2/hourly/overview", {"wiki": wiki, "hours": hours})

    def get_hourly_trending(self, wiki: str, *, hours: int, namespace: int | None, limit: int) -> APIResult:
        params = {"wiki": wiki, "hours": hours, "limit": limit}
        if namespace is not None:
            params["namespace"] = namespace
        return self._hourly_client()._get("/api/v2/hourly/trending", params)

    def get_continuous_page_scope(self, wiki: str) -> APIResult:
        result = self._policy2_client(wiki)._get('/api/v2/history/continuous-pages-scope', {'wiki': wiki})
        if result.state != 'ok':
            return result
        try:
            payload = result.payload
            if (set(payload) != {'wiki', 'scope_start', 'tx', 'as_of', 'generation', 'policy_version'}
                    or not _valid_page_scope(payload, wiki)):
                raise ValueError('invalid page scope')
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            return APIResult('error', status_code=result.status_code, message='Phạm vi xếp hạng không hợp lệ.')
        return result

    def get_continuous_pages(self, wiki: str, *, start: datetime, end: datetime, limit: int = 20) -> APIResult:
        from dashboard.history_contract import utc, window

        try:
            lower, upper = window(start, end)
            if type(limit) is not int or not 1 <= limit <= 100:
                raise ValueError('invalid limit')
        except (ValueError, TypeError, AttributeError, OverflowError):
            return APIResult('error', message='Khoảng xếp hạng không hợp lệ.')
        client = self._policy2_client(wiki, timeout=max(self.timeout, 180.0))
        result = client._get('/api/v2/history/continuous-pages', {
            'wiki': wiki, 'start': lower.isoformat(), 'end': upper.isoformat(), 'limit': limit})
        if result.state != 'ok':
            return result
        try:
            payload = result.payload
            rows = payload['data']
            counts = [payload[key] for key in ('observed_revision_count', 'indexed_revision_count',
                                               'missing_page_id_count')]
            keys = [(row['page_id'], row['revision_count']) for row in rows]
            if (not _valid_page_scope(payload, wiki) or utc(payload['start']) != lower
                    or utc(payload['end']) != upper
                    or not utc(payload['scope_start']) <= lower < upper <= utc(payload['as_of'])
                    or not isinstance(rows, list) or len(rows) > limit
                    or any(not _is_non_neg_int(value) for value in counts) or counts[0] != counts[1] + counts[2]
                    or any(type(page) is not int or page <= 0 or type(count) is not int or count <= 0
                           for page, count in keys)
                    or len({page for page, _ in keys}) != len(keys)
                    or keys != sorted(keys, key=lambda row: (-row[1], row[0]))
                    or sum(count for _, count in keys) > counts[1] or bool(rows) != bool(counts[1])):
                raise ValueError('invalid ranking')
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            return APIResult('error', status_code=result.status_code, message='Xếp hạng continuity không hợp lệ.')
        return APIResult('ok' if rows else 'empty', payload, result.status_code)

    def get_frozen_continuous_revisions(self, wiki: str, *, start: datetime, end: datetime,
                                        period: str, expected_scope: datetime,
                                        expected_cutoff: datetime) -> APIResult:
        """Explicit frozen v2: never fall back to LIVE or query beyond trusted cutoff."""
        from dashboard.history_contract import window

        try:
            lower, upper = window(start, end)
            scope, cutoff = window(expected_scope, expected_cutoff)
            if period not in ("day", "week", "month") or not scope <= lower < upper <= cutoff:
                raise ValueError("invalid frozen range")
        except (ValueError, TypeError, AttributeError, OverflowError):
            return APIResult("error", message="Khoảng phải nằm trong phạm vi ảnh chụp UTC.",
                             error_code="INVALID_QUERY")
        frozen_client = APIClient(self.base_url, timeout=120.0, transport=self.transport)
        result = frozen_client._get("/api/v2/history/frozen-continuous-revisions", {
            "wiki": wiki, "start": lower.isoformat(), "end": upper.isoformat(), "period": period,
        })
        if result.state != "ok":
            return APIResult(result.state, status_code=result.status_code,
                             message="Ảnh chụp chưa sẵn sàng hoặc không khớp cấu hình.",
                             error_code=result.error_code if result.error_code in {
                                 "HISTORY_NOT_FOUND", "INVALID_QUERY", "DEPENDENCY_UNAVAILABLE",
                                 "CAPACITY_EXCEEDED", "NOT_IMPLEMENTED"} else None)
        if not _valid_frozen_continuity(result.payload, wiki, lower, upper, period, scope, cutoff):
            return APIResult("error", status_code=result.status_code,
                             message="Phản hồi ảnh chụp không đúng contract hoặc phạm vi.")
        return result

    def _get_continuity(self, wiki, *, start, end, period=None, policy_version=1) -> APIResult:
        from dashboard.history_contract import window

        periods = ("day", "week", "month")
        if policy_version == 2:
            periods += ("minute", "5min", "15min", "hour")
        try:
            lower, upper = window(start, end)
            if period is not None and period not in periods:
                raise ValueError("invalid period")
        except (ValueError, TypeError, AttributeError, OverflowError):
            return APIResult("error", message="Khoảng LIVE cần timezone, start < end và tối đa 24 tháng lịch.",
                             error_code="INVALID_QUERY")
        params = {"wiki": wiki, "start": lower.isoformat(), "end": upper.isoformat()}
        if period is not None:
            params["period"] = period
        route = "continuity" if period is None else "continuous-revisions"
        client = self._policy2_client(wiki) if policy_version == 2 else self
        result = client._get(f"/api/v{policy_version}/history/{route}", params)
        if result.state != "ok":
            messages = {
                "HISTORY_NOT_FOUND": "Chưa có state continuity LIVE cho wiki này.",
                "INVALID_QUERY": "Khoảng LIVE phải nằm trong [scope_start, as_of); hãy kiểm tra biên UTC hoặc thu hẹp khoảng.",
                "DEPENDENCY_UNAVAILABLE": "Kho continuity LIVE chưa sẵn sàng; T_x và số revision chưa biết.",
                "CAPACITY_EXCEEDED": "Truy vấn continuity vượt giới hạn; hãy thu hẹp khoảng LIVE.",
            }
            return APIResult(result.state, status_code=result.status_code,
                             message=messages.get(result.error_code, result.message),
                             error_code=result.error_code if result.error_code in {
                                 *messages, "NOT_IMPLEMENTED"} else None)
        if not _valid_continuity(result.payload, wiki, lower, upper, period, policy_version=policy_version):
            return APIResult("error", status_code=result.status_code,
                             message="Phản hồi continuity LIVE không đúng contract/scope; T_x và số revision chưa biết.")
        return result

    def get_history_coverage(self, wiki: str, *, start: datetime | None = None,
                            end: datetime | None = None,
                            expected_version: str | None = None) -> APIResult:
        return self._get_history("coverage", wiki, start=start, end=end,
                                 expected_version=expected_version)

    def get_history_recovery_jobs(self, wiki: str, *, start: datetime, end: datetime,
                                 limit: int = 20) -> APIResult:
        return self._get_history("recovery-jobs", wiki, start=start, end=end, limit=limit)

    def get_history_pages(self, wiki: str, *, start: datetime, end: datetime,
                          limit: int = 20, expected_version: str | None = None) -> APIResult:
        """Read a bounded ranking and check its scope before presenting it."""
        from dashboard.history_contract import window

        try:
            lower, upper = window(start, end)
            if type(limit) is not int or not 1 <= limit <= 100:
                raise ValueError("invalid limit")
        except (ValueError, TypeError, AttributeError, OverflowError):
            return APIResult("error", message="Khoảng lịch sử không hợp lệ.")
        # Aggregating a full year of pages can take longer than LIVE endpoints.
        history_client = APIClient(self.base_url, timeout=max(self.timeout, 60.0), transport=self.transport)
        result = history_client._get("/api/v1/history/pages", {
            "wiki": wiki, "start": lower.isoformat(), "end": upper.isoformat(), "limit": limit,
        })
        if result.state != "ok":
            return result
        payload = result.payload
        try:
            rows = payload["data"]
            counts = [payload[field] for field in (
                "total_revision_count", "indexed_revision_count", "missing_page_id_count")]
            keys = [(row["page_id"], row["revision_count"]) for row in rows]
            if (payload["wiki"] != wiki or _as_utc(payload["start"]) != lower
                    or _as_utc(payload["end"]) != upper
                    or (expected_version is not None and payload["dataset_version"] != expected_version)
                    or payload["coverage"] not in ("unverified", "gap")
                    or not isinstance(rows, list) or len(rows) > limit
                    or any(not _is_non_neg_int(value) for value in counts)
                    or counts[0] != counts[1] + counts[2]
                    or any(type(page) is not int or page <= 0 or type(count) is not int or count <= 0
                           for page, count in keys)
                    or len({page for page, _ in keys}) != len(keys)
                    or keys != sorted(keys, key=lambda row: (-row[1], row[0]))
                    or sum(count for _, count in keys) > counts[1]):
                raise ValueError("invalid history page ranking")
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            return APIResult("error", status_code=result.status_code,
                             message="Phản hồi xếp hạng lịch sử không đúng dữ liệu yêu cầu.")
        return APIResult("ok" if rows else "empty", payload, result.status_code)

    def get_activity_range(self, wiki: str, *, start: datetime, end: datetime) -> APIResult:
        """Fetch and validate all observed one-minute windows in [start, end)."""
        from dashboard.overview_aggregation import aggregate_activity

        result = self._get(
            "/api/v1/activity/range",
            {"wiki": wiki, "start": start.isoformat(), "end": end.isoformat()},
        )
        if result.state != "ok":
            return result
        try:
            if not _valid_activity(result.payload, wiki):
                raise ValueError("invalid activity envelope")
            aggregate_activity(result.payload["data"], start, end)
        except (ValueError, TypeError, KeyError):
            return APIResult(
                "error", status_code=result.status_code,
                message="Phản hồi activity không đúng contract; chưa thể hiển thị chỉ số.",
            )
        if not result.payload["data"]:
            return APIResult("empty", result.payload, result.status_code)
        return result

    def get_trends(
        self, wiki: str = "enwiki", *, window: str | None = None, limit: int = 20
    ) -> APIResult:
        params: dict[str, Any] = {"wiki": wiki, "limit": limit}
        if window is not None:
            params["window"] = window
        result = self._get("/api/v1/trends", params)
        if result.state != "ok":
            return result
        if not _valid_trends(result.payload, wiki):
            return APIResult(
                "error",
                status_code=result.status_code,
                message="Phản hồi trends không đúng contract; chưa thể hiển thị bảng xu hướng.",
            )
        if not result.payload["data"]:
            return APIResult("empty", result.payload, result.status_code)
        return result

    def get_trends_v2(
        self, wiki: str, *, duration_minutes: int, limit: int,
        namespace: int | None = None, window_start: datetime | None = None,
    ) -> APIResult:
        params: dict[str, Any] = {"wiki": wiki, "duration_minutes": duration_minutes, "limit": limit}
        if namespace is not None:
            params["namespace"] = namespace
        if window_start is not None:
            params["window_start"] = window_start.isoformat()
        result = self._get("/api/v2/trends", params)
        if result.state != "ok":
            return result
        if not _valid_trends_v2(result.payload, wiki, duration_minutes, namespace, window_start, limit):
            return APIResult("error", status_code=result.status_code,
                             message="Phản hồi xu hướng không đúng contract.")
        if not result.payload["data"]:
            return APIResult("empty", result.payload, result.status_code)
        return result

    def get_page_activity(
        self, wiki: str, page_keys: list[str], *, start: datetime, end: datetime,
    ) -> APIResult:
        result = self._get("/api/v2/trends/page-activity", {
            "wiki": wiki, "page_key": page_keys, "start": start.isoformat(), "end": end.isoformat(),
        })
        if result.state != "ok":
            return result
        if not _valid_page_activity(result.payload, wiki, page_keys, start, end):
            return APIResult("error", status_code=result.status_code,
                             message="Phản hồi lịch sử trang không đúng contract.")
        if not result.payload["data"]:
            return APIResult("empty", result.payload, result.status_code)
        return result

    def get_suspicious_edits(
        self,
        wiki: str = "enwiki",
        *,
        window: str | None = None,
        minutes: int = 5,
        min_score: int = 0,
        limit: int = 20,
        include_bots: bool = True,
        risk_reason: str | None = None,
    ) -> APIResult:
        params: dict[str, Any] = {
            "wiki": wiki,
            "minutes": minutes,
            "min_score": min_score,
            "limit": limit,
        }
        if window is not None:
            params["window"] = window
        if not include_bots:
            params["include_bots"] = "false"
        if risk_reason is not None:
            params["risk_reason"] = risk_reason
        result = self._get("/api/v1/suspicious-edits", params)
        if result.state != "ok":
            return result
        if not _valid_suspicious_edits(result.payload, wiki):
            return APIResult(
                "error",
                status_code=result.status_code,
                message="Phản hồi suspicious-edits không đúng contract; chưa thể hiển thị.",
            )
        rows = result.payload["data"]
        if len(rows) > limit or any(
            row["risk_score"] < min_score or (not include_bots and row["is_bot"])
            or (risk_reason is not None and risk_reason not in row["risk_reasons"])
            for row in rows
        ):
            return APIResult("error", status_code=result.status_code,
                             message="Dữ liệu trả về không khớp bộ lọc đã chọn.")
        if not result.payload["data"]:
            return APIResult("empty", result.payload, result.status_code)
        return result

    def get_event(self, event_id: str) -> APIResult:
        result = self._get(f"/api/v1/events/{quote(event_id, safe='')}")
        if result.state != "ok":
            return result
        if not _valid_event_detail(result.payload) or result.payload["data"].get("event_id") != event_id:
            return APIResult(
                "error",
                status_code=result.status_code,
                message="Phản hồi chi tiết sự kiện không đúng contract.",
            )
        return result


def _is_utc(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return timestamp.utcoffset() == timedelta(0)
    except ValueError:
        return False


def _valid_envelope(payload: dict[str, Any], *, require_provisional: bool = True) -> bool:
    if (
        payload.get("source") != "cassandra"
        or payload.get("pipeline_mode") not in ("LIVE", "REPLAY")
        or not _is_utc(payload.get("generated_at"))
    ):
        return False
    if require_provisional and not isinstance(payload.get("provisional"), bool):
        return False
    return True


def _is_non_neg_int(value: Any) -> bool:
    return type(value) is int and value >= 0


def _valid_activity(payload: dict[str, Any], wiki: str) -> bool:
    if not isinstance(payload.get("data"), list) or not _valid_envelope(payload):
        return False
    counts = (
        "event_count",
        "edit_count",
        "new_page_count",
        "anonymous_edit_count",
        "bot_edit_count",
    )
    for row in payload["data"]:
        if not isinstance(row, dict) or row.get("wiki") != wiki:
            return False
        if not all(_is_utc(row.get(field)) for field in ("window_start", "window_end", "updated_at")):
            return False
        if not all(_is_non_neg_int(row.get(field)) for field in counts):
            return False
    return True


def _valid_trends(payload: dict[str, Any], wiki: str) -> bool:
    data = payload.get("data")
    if not isinstance(data, list) or not _valid_envelope(payload):
        return False
    window_start = payload.get("window_start")
    window_end = payload.get("window_end")
    if not data:
        if (window_start is None) != (window_end is None):
            return False
        if window_start is not None and not (_is_utc(window_start) and _is_utc(window_end)):
            return False
        return True
    if not (_is_utc(window_start) and _is_utc(window_end)):
        return False

    for row in data:
        if not isinstance(row, dict) or row.get("wiki") != wiki:
            return False
        if not isinstance(row.get("page_key"), str):
            return False
        if row.get("page_title") is not None and not isinstance(row.get("page_title"), str):
            return False
        if row.get("namespace") is not None and type(row.get("namespace")) is not int:
            return False
        if not (_is_utc(row.get("window_start")) and _is_utc(row.get("window_end"))):
            return False
        if not all(
            _is_non_neg_int(row.get(f)) for f in ("edit_count", "unique_editors", "abs_byte_delta")
        ):
            return False
        score = row.get("trend_score")
        if not isinstance(score, (int, float)) or isinstance(score, bool) or score < 0:
            return False
    return True


def _as_utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _valid_page_scope(payload, wiki):
    from dashboard.history_contract import utc

    if (not isinstance(payload, dict) or payload.get('wiki') != wiki
            or type(payload.get('generation')) is not int or payload['generation'] < 1
            or type(payload.get('policy_version')) is not int or payload['policy_version'] != 2):
        return False
    scope, tx, now = (utc(payload[key]) for key in ('scope_start', 'tx', 'as_of'))
    return scope <= tx <= now


def _valid_continuity(payload, wiki, start, end, period, *, policy_version=1):
    from dashboard.history_contract import _bucket_end, _bucket_start

    fields = {"wiki", "scope_start", "tx", "as_of", "lag_seconds", "policy_version",
              "generation", "revision_count", "conflict_count", "segments"}
    if period is not None:
        fields.update(("period", "data"))
    try:
        if not isinstance(payload, dict) or set(payload) != fields or payload["wiki"] != wiki:
            return False
        if not all(_is_utc(payload[key]) for key in ("scope_start", "tx", "as_of")):
            return False
        scope_start, tx, as_of = (_as_utc(payload[key]) for key in ("scope_start", "tx", "as_of"))
        lag = payload["lag_seconds"]
        if (not scope_start <= tx <= as_of or not scope_start <= start < end <= as_of
                or type(lag) not in (int, float) or not isfinite(lag)
                or abs(lag - (as_of - tx).total_seconds()) > 0.000001
                or type(payload["policy_version"]) is not int or payload["policy_version"] != policy_version
                or not all(_is_non_neg_int(payload[key]) for key in (
                    "generation", "revision_count", "conflict_count"))):
            return False
        segments = payload["segments"]
        if not isinstance(segments, list) or not 1 <= len(segments) <= 100_000:
            return False
        cursor = start
        for segment in segments:
            if (not isinstance(segment, dict) or set(segment) != {"start", "end", "status"}
                    or not all(_is_utc(segment[key]) for key in ("start", "end"))):
                return False
            lower, upper = _as_utc(segment["start"]), _as_utc(segment["end"])
            status = segment["status"]
            if (lower != cursor or not lower < upper <= end
                    or status not in ("full", "data", "gap")
                    or (status == "full" and upper > tx)
                    or (status != "full" and lower < tx)):
                return False
            cursor = upper
        if cursor != end:
            return False
        if period is None:
            return True
        rows = payload["data"]
        if payload["period"] != period or not isinstance(rows, list) or not 1 <= len(rows) <= 733:
            return False
        cursor = _bucket_start(start, period)
        total = 0
        segment_index = 0
        for row in rows:
            if (not isinstance(row, dict) or set(row) != {"bucket_start", "bucket_end", "interval_start",
                                                        "interval_end", "revision_count", "observed_revision_count",
                                                        "coverage"}
                    or not all(_is_utc(row[key]) for key in (
                        "bucket_start", "bucket_end", "interval_start", "interval_end"))):
                return False
            stop = _bucket_end(cursor, period)
            lower, upper = max(cursor, start), min(stop, end)
            if (cursor >= end or _as_utc(row["bucket_start"]) != cursor
                    or _as_utc(row["bucket_end"]) != stop
                    or _as_utc(row["interval_start"]) != lower
                    or _as_utc(row["interval_end"]) != upper):
                return False
            while segment_index < len(segments) and _as_utc(segments[segment_index]["end"]) <= lower:
                segment_index += 1
            index, statuses = segment_index, set()
            while index < len(segments) and _as_utc(segments[index]["start"]) < upper:
                statuses.add(segments[index]["status"])
                index += 1
            expected = "gap" if "gap" in statuses else "data" if "data" in statuses else "full"
            count, observed, coverage = row["revision_count"], row["observed_revision_count"], row["coverage"]
            if (not statuses or not _is_non_neg_int(observed) or coverage != expected
                    or (coverage == "gap" and count is not None)
                    or (coverage != "gap" and (not _is_non_neg_int(count) or count != observed))
                    or (coverage == "data" and observed == 0)):
                return False
            total += observed
            cursor = stop
        return cursor >= end and total == payload["revision_count"]
    except (KeyError, ValueError, TypeError, AttributeError, OverflowError):
        return False


def _valid_frozen_continuity(payload, wiki, start, end, period, expected_scope, expected_cutoff):
    extra = {"source_mode", "is_live", "snapshot_cutoff", "cutoff_semantics", "capture_start",
             "capture_end", "server_now", "snapshot_backfill_lag_seconds", "snapshot_age_seconds_min",
             "snapshot_age_seconds_max"}
    try:
        base = {"wiki", "scope_start", "tx", "policy_version", "generation", "revision_count",
                "conflict_count", "segments", "period", "data"}
        if (not isinstance(payload, dict) or set(payload) != base | extra
                or payload["source_mode"] != "frozen" or payload["is_live"] is not False
                or payload["cutoff_semantics"] != "event_time_upper_bound"
                or payload["conflict_count"] != 0 or not _is_non_neg_int(payload["generation"])
                or payload["generation"] < 1):
            return False
        keys = ("scope_start", "snapshot_cutoff", "capture_start", "capture_end", "server_now")
        if not all(_is_utc(payload[key]) for key in keys):
            return False
        scope, cutoff, capture_start, capture_end, now = (_as_utc(payload[key]) for key in keys)
        if (scope != expected_scope or cutoff != expected_cutoff
                or not scope <= start < end <= cutoff <= capture_start <= capture_end <= now):
            return False
        numbers = ("snapshot_backfill_lag_seconds", "snapshot_age_seconds_min", "snapshot_age_seconds_max")
        if any(type(payload[key]) not in (int, float) or not isfinite(payload[key]) or payload[key] < 0
               for key in numbers):
            return False
        if (abs(payload["snapshot_age_seconds_min"] - (now - capture_end).total_seconds()) > 0.000001
                or abs(payload["snapshot_age_seconds_max"] - (now - capture_start).total_seconds()) > 0.000001):
            return False
        base_payload = {key: payload[key] for key in base}
        base_payload["as_of"] = payload["snapshot_cutoff"]
        base_payload["lag_seconds"] = payload["snapshot_backfill_lag_seconds"]
        return _valid_continuity(base_payload, wiki, start, end, period)
    except (KeyError, ValueError, TypeError, AttributeError, OverflowError):
        return False


def _valid_trends_v2(payload, wiki, duration, namespace, requested_window, limit):
    if not isinstance(payload, dict) or not _valid_trends(payload, wiki):
        return False
    if payload.get("duration_minutes") != duration or payload.get("namespace") != namespace:
        return False
    rows = payload["data"]
    if len(rows) > limit:
        return False
    start, end = payload.get("window_start"), payload.get("window_end")
    if start is None:
        return not rows and end is None
    try:
        start_dt, end_dt = _as_utc(start), _as_utc(end)
        if (start_dt.second or start_dt.microsecond or end_dt - start_dt != timedelta(minutes=duration)
                or (requested_window is not None and start_dt != requested_window.astimezone(timezone.utc))):
            return False
        seen = set()
        previous = None
        for row in rows:
            if any(key in row for key in ("user_hash", "username", "ip", "comment")):
                return False
            key, score = row["page_key"], row["trend_score"]
            if (not key or key in seen or not isfinite(score) or score > 1 + 1e-9
                    or _as_utc(row["window_start"]) != start_dt
                    or _as_utc(row["window_end"]) != end_dt
                    or (namespace is not None and row["namespace"] != namespace)):
                return False
            sort_key = (-score, -row["edit_count"], key)
            if previous is not None and sort_key < previous:
                return False
            seen.add(key)
            previous = sort_key
        return True
    except (KeyError, ValueError, TypeError, OverflowError):
        return False


def _valid_page_activity(payload, wiki, page_keys, start, end):
    if (not isinstance(payload, dict) or not _valid_envelope(payload)
            or not isinstance(payload.get("data"), list) or not 1 <= len(page_keys) <= 5
            or len(set(page_keys)) != len(page_keys)):
        return False
    try:
        if not _is_utc(payload.get("start")) or not _is_utc(payload.get("end")):
            return False
        if _as_utc(payload["start"]) != start.astimezone(timezone.utc) or _as_utc(payload["end"]) != end.astimezone(timezone.utc):
            return False
        seen = set()
        for row in payload["data"]:
            if not isinstance(row, dict) or any(k in row for k in ("user_hash", "username", "ip", "comment")):
                return False
            if row.get("wiki", wiki) != wiki or row.get("page_key") not in page_keys:
                return False
            if not all(_is_utc(row.get(f)) for f in ("window_start", "window_end", "updated_at")):
                return False
            current = _as_utc(row["window_start"])
            key = (row["page_key"], current)
            if (current.second or current.microsecond or not start <= current < end
                    or _as_utc(row["window_end"]) - current != timedelta(minutes=1)
                    or key in seen or not _is_non_neg_int(row.get("edit_count"))):
                return False
            seen.add(key)
        return True
    except (ValueError, TypeError, KeyError, OverflowError):
        return False


def _valid_suspicious_edits(payload: dict[str, Any], wiki: str) -> bool:
    data = payload.get("data")
    if (
        not isinstance(data, list)
        or not _valid_envelope(payload)
        or not isinstance(payload.get("disclaimer"), str)
    ):
        return False
    for row in data:
        if not isinstance(row, dict) or row.get("wiki") != wiki:
            return False
        if "user_hash" in row or "comment" in row:
            return False
        if not isinstance(row.get("event_id"), str) or not isinstance(row.get("page_key"), str):
            return False
        if row.get("page_title") is not None and not isinstance(row.get("page_title"), str):
            return False
        if not all(_is_utc(row.get(f)) for f in ("bucket_start", "event_time", "updated_at")):
            return False
        if not isinstance(row.get("is_anonymous"), bool) or not isinstance(row.get("is_bot"), bool):
            return False
        score = row.get("risk_score")
        if type(score) is not int or not (0 <= score <= 100):
            return False
        reasons = row.get("risk_reasons")
        if not isinstance(reasons, list) or not all(
            isinstance(r, str) and r in ALLOWED_RISK_REASONS for r in reasons
        ):
            return False
    return True


def _valid_event_detail(payload: dict[str, Any]) -> bool:
    data = payload.get("data")
    if not isinstance(data, dict) or not _valid_envelope(payload, require_provisional=False):
        return False
    if "user_hash" in data or "comment" in data:
        return False
    if (
        not isinstance(data.get("event_id"), str)
        or not isinstance(data.get("wiki"), str)
        or not _is_utc(data.get("event_time"))
        or not isinstance(data.get("page_key"), str)
        or not isinstance(data.get("event_type"), str)
    ):
        return False
    if (not all(isinstance(data.get(f), bool) for f in ("is_anonymous", "is_bot"))
            or data.get("is_minor") is not None and not isinstance(data["is_minor"], bool)):
        return False
    score = data.get("risk_score")
    if type(score) is not int or not (0 <= score <= 100):
        return False
    reasons = data.get("risk_reasons")
    if not isinstance(reasons, list) or not all(
        isinstance(r, str) and r in ALLOWED_RISK_REASONS for r in reasons
    ):
        return False
    return True
