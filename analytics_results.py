# AI disclosure: drafted with help from Claude (Anthropic); reviewed and tested by the student.
"""Read Stream Analytics results from Blob Storage for the dashboard.

The job writes two Blob outputs into one private container:
  traffic/YYYY/MM/DD/HH/*.json  rows: window_end, device_type, event_count
  alerts/YYYY/MM/DD/HH/*.json   rows: alert_time, click_count
Each blob is line-separated JSON (one result row per line).

Only recent UTC hour folders are listed, and a blob is downloaded again only
when its ETag changes. Results are cached briefly so dashboard polling does not
call Blob Storage on every request. The connection string stays server-side in
an app setting; it is never sent to the browser.
"""

import json
import os
import re
import threading
import time
from datetime import datetime, timedelta, timezone

UTC_FORMAT = "%Y-%m-%d %H:%M:%S UTC"
_FRACTION = re.compile(r"\.(\d+)")


def to_utc_label(value):
    """Format an ASA datetime such as 2026-11-28T23:50:10.0000000Z for display."""
    if not isinstance(value, str):
        return None
    text = _FRACTION.sub(lambda m: "." + m.group(1)[:6], value.strip())
    text = text.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return value
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).strftime(UTC_FORMAT)


def parse_lines(text):
    """Parse line-separated JSON, skipping blank or partial lines."""
    rows = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue  # A line still being appended; it is read on the next refresh.
        if isinstance(row, dict):
            rows.append(row)
    return rows


def hour_prefixes(base, now, hours):
    """traffic/2026/11/28/23/ style prefixes for the current and previous hours."""
    return [
        f"{base}{(now - timedelta(hours=offset)):%Y/%m/%d/%H}/"
        for offset in range(hours)
    ]


class BlobResults:
    """Cached reader for the job's traffic and alert outputs."""

    def __init__(self, container_client=None, container_name="", traffic_prefix="traffic/",
                 alerts_prefix="alerts/", lookback_hours=3, cache_seconds=5,
                 traffic_limit=30, alert_limit=10):
        self.container = container_client
        self.container_name = container_name
        self.traffic_prefix = traffic_prefix
        self.alerts_prefix = alerts_prefix
        self.lookback_hours = lookback_hours
        self.cache_seconds = cache_seconds
        self.traffic_limit = traffic_limit
        self.alert_limit = alert_limit
        self._lock = threading.Lock()
        self._blobs = {}  # blob name -> (etag, parsed rows)
        self._cached = None
        self._cached_at = 0.0

    @classmethod
    def from_environment(cls):
        conn_str = os.environ.get("STORAGE_CONNECTION_STR", "").strip()
        container = os.environ.get("RESULTS_CONTAINER", "shopstream-results").strip()
        if not conn_str:
            return cls(container_name=container)
        from azure.storage.blob import ContainerClient  # Imported only when configured.
        return cls(
            ContainerClient.from_connection_string(conn_str, container_name=container),
            container_name=container,
            traffic_prefix=os.environ.get("TRAFFIC_PREFIX", "traffic/"),
            alerts_prefix=os.environ.get("ALERTS_PREFIX", "alerts/"),
        )

    def _rows_under(self, base, now):
        rows = []
        for prefix in hour_prefixes(base, now, self.lookback_hours):
            for blob in self.container.list_blobs(name_starts_with=prefix):
                cached = self._blobs.get(blob.name)
                if cached is None or cached[0] != blob.etag:
                    text = self.container.download_blob(blob.name).readall().decode("utf-8")
                    cached = (blob.etag, parse_lines(text))
                    self._blobs[blob.name] = cached
                rows.extend(cached[1])
        return rows

    def _read(self):
        now = datetime.now(timezone.utc)
        traffic, alerts = {}, {}
        for row in self._rows_under(self.traffic_prefix, now):
            label = to_utc_label(row.get("window_end"))
            if label is None:
                continue
            # Key on the result itself so a retried write never shows twice.
            key = (label, str(row.get("device_type")))
            traffic[key] = {"window_end": label,
                            "device_type": row.get("device_type") or "unknown",
                            "event_count": row.get("event_count")}
        for row in self._rows_under(self.alerts_prefix, now):
            label = to_utc_label(row.get("alert_time"))
            if label is None:
                continue
            alerts[(label, row.get("click_count"))] = {
                "alert_time": label, "click_count": row.get("click_count")}
        traffic_rows = sorted(traffic.values(),
                              key=lambda r: (r["window_end"], r["device_type"]), reverse=True)
        alert_rows = sorted(alerts.values(), key=lambda r: r["alert_time"], reverse=True)
        return traffic_rows[:self.traffic_limit], alert_rows[:self.alert_limit]

    def snapshot(self):
        if self.container is None:
            return {"configured": False, "traffic": [], "alerts": [],
                    "message": "Set STORAGE_CONNECTION_STR to read Stream Analytics results."}
        with self._lock:
            if self._cached and time.monotonic() - self._cached_at < self.cache_seconds:
                return self._cached
            try:
                traffic, alerts = self._read()
                result = {"configured": True, "traffic": traffic, "alerts": alerts,
                          "read_at": datetime.now(timezone.utc).strftime(UTC_FORMAT),
                          "message": f"Read from Blob container {self.container_name}."}
            except Exception as error:  # Keep keys and SDK details out of responses.
                result = {"configured": True, "traffic": [], "alerts": [],
                          "error": True,
                          "message": f"Unable to read Stream Analytics results ({type(error).__name__})."}
            self._cached, self._cached_at = result, time.monotonic()
            return result
