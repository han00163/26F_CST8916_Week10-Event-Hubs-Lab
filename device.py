# AI disclosure: drafted with help from Claude (Anthropic); reviewed and tested by the student.
"""Derive deviceType, browser, and os from an HTTP User-Agent header.

The server enriches every event in /track, so the browser cannot skip or spoof
the fields and checkout/purchase events get them automatically. Any detail that
cannot be identified is reported as "unknown".
"""

import re

UNKNOWN = "unknown"


def _device_type(ua: str) -> str:
    # Tablets first: Android tablets omit "Mobile"; iPads say "iPad".
    if "ipad" in ua or "tablet" in ua or ("android" in ua and "mobile" not in ua):
        return "tablet"
    if "mobi" in ua or "iphone" in ua or "ipod" in ua:
        return "mobile"
    if any(token in ua for token in ("windows nt", "macintosh", "x11", "cros", "linux")):
        return "desktop"
    return UNKNOWN


def _os(ua: str) -> str:
    # Order matters: iOS and Android UAs also mention "Mac OS X" or "Linux".
    if re.search(r"iphone|ipad|ipod", ua):
        return "iOS"
    if "android" in ua:
        return "Android"
    if "windows" in ua:
        return "Windows"
    if "cros" in ua:
        return "ChromeOS"
    if "macintosh" in ua or "mac os x" in ua:
        return "macOS"
    if "linux" in ua or "x11" in ua:
        return "Linux"
    return UNKNOWN


def _browser(ua: str) -> str:
    # Order matters: Edge and Opera include "Chrome"; Chrome includes "Safari".
    if "edg/" in ua or "edga/" in ua or "edgios/" in ua:
        return "Edge"
    if "opr/" in ua or "opera" in ua:
        return "Opera"
    if "firefox/" in ua or "fxios/" in ua:
        return "Firefox"
    if "chrome/" in ua or "crios/" in ua or "chromium/" in ua:
        return "Chrome"
    if "safari/" in ua:
        return "Safari"
    return UNKNOWN


def device_info(user_agent) -> dict:
    """Return the three enrichment fields; never raises."""
    if not isinstance(user_agent, str) or not user_agent.strip():
        return {"deviceType": UNKNOWN, "browser": UNKNOWN, "os": UNKNOWN}
    ua = user_agent.lower()
    return {"deviceType": _device_type(ua), "browser": _browser(ua), "os": _os(ua)}
