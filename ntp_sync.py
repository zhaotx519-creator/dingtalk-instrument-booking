#!/usr/bin/env python3
"""阿里云 NTP 高精度对时模块（支持校园网 UDP 123 被封时自动降级 HTTPS 边沿对时）。"""

from __future__ import annotations

import email.utils
import http.client
import socket
import ssl
import statistics
import struct
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Callable, Optional

NTP_DELTA = 2208988800  # 1900-01-01 to 1970-01-01
DEFAULT_NTP_SERVERS = [
    "ntp.aliyun.com",
    "ntp1.aliyun.com",
    "ntp2.aliyun.com",
    "ntp3.aliyun.com",
    "time.apple.com",
]


@dataclass
class ClockSyncResult:
    offset_sec: float  # server_time ≈ local_time + offset_sec
    rtt_sec: float
    source: str
    samples_ok: int
    jitter_ms: float = 0.0

    @property
    def offset_ms(self) -> float:
        return self.offset_sec * 1000.0

    @property
    def rtt_ms(self) -> float:
        return self.rtt_sec * 1000.0


def _query_ntp_once(host: str, timeout: float = 2.0) -> tuple[float, float]:
    """Query one NTP server once; returns (offset_sec, rtt_sec)."""
    packet = b"\x1b" + 47 * b"\0"
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        t1 = time.time()
        sock.sendto(packet, (host, 123))
        data, _ = sock.recvfrom(1024)
        t4 = time.time()

    if len(data) < 48:
        raise ValueError(f"Invalid NTP response length: {len(data)}")

    t2_sec, t2_frac = struct.unpack("!II", data[32:40])
    t3_sec, t3_frac = struct.unpack("!II", data[40:48])
    t2 = t2_sec - NTP_DELTA + t2_frac / (2**32)
    t3 = t3_sec - NTP_DELTA + t3_frac / (2**32)

    offset = ((t2 - t1) + (t3 - t4)) / 2.0
    rtt = (t4 - t1) - (t3 - t2)
    return offset, max(rtt, 0.0)


def _sync_via_https_edge(host: str = "api.dingtalk.com", timeout: float = 3.0) -> ClockSyncResult:
    """Fallback when UDP 123 is blocked: detect HTTP Date second boundary edge."""
    ctx = ssl.create_default_context()
    conn = http.client.HTTPSConnection(host, 443, timeout=timeout, context=ctx)
    try:
        prev_sec: Optional[int] = None
        best_rtt = 999.0
        for _ in range(30):
            t1 = time.time()
            conn.request("HEAD", "/")
            resp = conn.getresponse()
            resp.read()
            t2 = time.time()
            date_hdr = resp.getheader("Date")
            if not date_hdr:
                raise RuntimeError(f"No Date header from {host}")
            server_sec = int(email.utils.parsedate_to_datetime(date_hdr).timestamp())
            rtt = t2 - t1
            best_rtt = min(best_rtt, rtt)
            mid_local = (t1 + t2) / 2.0
            if prev_sec is not None and server_sec > prev_sec:
                # Caught the transition into server_sec.000
                offset = server_sec - mid_local
                return ClockSyncResult(offset_sec=offset, rtt_sec=rtt, source=f"https://{host}", samples_ok=1)
            prev_sec = server_sec
            time.sleep(0.08)
        # If no edge caught within loop, approximate midpoint +0.5s
        offset = (prev_sec + 0.5) - time.time() if prev_sec is not None else 0.0
        return ClockSyncResult(offset_sec=offset, rtt_sec=best_rtt, source=f"https://{host} (approx)", samples_ok=1)
    finally:
        conn.close()


def sync_clock(
    servers: Optional[list[str]] = None,
    samples: int = 16,
    timeout: float = 1.5,
) -> ClockSyncResult:
    """Measure offset between local wall clock and Aliyun NTP.

    Fixes single-packet jitter by:
    1. Resolving one target NTP server IP per round (avoids cross-node routing hop jumps).
    2. Keeping the lowest-RTT 50% samples (RFC 5905 clock filter: drops asymmetric queue spikes).
    3. Fusing median and trimmed-mean of the core samples.
    """
    hosts = servers or DEFAULT_NTP_SERVERS
    target_host = hosts[0]
    target_ip = None
    for h in hosts:
        try:
            target_ip = socket.gethostbyname(h)
            target_host = h
            break
        except Exception:
            continue

    results: list[tuple[float, float]] = []
    query_addr = target_ip or target_host
    n = max(5, int(samples))

    for i in range(n):
        try:
            offset, rtt = _query_ntp_once(query_addr, timeout=timeout)
            results.append((rtt, offset))
        except Exception:
            # Fallback to alternate host if primary drops UDP
            alt = hosts[(i + 1) % len(hosts)]
            try:
                offset, rtt = _query_ntp_once(alt, timeout=timeout)
                results.append((rtt, offset))
            except Exception:
                pass
        if i + 1 < n:
            time.sleep(0.025)

    if results:
        results.sort(key=lambda item: item[0])
        best_half = results[: max(1, (len(results) + 1) // 2)]
        offs = sorted(item[1] for item in best_half)
        core = offs[1:-1] if len(offs) >= 5 else offs
        med = statistics.median(core)
        tmean = sum(core) / len(core)
        fused_offset = (med + tmean) / 2.0
        jitter = statistics.pstdev(core) * 1000.0 if len(core) > 1 else 0.0
        return ClockSyncResult(
            offset_sec=fused_offset,
            rtt_sec=best_half[0][0],
            source=target_host,
            samples_ok=len(results),
            jitter_ms=jitter,
        )

    # UDP 123 blocked fallback
    try:
        return _sync_via_https_edge("api.dingtalk.com", timeout=3.0)
    except Exception:
        return ClockSyncResult(offset_sec=0.0, rtt_sec=0.0, source="local-fallback", samples_ok=0, jitter_ms=0.0)


def format_ts_ms(ts: float) -> str:
    dt = datetime.fromtimestamp(ts)
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def parse_target_time(
    at_str: Optional[str] = None,
    in_seconds: Optional[float] = None,
    now_server_ts: Optional[float] = None,
) -> float:
    """Parse --at ('00:00:00', '00:00:00.100', or '2026-11-28T00:00:00') or --in <sec> into unix timestamp."""
    now_ts = now_server_ts if now_server_ts is not None else time.time()
    if in_seconds is not None:
        return now_ts + float(in_seconds)

    raw = (at_str or "00:00:00").strip()
    now_dt = datetime.fromtimestamp(now_ts)

    # Full ISO-like datetime
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(raw, fmt)
            return dt.timestamp()
        except ValueError:
            pass

    # Time-of-day only -> next occurrence
    for fmt in ("%H:%M:%S.%f", "%H:%M:%S", "%H:%M"):
        try:
            parsed = datetime.strptime(raw, fmt)
            candidate = now_dt.replace(
                hour=parsed.hour,
                minute=parsed.minute,
                second=parsed.second,
                microsecond=parsed.microsecond,
            )
            if candidate.timestamp() <= now_ts + 0.5:
                candidate += timedelta(days=1)
            return candidate.timestamp()
        except ValueError:
            pass

    raise ValueError(f"无法解析目标时间: {raw!r}（支持如 00:00:00、00:00:00.100、2026-11-28T00:00:00）")


def wait_until(
    target_server_ts: float,
    sync_result: ClockSyncResult,
    lead_ms: float = 0.0,
    resync_before_sec: float = 30.0,
    prepare_before_sec: float = 3.0,
    on_resync: Optional[Callable[[ClockSyncResult], None]] = None,
    on_prepare: Optional[Callable[[], None]] = None,
    on_status: Optional[Callable[[float], None]] = None,
) -> ClockSyncResult:
    """Wait accurately until (target_server_ts - lead_ms/1000) in server time.

    Uses coarse sleep -> T-30s NTP resync -> T-3s prepare hook -> final 250ms monotonic spin-wait.
    """
    fire_ts = target_server_ts - (lead_ms / 1000.0)
    did_resync = False
    did_prepare = False
    last_print = 0.0
    initial_remaining = fire_ts - (time.time() + sync_result.offset_sec)

    while True:
        now_server = time.time() + sync_result.offset_sec
        remaining = fire_ts - now_server

        # Resync once at T-30s if we waited more than 45s
        if (
            not did_resync
            and initial_remaining > resync_before_sec + 15.0
            and remaining <= resync_before_sec
            and remaining > 5.0
        ):
            did_resync = True
            new_sync = sync_clock(samples=5)
            if new_sync.samples_ok > 0:
                sync_result = new_sync
            if on_resync:
                on_resync(sync_result)
            continue

        # Prepare hook (e.g., bring DingTalk to front) at T-3s
        if not did_prepare and remaining <= prepare_before_sec and remaining > 0.3:
            did_prepare = True
            if on_prepare:
                on_prepare()
            continue

        if remaining <= 0.25:
            break

        now_mono = time.perf_counter()
        if on_status and (now_mono - last_print >= (1.0 if remaining <= 15 else 10.0)):
            last_print = now_mono
            on_status(remaining)

        sleep_sec = min(0.5, max(0.01, remaining - 0.25))
        time.sleep(sleep_sec)

    # Final 250ms: anchor to monotonic perf_counter for <1ms jitter
    anchor_server = time.time() + sync_result.offset_sec
    anchor_mono = time.perf_counter()
    final_wait = fire_ts - anchor_server
    if final_wait > 0:
        deadline_mono = anchor_mono + final_wait
        while time.perf_counter() < deadline_mono:
            pass

    return sync_result
