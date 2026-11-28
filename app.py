#!/usr/bin/env python3
"""Chen Lab 仪器定时预约助手 —— 本地简洁 Web 操作界面服务端。

核心保障：
1. 16样本单节点低RTT滤波 + 去极值中位数融合对时（单轮抖动压至 ±1~2ms）。
2. 开抢前 10 分钟全自动四轮巡航标定（T-10m / T-5m / T-2m / T-20s）：
   自动多轮实测 NTP 时钟偏差 + dws 本地启动耗时 + 钉钉网关 TLS 握手延时，
   对多轮历史取中位数与截尾均值动态锁定最佳提前量（下午挂好任务即可彻底不管）。
3. 零点黄金窗口前 4 发 80ms 超密点射 + 连续保险扫射 + 三重智能停火 + 钉钉服务端二次核验。
4. 待执行任务自动持久化到 tasks_state.json，服务重启不丢任务；挂机自动开启 caffeinate 防休眠。
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import ssl
import statistics
import subprocess
import sys
import threading
import time
import uuid
import webbrowser
from dataclasses import dataclass, field
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlparse

from dws_sniper import (
    CATALOG_PATH,
    _extract_event_id,
    _is_dws_success,
    _measure_dws_boot_ms,
    _run_dws,
    cmd_sync,
    load_catalog,
)
from ntp_sync import ClockSyncResult, format_ts_ms, parse_target_time, sync_clock

BASE_DIR = Path(__file__).resolve().parent
HTML_PATH = BASE_DIR / "web_ui.html"
TASKS_STATE_PATH = BASE_DIR / "tasks_state.json"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 18765

# Preset insurance levels: (shots, interval_ms, golden_early_ms, label)
# golden_early_ms: 第 1 发希望比 00:00:00.000 略早到达服务端的毫秒数（第2发+80ms即落在 +10ms 靶心！）
INSURANCE_PRESETS = {
    "standard": (8, 130, 70.0, "标准连射 (前4发80ms密射 + 共8发)"),
    "strong": (15, 130, 70.0, "必中加强 (前4发80ms密射 + 共15发)"),
    "ultra": (25, 150, 80.0, "超宽保险 (前4发80ms密射 + 共25发)"),
}

CRUISE_CHECKPOINTS = [
    (600.0, "T-10m 巡航标定#1"),
    (300.0, "T-5m 巡航标定#2"),
    (120.0, "T-2m 巡航标定#3"),
]


def _trimmed_median_mean(vals: list[float]) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    core = s[1:-1] if len(s) >= 5 else s
    return (statistics.median(core) + (sum(core) / len(core))) / 2.0


def measure_dingtalk_tls_ms(host: str = "mcp.dingtalk.com", samples: int = 3) -> float:
    """Measure real TCP + TLS 1.3 handshake time to DingTalk MCP gateway (median of N)."""
    ctx = ssl.create_default_context()
    res: list[float] = []
    for i in range(samples):
        try:
            t0 = time.perf_counter()
            conn = http.client.HTTPSConnection(host, 443, timeout=2.0, context=ctx)
            conn.connect()
            res.append((time.perf_counter() - t0) * 1000.0)
            conn.close()
        except Exception:
            pass
        if i + 1 < samples:
            time.sleep(0.03)
    return statistics.median(res) if res else 185.0


def _extract_error_msg(parsed: Optional[dict[str, Any]], fallback: str) -> str:
    if isinstance(parsed, dict):
        err = parsed.get("error")
        if isinstance(err, dict) and err.get("message"):
            return str(err["message"])
        if parsed.get("errorMsg"):
            return str(parsed["errorMsg"])
        if parsed.get("message"):
            return str(parsed["message"])
    return (fallback or "").replace("\n", " ").strip()


def classify_booking_error(text: str) -> str:
    if not text:
        return "other"
    if any(k in text for k in ("只支持预订到", "只支持预定到", "未到", "尚未开放", "超出可预订", "超出可预定", "可提前")):
        return "too_early"
    if any(k in text for k in ("已被他人预定", "已被他人预订", "已被占用", "时间冲突", "已被预定", "已被预订")):
        return "taken"
    return "other"


@dataclass
class CalibSample:
    ts: float
    offset_sec: float
    rtt_ms: float
    jitter_ms: float
    boot_ms: float
    tls_ms: float

    @property
    def arrival_ms(self) -> float:
        """Estimated one-way time from spawning dws to HTTP request arriving at DingTalk server."""
        return self.boot_ms + self.tls_ms + max(12.0, self.rtt_ms * 0.5)


@dataclass
class BookingTask:
    id: str
    room_ids: list[str]
    room_names: list[str]
    date: str
    start_time: str
    end_time: str
    title: str
    mode: str
    dry_run: bool
    target_ts: float
    fire_ts: float
    target_display: str
    custom_lead_ms: Optional[float]  # None = 全自动按多轮实测延时计算；非 None = 手动指定提前量
    golden_early_ms: float
    shots: int
    interval_ms: int
    insurance_label: str
    single_step: bool
    status: str = "waiting"  # waiting | preheating | firing | succeeded | failed | cancelled | revoked
    verified: bool = False
    event_id: Optional[str] = None
    logs: list[str] = field(default_factory=list)
    cancel_event: threading.Event = field(default_factory=threading.Event, repr=False)
    created_at: float = field(default_factory=time.time)

    def log(self, msg: str, server_offset: float = 0.0) -> None:
        ts = datetime.fromtimestamp(time.time() + server_offset).strftime("%H:%M:%S.%f")[:-3]
        self.logs.append(f"[{ts}] {msg}")
        if len(self.logs) > 140:
            self.logs = self.logs[-140:]

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "room_ids": self.room_ids,
            "room_names": self.room_names,
            "date": self.date,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "title": self.title,
            "mode": self.mode,
            "dry_run": self.dry_run,
            "target_ts": self.target_ts,
            "fire_ts": self.fire_ts,
            "target_display": self.target_display,
            "custom_lead_ms": self.custom_lead_ms,
            "golden_early_ms": self.golden_early_ms,
            "shots": self.shots,
            "interval_ms": self.interval_ms,
            "insurance_label": self.insurance_label,
            "single_step": self.single_step,
            "status": self.status,
            "verified": self.verified,
            "event_id": self.event_id,
            "logs": list(self.logs),
        }


class AppState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.clock_sync_lock = threading.Lock()
        self.net_warm_lock = threading.Lock()
        self.net_warmed_at: float = 0.0
        self.global_inflight_sem = threading.Semaphore(12)
        self.tasks: dict[str, BookingTask] = {}
        self.task_order: list[str] = []

        self.clock: ClockSyncResult = sync_clock(samples=12)
        self.clock_synced_at: float = time.time()
        self.boot_ms: float = 90.0
        self.tls_ms: float = 185.0
        self.calib_history: list[CalibSample] = []

        self.auth_info: dict[str, Any] = {"authenticated": False}
        self.auth_checked_at: float = 0.0
        self.caffeinate_proc: Optional[subprocess.Popen] = None

        self._restore_persisted_tasks()
        threading.Thread(target=self._initial_warmup, daemon=True).start()
        threading.Thread(target=self._periodic_keepfresh_loop, daemon=True).start()

    @property
    def arrival_ms(self) -> float:
        return round(self.boot_ms + self.tls_ms + max(12.0, self.clock.rtt_ms * 0.5), 1)

    def compute_lead_ms(self, task: BookingTask) -> float:
        if task.custom_lead_ms is not None:
            return round(self.boot_ms + task.custom_lead_ms, 1)
        auto = self.arrival_ms + task.golden_early_ms
        return round(max(220.0, min(680.0, auto)), 1)

    def _initial_warmup(self) -> None:
        self.refresh_auth()
        self.refresh_clock(samples=16)

    def _periodic_keepfresh_loop(self) -> None:
        """Refresh NTP every 15 minutes so UI clock never drifts over hours."""
        while True:
            time.sleep(900)
            try:
                self.refresh_clock(min_age_sec=600, samples=12, measure_link=False)
            except Exception:
                pass

    def _save_persisted_tasks(self) -> None:
        try:
            with self.lock:
                items = [
                    self.tasks[tid].to_dict()
                    for tid in self.task_order
                    if tid in self.tasks and self.tasks[tid].status == "waiting" and not self.tasks[tid].dry_run
                ]
            TASKS_STATE_PATH.write_text(json.dumps(items, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception:
            pass

    def _restore_persisted_tasks(self) -> None:
        if not TASKS_STATE_PATH.exists():
            return
        try:
            items = json.loads(TASKS_STATE_PATH.read_text(encoding="utf-8"))
        except Exception:
            return
        now_srv = time.time() + self.clock.offset_sec
        restored = 0
        for it in items:
            if not isinstance(it, dict):
                continue
            target_ts = float(it.get("target_ts", 0))
            if target_ts <= now_srv + 5.0:
                continue
            t = BookingTask(
                id=str(it.get("id") or uuid.uuid4().hex[:8]),
                room_ids=list(it.get("room_ids", [])),
                room_names=list(it.get("room_names", [])),
                date=str(it.get("date", "")),
                start_time=str(it.get("start_time", "")),
                end_time=str(it.get("end_time", "")),
                title=str(it.get("title", "仪器实验预约")),
                mode=str(it.get("mode", "scheduled")),
                dry_run=bool(it.get("dry_run", False)),
                target_ts=target_ts,
                fire_ts=float(it.get("fire_ts", target_ts - 0.35)),
                target_display=str(it.get("target_display", format_ts_ms(target_ts)[:19])),
                custom_lead_ms=it.get("custom_lead_ms") if it.get("custom_lead_ms") is not None else it.get("net_lead_ms"),
                golden_early_ms=float(it.get("golden_early_ms", 70.0)),
                shots=int(it.get("shots", 15)),
                interval_ms=int(it.get("interval_ms", 130)),
                insurance_label=str(it.get("insurance_label", "必中加强 (前4发80ms密射 + 共15发)")),
                single_step=bool(it.get("single_step", False)),
                logs=list(it.get("logs", [])),
            )
            t.log("服务重启后已自动恢复任务，将在开抢前 10 分钟启动多轮自动巡航标定。", self.clock.offset_sec)
            self.tasks[t.id] = t
            self.task_order.append(t.id)
            restored += 1
            threading.Thread(target=self._run_task, args=(t, True), daemon=True).start()
        if restored:
            self._update_caffeinate()

    def refresh_auth(self) -> dict[str, Any]:
        try:
            rc, _, _, parsed, _ = _run_dws(["auth", "status"], timeout=10)
            if rc == 0 and isinstance(parsed, dict) and parsed.get("authenticated"):
                user_name = parsed.get("userName") or parsed.get("user") or "已登录"
                corp_name = parsed.get("corpName") or parsed.get("corp") or ""
                if not corp_name:
                    rc_p, _, _, p_prof, _ = _run_dws(["profile", "list"], timeout=10)
                    if rc_p == 0 and isinstance(p_prof, dict):
                        for item in p_prof.get("profiles") or p_prof.get("result") or []:
                            if isinstance(item, dict) and (item.get("current") or item.get("isCurrent")):
                                user_name = item.get("userName") or user_name
                                corp_name = item.get("corpName") or corp_name
                                break
                info = {"authenticated": True, "user": user_name, "corp": corp_name}
            else:
                info = {"authenticated": False, "user": "", "corp": ""}
        except Exception as e:
            info = {"authenticated": False, "error": str(e)}
        with self.lock:
            self.auth_info = info
            self.auth_checked_at = time.time()
        return info

    def refresh_clock(
        self,
        min_age_sec: float = 0.0,
        samples: int = 16,
        measure_link: bool = True,
    ) -> tuple[ClockSyncResult, float, float, int]:
        """Run one multi-sample calibration round and fuse with rolling 12-minute history.

        Returns (fused_clock, fused_boot_ms, fused_tls_ms, rounds_fused).
        """
        with self.clock_sync_lock:
            now = time.time()
            if min_age_sec > 0 and (now - self.clock_synced_at) < min_age_sec and self.calib_history:
                recent = [x for x in self.calib_history if now - x.ts <= 750.0]
                return self.clock, self.boot_ms, self.tls_ms, max(1, len(recent))

            c = sync_clock(samples=samples)
            b = self.boot_ms
            t_ms = self.tls_ms
            if measure_link:
                try:
                    b = _measure_dws_boot_ms()
                except Exception:
                    pass
                try:
                    t_ms = measure_dingtalk_tls_ms("mcp.dingtalk.com", samples=3)
                except Exception:
                    pass

            with self.lock:
                now = time.time()
                if c.samples_ok > 0:
                    self.calib_history.append(
                        CalibSample(
                            ts=now,
                            offset_sec=c.offset_sec,
                            rtt_ms=c.rtt_ms,
                            jitter_ms=c.jitter_ms,
                            boot_ms=b,
                            tls_ms=t_ms,
                        )
                    )
                # Keep sliding window of last 12.5 minutes (750s)
                self.calib_history = [x for x in self.calib_history if now - x.ts <= 750.0]
                recent = self.calib_history

                if recent:
                    fused_off = _trimmed_median_mean([x.offset_sec for x in recent])
                    fused_rtt = statistics.median([x.rtt_ms for x in recent])
                    fused_jit = statistics.median([x.jitter_ms for x in recent])
                    fused_boot = _trimmed_median_mean([x.boot_ms for x in recent])
                    fused_tls = _trimmed_median_mean([x.tls_ms for x in recent])
                    self.clock = ClockSyncResult(
                        offset_sec=fused_off,
                        rtt_sec=fused_rtt / 1000.0,
                        source=c.source,
                        samples_ok=c.samples_ok,
                        jitter_ms=fused_jit,
                    )
                    self.boot_ms = fused_boot
                    self.tls_ms = fused_tls
                elif c.samples_ok > 0:
                    self.clock = c
                    self.boot_ms = b
                    self.tls_ms = t_ms

                self.clock_synced_at = now
                return self.clock, self.boot_ms, self.tls_ms, max(1, len(recent))

    def _get_cohort_position(self, task: BookingTask) -> tuple[int, int]:
        with self.lock:
            cohort = [
                tid for tid in self.task_order
                if tid in self.tasks
                and self.tasks[tid].mode == "scheduled"
                and self.tasks[tid].status in ("waiting", "preheating", "firing")
                and abs(self.tasks[tid].target_ts - task.target_ts) <= 2.0
            ]
        if task.id not in cohort:
            return 0, 1
        return cohort.index(task.id), len(cohort)

    def get_catalog_data(self) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        if CATALOG_PATH.exists():
            try:
                data = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
                return data.get("groups", []), data.get("rooms", [])
            except Exception:
                pass
        return [], load_catalog()

    def _update_caffeinate(self) -> None:
        with self.lock:
            has_active = any(
                t.status in ("waiting", "preheating", "firing") for t in self.tasks.values()
            )
            if has_active and self.caffeinate_proc is None:
                try:
                    self.caffeinate_proc = subprocess.Popen(
                        ["caffeinate", "-dims", "-w", str(os.getpid())],
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                    )
                except Exception:
                    self.caffeinate_proc = None
            elif not has_active and self.caffeinate_proc is not None:
                try:
                    self.caffeinate_proc.terminate()
                except Exception:
                    pass
                self.caffeinate_proc = None

    def list_tasks(self) -> list[dict[str, Any]]:
        with self.lock:
            return [self.tasks[tid].to_dict() for tid in reversed(self.task_order) if tid in self.tasks]

    def _delete_event_silent(self, event_id: str) -> tuple[bool, str]:
        try:
            rc, out, err, parsed, _ = _run_dws(["calendar", "event", "delete", "--id", event_id])
            ok = _is_dws_success(rc, parsed)
            return ok, out or err
        except Exception as e:
            return False, str(e)

    def _verify_event_rooms(self, event_id: str, expected_room_ids: list[str]) -> tuple[bool, list[str]]:
        try:
            rc, _, _, parsed, _ = _run_dws(["calendar", "event", "get", "--id", event_id], timeout=12)
            if rc != 0 or not isinstance(parsed, dict):
                return False, []
            res = parsed.get("result") or {}
            attached = res.get("meetingRooms") or []
            valid_rooms = [
                m for m in attached
                if isinstance(m, dict) and m.get("roomId") and m.get("responseStatus") != "declined"
            ]
            attached_ids = {m["roomId"] for m in valid_rooms}
            attached_names = [m.get("roomName") or m.get("displayName") or m["roomId"] for m in valid_rooms]
            ok = all(rid in attached_ids for rid in expected_room_ids) if attached_ids else False
            return ok, attached_names
        except Exception:
            return False, []

    def warm_network(self) -> None:
        with self.net_warm_lock:
            if time.time() - self.net_warmed_at < 3.0:
                return
            self.net_warmed_at = time.time()
        ctx = ssl.create_default_context()
        for host in ("mcp.dingtalk.com", "api.dingtalk.com"):
            try:
                conn = http.client.HTTPSConnection(host, 443, timeout=1.5, context=ctx)
                conn.connect()
                conn.close()
            except Exception:
                pass
        try:
            _run_dws(["calendar", "room", "add", "--event", "warm", "--rooms", "warm", "--dry-run"], timeout=3)
        except Exception:
            pass

    def _wait_with_cruise_calibration(
        self,
        task: BookingTask,
        stop_at_target_ts: float,
        final_target_ts: float,
        lead_ms: float = 0.0,
        enable_cruise: bool = True,
        enable_final_lock: bool = False,
    ) -> tuple[bool, float]:
        """Wait until (stop_at_target_ts - lead_ms/1000) while running T-10m/5m/2m/20s auto-calibration."""
        done_cps: set[float] = set()
        did_final_lock = False
        did_warm = False
        init_rem_to_zero = final_target_ts - (time.time() + self.clock.offset_sec)

        # Skip checkpoints already in the past when wait starts
        for cp_sec, _ in CRUISE_CHECKPOINTS:
            if init_rem_to_zero <= cp_sec + 10.0:
                done_cps.add(cp_sec)

        while not task.cancel_event.is_set():
            now_server = time.time() + self.clock.offset_sec
            rem_to_stop = (stop_at_target_ts - lead_ms / 1000.0) - now_server
            rem_to_zero = final_target_ts - now_server

            # T-10m / T-5m / T-2m cruise checkpoints
            if enable_cruise:
                for cp_sec, cp_name in CRUISE_CHECKPOINTS:
                    if cp_sec not in done_cps and rem_to_zero <= cp_sec and rem_to_stop > 8.0:
                        done_cps.add(cp_sec)
                        c, b, t_ms, n_rounds = self.refresh_clock(min_age_sec=25.0, samples=16, measure_link=True)
                        new_lead = self.compute_lead_ms(task)
                        task.fire_ts = final_target_ts - new_lead / 1000.0
                        task.log(
                            f"[{cp_name}] 融合{n_rounds}轮中位数: NTP偏差={c.offset_ms:+.1f}±{c.jitter_ms:.1f}ms | "
                            f"启动={b:.0f}ms + 网关TLS={t_ms:.0f}ms -> 单程延时={self.arrival_ms:.0f}ms (预估提前 {new_lead:.0f}ms)",
                            c.offset_sec,
                        )
                        break

            # T-20s final phase-lock right before firing
            if enable_final_lock and not did_final_lock and init_rem_to_zero > 23.0 and 5.0 < rem_to_zero <= 20.0:
                did_final_lock = True
                c, b, t_ms, n_rounds = self.refresh_clock(min_age_sec=8.0, samples=16, measure_link=True)
                lead_ms = self.compute_lead_ms(task)
                task.fire_ts = final_target_ts - lead_ms / 1000.0
                task.log(
                    f"[T-20s 终极锁相] 融合{n_rounds}轮中位数: NTP偏差={c.offset_ms:+.1f}±{c.jitter_ms:.1f}ms | "
                    f"单程延时={self.arrival_ms:.0f}ms -> 最终锁定提前 {lead_ms:.0f}ms 起枪",
                    c.offset_sec,
                )
                continue

            if enable_final_lock and not did_warm and 1.2 < rem_to_stop <= 2.5:
                did_warm = True
                threading.Thread(target=self.warm_network, daemon=True).start()

            if rem_to_stop <= 0.25:
                break

            sleep_sec = min(0.3, max(0.01, rem_to_stop - 0.25))
            if task.cancel_event.wait(sleep_sec):
                return False, lead_ms

        if task.cancel_event.is_set():
            return False, lead_ms

        anchor_server = time.time() + self.clock.offset_sec
        anchor_mono = time.perf_counter()
        final_wait = (stop_at_target_ts - lead_ms / 1000.0) - anchor_server
        if final_wait > 0:
            deadline = anchor_mono + final_wait
            while time.perf_counter() < deadline:
                if task.cancel_event.is_set():
                    return False, lead_ms
        return True, lead_ms

    def create_task(self, payload: dict[str, Any]) -> BookingTask:
        room_ids = [str(x).strip() for x in payload.get("room_ids", []) if str(x).strip()]
        if not room_ids:
            raise ValueError("未选择任何仪器")
        if len(room_ids) > 5:
            raise ValueError("单次最多绑定 5 台仪器")

        date = str(payload.get("date", "")).strip()
        start_time = str(payload.get("start_time", "")).strip()
        end_time = str(payload.get("end_time", "")).strip()
        if not date or not start_time or not end_time:
            raise ValueError("日期或时段为空")

        _, catalog = self.get_catalog_data()
        name_map = {r.get("roomId"): r.get("roomName", r.get("roomId")) for r in catalog}
        room_names = [name_map.get(rid, rid) for rid in room_ids]

        mode = payload.get("mode", "scheduled")
        dry_run = bool(payload.get("dry_run", False))
        single_step = bool(payload.get("single_step", False))

        preset_key = str(payload.get("insurance", "strong")).strip()
        p_shots, p_interval, p_early, p_label = INSURANCE_PRESETS.get(
            preset_key, INSURANCE_PRESETS["strong"]
        )
        shots = max(1, min(40, int(payload.get("shots") or p_shots)))
        interval_ms = max(60, min(1000, int(payload.get("interval_ms") or p_interval)))
        raw_lead = payload.get("net_lead_ms")
        custom_lead_ms = float(raw_lead) if raw_lead not in (None, "") else None

        now_server = time.time() + self.clock.offset_sec
        if mode == "now":
            target_ts = now_server
            target_display = "立即执行"
        else:
            in_sec = payload.get("in_sec")
            at_time = str(payload.get("at_time", "00:00:00")).strip()
            if in_sec is not None:
                target_ts = parse_target_time(in_seconds=float(in_sec), now_server_ts=now_server)
            else:
                target_ts = parse_target_time(at_str=at_time, now_server_ts=now_server)
            target_display = format_ts_ms(target_ts)[:19]

        task = BookingTask(
            id=uuid.uuid4().hex[:8],
            room_ids=room_ids,
            room_names=room_names,
            date=date,
            start_time=start_time,
            end_time=end_time,
            title=str(payload.get("title", "仪器实验预约")).strip() or "仪器实验预约",
            mode=mode,
            dry_run=dry_run,
            target_ts=target_ts,
            fire_ts=target_ts,
            target_display=target_display,
            custom_lead_ms=custom_lead_ms,
            golden_early_ms=p_early,
            shots=shots,
            interval_ms=interval_ms,
            insurance_label=p_label if mode == "scheduled" else "立即单次",
            single_step=single_step,
        )
        lead_ms = 0.0 if mode == "now" else self.compute_lead_ms(task)
        task.fire_ts = target_ts - lead_ms / 1000.0

        with self.lock:
            self.tasks[task.id] = task
            self.task_order.append(task.id)
        self._save_persisted_tasks()
        self._update_caffeinate()

        threading.Thread(target=self._run_task, args=(task, False), daemon=True).start()
        return task

    def _run_task(self, task: BookingTask, is_restored: bool = False) -> None:
        start_iso = f"{task.date}T{task.start_time}:00+08:00" if len(task.start_time) == 5 else f"{task.date}T{task.start_time}+08:00"
        end_iso = f"{task.date}T{task.end_time}:00+08:00" if len(task.end_time) == 5 else f"{task.date}T{task.end_time}+08:00"
        room_ids_csv = ",".join(task.room_ids)

        try:
            if not is_restored:
                rem_min = max(0.0, (task.target_ts - (time.time() + self.clock.offset_sec)) / 60.0)
                cruise_note = "将在开抢前 10m/5m/2m/20s 自动四轮标定" if rem_min > 2.0 else "即将进入临战标定"
                task.log(
                    f"任务就绪 | {task.insurance_label} | 当前NTP={self.clock.offset_ms:+.1f}±{self.clock.jitter_ms:.1f}ms | {cruise_note}",
                    self.clock.offset_sec,
                )

            if task.mode == "now":
                task.status = "firing"
                cmd = [
                    "calendar", "event", "create",
                    "--title", task.title,
                    "--start", start_iso,
                    "--end", end_iso,
                    "--rooms", room_ids_csv,
                    "--add-online-meeting=false",
                ]
                if task.dry_run:
                    cmd.append("--dry-run")
                rc, out, err, parsed, ms = _run_dws(cmd)
                if _is_dws_success(rc, parsed):
                    task.event_id = _extract_event_id(parsed)
                    if task.event_id and not task.dry_run:
                        v_ok, v_names = self._verify_event_rooms(task.event_id, task.room_ids)
                        task.verified = v_ok
                        if v_ok:
                            task.log(f"✅ 二次核验通过：钉钉已确认锁定【{'、'.join(v_names)}】", self.clock.offset_sec)
                    task.status = "succeeded"
                    task.log(f"✓ 立即预约成功 ({ms:.0f}ms) eventId={task.event_id or 'dry-run'}", self.clock.offset_sec)
                else:
                    task.status = "failed"
                    task.log(f"✗ 预约失败 ({ms:.0f}ms): {_extract_error_msg(parsed, out or err)[:240]}", self.clock.offset_sec)
                return

            # Phase 1: Wait until T-45s (running T-10m / T-5m / T-2m cruise calibrations along the way!)
            def _precreate() -> None:
                task.status = "preheating"
                task.log("预热：提前创建空日程拿 eventId（零点只需 room add）...", self.clock.offset_sec)
                cmd_c = [
                    "calendar", "event", "create",
                    "--title", task.title,
                    "--start", start_iso,
                    "--end", end_iso,
                    "--add-online-meeting=false",
                ]
                if task.dry_run:
                    cmd_c.append("--dry-run")
                rc_c, out_c, err_c, parsed_c, ms_c = _run_dws(cmd_c)
                if task.dry_run:
                    task.event_id = "DRY_RUN_EVENT_ID"
                    task.log(f"✓ 演练预热完成 ({ms_c:.0f}ms)", self.clock.offset_sec)
                else:
                    eid = _extract_event_id(parsed_c)
                    if rc_c == 0 and eid:
                        task.event_id = eid
                        task.log(f"✓ 预热成功 ({ms_c:.0f}ms)，eventId={eid}", self.clock.offset_sec)
                    else:
                        task.log(f"! 预热未拿到 eventId，零点将改用单步 create --rooms: {(out_c or err_c)[:160]}", self.clock.offset_sec)
                task.status = "waiting"

            if not task.single_step:
                rem = task.target_ts - (time.time() + self.clock.offset_sec)
                if rem > 50.0:
                    ok, _ = self._wait_with_cruise_calibration(
                        task,
                        stop_at_target_ts=task.target_ts - 45.0,
                        final_target_ts=task.target_ts,
                        lead_ms=0.0,
                        enable_cruise=True,
                        enable_final_lock=False,
                    )
                    if not ok:
                        task.status = "cancelled"
                        task.log("已取消等待。", self.clock.offset_sec)
                        return
                _precreate()
                if task.cancel_event.is_set():
                    self._cleanup_cancelled_event(task)
                    return

            # Phase 2: Wait from T-45s to exact firing time (runs T-20s final phase-lock & T-2s radio wakeup!)
            lead_ms = self.compute_lead_ms(task)
            task.fire_ts = task.target_ts - lead_ms / 1000.0
            ok, lead_ms = self._wait_with_cruise_calibration(
                task,
                stop_at_target_ts=task.target_ts,
                final_target_ts=task.target_ts,
                lead_ms=lead_ms,
                enable_cruise=True,
                enable_final_lock=True,
            )
            if not ok:
                self._cleanup_cancelled_event(task)
                return

            # Phase 3: Golden-Window 80ms 4-Shot Burst + Continuous Insurance Sweep
            task.status = "firing"
            cohort_idx, cohort_size = self._get_cohort_position(task)
            per_task_cap = max(4, 12 // max(1, cohort_size))
            stagger_ms = cohort_idx * 15
            if stagger_ms > 0:
                time.sleep(stagger_ms / 1000.0)
            t_burst0 = time.perf_counter()
            task.log(
                f"🚀 黄金密射启动（提前={lead_ms:.0f}ms | 前4发80ms间隔 | 同窗={cohort_size}，并发槽={per_task_cap}，错峰=+{stagger_ms}ms）",
                self.clock.offset_sec,
            )

            if task.event_id and not task.single_step:
                book_cmd = ["calendar", "room", "add", "--event", task.event_id, "--rooms", room_ids_csv]
            else:
                book_cmd = [
                    "calendar", "event", "create",
                    "--title", task.title,
                    "--start", start_iso,
                    "--end", end_iso,
                    "--rooms", room_ids_csv,
                    "--add-online-meeting=false",
                ]
            if task.dry_run:
                book_cmd.append("--dry-run")

            won = threading.Event()
            taken_stop = threading.Event()
            stop_spawning = threading.Event()
            w_lock = threading.Lock()
            task_sem = threading.Semaphore(per_task_cap)
            shots_launched = 0

            def _acquire_slot(sem: threading.Semaphore) -> bool:
                while not stop_spawning.is_set() and not task.cancel_event.is_set():
                    if sem.acquire(timeout=0.02):
                        return True
                return False

            def _fire_one(shot_idx: int) -> None:
                try:
                    t_sent = time.time() + self.clock.offset_sec
                    sent_str = datetime.fromtimestamp(t_sent).strftime("%H:%M:%S.%f")[:-3]
                    try:
                        rc_w, out_w, err_w, parsed_w, cost_ms = _run_dws(book_cmd, timeout=15)
                    except Exception as ex:
                        task.log(f"第{shot_idx:02d}发 ✗ 异常 ({sent_str}): {ex}", self.clock.offset_sec)
                        return

                    is_ok = _is_dws_success(rc_w, parsed_w)
                    concise_msg = _extract_error_msg(parsed_w, out_w or err_w)

                    if is_ok:
                        first_win = False
                        with w_lock:
                            if not won.is_set():
                                won.set()
                                stop_spawning.set()
                                first_win = True
                            if not task.event_id:
                                eid = _extract_event_id(parsed_w)
                                if eid:
                                    task.event_id = eid
                        tag = "🎯 命中锁定！已立即停发后续枪" if first_win else "✓ 幂等确认"
                        task.log(f"第{shot_idx:02d}发 {tag} | 启动={sent_str} | 耗时={cost_ms:.0f}ms", self.clock.offset_sec)
                        return

                    if won.is_set():
                        task.log(f"第{shot_idx:02d}发 · 晚到返回（前面已锁定，自动忽略）| 耗时={cost_ms:.0f}ms", self.clock.offset_sec)
                        return

                    kind = classify_booking_error(concise_msg)
                    if kind == "too_early":
                        task.log(f"第{shot_idx:02d}发 ⏳ 略早(未放号) | 启动={sent_str} | 耗时={cost_ms:.0f}ms -> 立即补枪", self.clock.offset_sec)
                    elif kind == "taken":
                        with w_lock:
                            taken_stop.set()
                            stop_spawning.set()
                        task.log(f"第{shot_idx:02d}发 ⛔ 已被他人预定 | 启动={sent_str} | 耗时={cost_ms:.0f}ms -> 立即熔断停火", self.clock.offset_sec)
                    else:
                        task.log(f"第{shot_idx:02d}发 ✗ 返回错误 | 启动={sent_str} | 耗时={cost_ms:.0f}ms | {concise_msg[:180]}", self.clock.offset_sec)
                finally:
                    self.global_inflight_sem.release()
                    task_sem.release()

            threads: list[threading.Thread] = []
            for idx in range(1, task.shots + 1):
                if stop_spawning.is_set() or task.cancel_event.is_set():
                    break
                if idx > 1:
                    if idx <= 4:
                        offset_sec = (idx - 1) * 0.080
                    else:
                        offset_sec = 3 * 0.080 + (idx - 4) * (task.interval_ms / 1000.0)
                    next_mono = t_burst0 + offset_sec
                    while time.perf_counter() < next_mono:
                        if stop_spawning.is_set() or task.cancel_event.is_set():
                            break
                        time.sleep(0.003)
                    if stop_spawning.is_set() or task.cancel_event.is_set():
                        break
                if not _acquire_slot(task_sem):
                    break
                if not _acquire_slot(self.global_inflight_sem):
                    task_sem.release()
                    break
                if stop_spawning.is_set() or task.cancel_event.is_set():
                    self.global_inflight_sem.release()
                    task_sem.release()
                    break
                shots_launched += 1
                th = threading.Thread(target=_fire_one, args=(idx,), daemon=True)
                th.start()
                threads.append(th)

            for th in threads:
                th.join()

            if won.is_set():
                task.log(f"🎉 抢约成功！（共实际发出 {shots_launched}/{task.shots} 发，其余已自动省去）", self.clock.offset_sec)
                if task.event_id and not task.dry_run:
                    v_ok, v_names = self._verify_event_rooms(task.event_id, task.room_ids)
                    task.verified = v_ok
                    if v_ok:
                        task.log(f"✅ 钉钉服务端二次核验通过：已确认锁定【{'、'.join(v_names)}】", self.clock.offset_sec)
                    else:
                        task.log("⚠️ 已收到成功返回，但二次核验未立即读到列表，请去钉钉日历确认一眼。", self.clock.offset_sec)
                task.status = "succeeded"
                return

            if task.cancel_event.is_set():
                self._cleanup_cancelled_event(task)
                return

            if taken_stop.is_set():
                task.log(f"本次未抢到（该时段已被他人预定，已及时停火，共发出 {shots_launched} 发）。", self.clock.offset_sec)
            else:
                task.log(f"全部 {shots_launched} 发连射结束仍未成功，请查看上方报错。", self.clock.offset_sec)

            if task.event_id and not task.dry_run and not task.single_step:
                ok_del, _ = self._delete_event_silent(task.event_id)
                if ok_del:
                    task.log("已自动清理未绑定成功的空日程，不留脏记录。", self.clock.offset_sec)
                    task.event_id = None
            task.status = "failed"
        except Exception as e:
            task.status = "failed"
            task.log(f"异常退出：{e}", self.clock.offset_sec)
        finally:
            self._save_persisted_tasks()
            self._update_caffeinate()

    def _cleanup_cancelled_event(self, task: BookingTask) -> None:
        task.status = "cancelled"
        if task.event_id and not task.dry_run:
            ok_del, _ = self._delete_event_silent(task.event_id)
            if ok_del:
                task.log("已取消并自动删除预热的空日程。", self.clock.offset_sec)
                task.event_id = None
            else:
                task.log("任务已取消（预热空日程未删掉，可在钉钉日历手动删）。", self.clock.offset_sec)
        else:
            task.log("任务已取消。", self.clock.offset_sec)

    def cancel_task(self, tid: str) -> None:
        with self.lock:
            task = self.tasks.get(tid)
            if not task:
                raise KeyError("找不到该任务")
            task.cancel_event.set()
            if task.status in ("waiting", "preheating"):
                task.status = "cancelled"
        self._save_persisted_tasks()
        self._update_caffeinate()

    def revoke_task(self, tid: str) -> None:
        with self.lock:
            task = self.tasks.get(tid)
            if not task:
                raise KeyError("找不到该任务")
            eid = task.event_id
        if not eid or eid == "DRY_RUN_EVENT_ID":
            raise ValueError("该任务没有可撤销的真实日程 ID")
        ok, msg = self._delete_event_silent(eid)
        if not ok:
            raise RuntimeError(msg or "钉钉删除日程失败")
        task.status = "revoked"
        task.event_id = None
        task.log("已从钉钉删除日程并释放仪器。", self.clock.offset_sec)
        self._save_persisted_tasks()

    def remove_task(self, tid: str) -> None:
        with self.lock:
            task = self.tasks.get(tid)
            if task and task.status in ("waiting", "preheating", "firing"):
                raise ValueError("请先取消运行中的任务")
            self.tasks.pop(tid, None)
            if tid in self.task_order:
                self.task_order.remove(tid)
        self._save_persisted_tasks()


APP = AppState()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args: Any) -> None:
        pass

    def _send_json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        return json.loads(raw.decode("utf-8"))

    def do_GET(self) -> None:
        path = urlparse(self.path).path

        if path in ("/", "/index.html"):
            html = HTML_PATH.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
            return

        if path == "/api/status":
            if time.time() - APP.auth_checked_at > 120:
                APP.refresh_auth()
            groups, rooms = APP.get_catalog_data()
            self._send_json({
                "auth": APP.auth_info,
                "clock": {
                    "source": APP.clock.source,
                    "offset_ms": round(APP.clock.offset_ms, 2),
                    "rtt_ms": round(APP.clock.rtt_ms, 2),
                    "jitter_ms": round(APP.clock.jitter_ms, 2),
                },
                "boot_ms": round(APP.boot_ms, 1),
                "tls_ms": round(APP.tls_ms, 1),
                "arrival_ms": APP.arrival_ms,
                "server_now_ms": (time.time() + APP.clock.offset_sec) * 1000.0,
                "groups": groups,
                "rooms": rooms,
                "tasks": APP.list_tasks(),
            })
            return

        if path == "/api/tasks":
            if time.time() - APP.auth_checked_at > 120:
                APP.auth_checked_at = time.time()
                threading.Thread(target=APP.refresh_auth, daemon=True).start()
            self._send_json({
                "auth": APP.auth_info,
                "clock": {
                    "source": APP.clock.source,
                    "offset_ms": round(APP.clock.offset_ms, 2),
                    "rtt_ms": round(APP.clock.rtt_ms, 2),
                    "jitter_ms": round(APP.clock.jitter_ms, 2),
                },
                "arrival_ms": APP.arrival_ms,
                "server_now_ms": (time.time() + APP.clock.offset_sec) * 1000.0,
                "tasks": APP.list_tasks(),
            })
            return

        self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        try:
            if path == "/api/sync-clock":
                c, b, t_ms, n_rounds = APP.refresh_clock(min_age_sec=0.0, samples=16, measure_link=True)
                self._send_json({
                    "clock": {
                        "source": c.source,
                        "offset_ms": round(c.offset_ms, 2),
                        "rtt_ms": round(c.rtt_ms, 2),
                        "jitter_ms": round(c.jitter_ms, 2),
                    },
                    "boot_ms": round(b, 1),
                    "tls_ms": round(t_ms, 1),
                    "arrival_ms": APP.arrival_ms,
                    "rounds_fused": n_rounds,
                    "server_now_ms": (time.time() + c.offset_sec) * 1000.0,
                })
                return

            if path == "/api/sync-rooms":
                rc = cmd_sync(argparse.Namespace())
                if rc != 0:
                    raise RuntimeError("刷新仪器名录失败")
                groups, rooms = APP.get_catalog_data()
                self._send_json({"groups": groups, "rooms": rooms})
                return

            if path == "/api/busy":
                body = self._read_json()
                room_ids = body.get("room_ids", [])
                date = str(body.get("date", "")).strip() or datetime.now().strftime("%Y-%m-%d")
                if not room_ids:
                    raise ValueError("未选择仪器")
                rc, out, err, parsed_res, _ = _run_dws([
                    "calendar", "busy", "search",
                    "--rooms", ",".join(room_ids),
                    "--start", f"{date}T00:00:00+08:00",
                    "--end", f"{date}T23:59:59+08:00",
                ])
                if rc != 0 or not isinstance(parsed_res, dict):
                    raise RuntimeError(out or err or "查询忙闲失败")
                _, catalog = APP.get_catalog_data()
                name_map = {r.get("roomId"): r.get("roomName", r.get("roomId")) for r in catalog}
                items_out = []
                for entry in parsed_res.get("result") or []:
                    rid = entry.get("roomId", "")
                    slots = []
                    for si in entry.get("scheduleItems") or []:
                        st = (si.get("start") or {}).get("dateTime") or ""
                        ed = (si.get("end") or {}).get("dateTime") or ""
                        if len(st) >= 16 and len(ed) >= 16:
                            slots.append(f"{st[11:16]}-{ed[11:16]}")
                    items_out.append({
                        "room_id": rid,
                        "room_name": name_map.get(rid, rid),
                        "slots": slots,
                    })
                self._send_json({"date": date, "items": items_out})
                return

            if path == "/api/tasks":
                body = self._read_json()
                task = APP.create_task(body)
                self._send_json({"task": task.to_dict(), "tasks": APP.list_tasks()})
                return

            if path.startswith("/api/tasks/") and path.endswith("/cancel"):
                tid = path.split("/")[3]
                APP.cancel_task(tid)
                self._send_json({"tasks": APP.list_tasks()})
                return

            if path.startswith("/api/tasks/") and path.endswith("/revoke"):
                tid = path.split("/")[3]
                APP.revoke_task(tid)
                self._send_json({"tasks": APP.list_tasks()})
                return

            self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)
        except Exception as e:
            self._send_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)

    def do_DELETE(self) -> None:
        path = urlparse(self.path).path
        try:
            if path.startswith("/api/tasks/"):
                tid = path.split("/")[3]
                APP.remove_task(tid)
                self._send_json({"tasks": APP.list_tasks()})
                return
            self._send_json({"error": "Not found"}, status=HTTPStatus.NOT_FOUND)
        except Exception as e:
            self._send_json({"error": str(e)}, status=HTTPStatus.BAD_REQUEST)


def main() -> int:
    parser = argparse.ArgumentParser(description="Chen Lab 仪器定时预约助手 Web 界面")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--open", action="store_true", help="启动后自动打开默认浏览器")
    args = parser.parse_args()

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    url = f"http://{args.host}:{args.port}"
    print(f"✓ 仪器定时预约助手已启动: {url}", flush=True)
    if args.open:
        threading.Timer(0.4, lambda: webbrowser.open(url)).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n服务已停止。")
    finally:
        if APP.caffeinate_proc is not None:
            APP.caffeinate_proc.terminate()
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
