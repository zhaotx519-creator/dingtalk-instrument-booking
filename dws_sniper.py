#!/usr/bin/env python3
"""钉钉官方 dws CLI 纯接口毫秒级抢仪器（智能会议室）工具。

核心特性：
1. 本地仪器名录秒查（rooms_catalog.json）：直接用仪器关键词抢，支持一次同时抢多台关联设备（如定位仪+注射泵+气麻）。
2. 自动实测并补偿 dws 本地进程启动耗时（实测约 380-400ms）+ 网络单程提前量，杜绝“零点才起进程导致晚半秒”。
3. 阿里云 NTP 毫秒级对时 + T-30s 二次校准 + 最后 250ms 单调时钟自旋（触发抖动 < 1ms）。
4. 两阶段预热（提前 45s 建好日程拿 eventId）+ 三波礼貌错峰发射（仅 3 个请求，精准覆盖 00:00:00.000 ~ +200ms 窗口）。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Optional

from ntp_sync import ClockSyncResult, format_ts_ms, parse_target_time, sync_clock, wait_until

BASE_DIR = Path(__file__).resolve().parent
CATALOG_PATH = BASE_DIR / "rooms_catalog.json"


def _find_dws() -> str:
    found = shutil.which("dws")
    if found:
        return found
    candidate = os.path.expanduser("~/.local/bin/dws")
    if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
        return candidate
    raise FileNotFoundError("未找到 dws 命令，请确认 ~/.local/bin 在 PATH 中。")


def _run_dws(args: list[str], timeout: int = 20) -> tuple[int, str, str, Optional[dict[str, Any]], float]:
    """Run dws subcommand with file-dek (no macOS Keychain lock) & direct proxy."""
    dws_bin = _find_dws()
    cmd = [dws_bin, "--proxy", "direct", *args, "-f", "json", "--yes"]
    env = os.environ.copy()
    env.setdefault("DWS_DISABLE_KEYCHAIN", "1")
    t0 = time.perf_counter()
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    parsed: Optional[dict[str, Any]] = None
    for stream in (proc.stdout.strip(), proc.stderr.strip()):
        if not stream:
            continue
        try:
            parsed = json.loads(stream)
            break
        except json.JSONDecodeError:
            idx = stream.find("{")
            if idx != -1:
                try:
                    parsed = json.loads(stream[idx:])
                    break
                except json.JSONDecodeError:
                    pass
    return proc.returncode, proc.stdout.strip(), proc.stderr.strip(), parsed, elapsed_ms


def _extract_event_id(payload: Any) -> Optional[str]:
    if isinstance(payload, dict):
        for k in ("id", "eventId", "event_id"):
            val = payload.get(k)
            if isinstance(val, str) and val:
                return val
        for k in ("result", "data", "event"):
            if k in payload:
                found = _extract_event_id(payload[k])
                if found:
                    return found
    return None


def _is_dws_success(rc: int, parsed: Optional[dict[str, Any]]) -> bool:
    if rc != 0:
        return False
    if parsed is None:
        return True
    if "success" in parsed:
        return bool(parsed["success"])
    if parsed.get("error") or parsed.get("errcode"):
        return False
    return True


def load_catalog() -> list[dict[str, Any]]:
    if not CATALOG_PATH.exists():
        return []
    try:
        data = json.loads(CATALOG_PATH.read_text(encoding="utf-8"))
        return data.get("rooms", [])
    except Exception:
        return []


def resolve_rooms(room_expr: Optional[str], room_id_expr: Optional[str]) -> list[tuple[str, str]]:
    """Resolve comma-separated room names or roomIds into list of (roomId, roomName)."""
    if room_id_expr:
        catalog_by_id = {r.get("roomId"): r.get("roomName", r.get("roomId")) for r in load_catalog()}
        ids = [x.strip() for x in room_id_expr.split(",") if x.strip()]
        return [(rid, catalog_by_id.get(rid, rid)) for rid in ids]

    if not room_expr:
        raise ValueError("请指定 --room <仪器名称关键词> 或 --room-id <ID>")

    catalog = load_catalog()
    queries = [q.strip() for q in room_expr.split(",") if q.strip()]
    resolved: list[tuple[str, str]] = []

    for q in queries:
        # 1. Exact match in local catalog
        exact = [r for r in catalog if r.get("roomName", "").lower() == q.lower()]
        if len(exact) == 1:
            resolved.append((exact[0]["roomId"], exact[0]["roomName"]))
            continue

        # 2. Substring match in local catalog
        matches = [
            r for r in catalog
            if q.lower() in r.get("roomName", "").lower()
            or q.lower() in (r.get("fullGroupPath") or "").lower()
        ]
        # Prefer name-only match if group matched too many
        name_matches = [r for r in catalog if q.lower() in r.get("roomName", "").lower()]
        if name_matches:
            matches = name_matches

        if len(matches) == 1:
            resolved.append((matches[0]["roomId"], matches[0]["roomName"]))
            continue
        elif len(matches) > 1:
            cand = "\n".join(f"  - [{r.get('fullGroupPath')}] {r.get('roomName')} (id={r.get('roomId')})" for r in matches[:15])
            raise ValueError(f"关键词 {q!r} 匹配到 {len(matches)} 台仪器，请写得更具体：\n{cand}")

        # 3. Fallback: live search via dws
        rc, out, err, parsed, _ = _run_dws(["calendar", "room", "search", "--room-name", q])
        live_items = []
        if rc == 0 and isinstance(parsed, dict):
            live_items = [x for x in (parsed.get("result", {}).get("result") or []) if x.get("roomId")]
        if len(live_items) == 1:
            resolved.append((live_items[0]["roomId"], live_items[0].get("roomName", q)))
        elif len(live_items) > 1:
            cand = "\n".join(f"  - {r.get('roomName')} (id={r.get('roomId')})" for r in live_items[:15])
            raise ValueError(f"在线搜索 {q!r} 匹配到多台仪器，请写得更具体：\n{cand}")
        else:
            raise ValueError(f"找不到匹配 {q!r} 的仪器。可运行 `python3 dws_sniper.py list` 查看全部仪器，或 `sync` 刷新目录。")

    if len(resolved) > 5:
        raise ValueError("钉钉单次日程最多绑定 5 台仪器（会议室）。")
    return resolved


def resolve_slot(
    start_iso: Optional[str],
    end_iso: Optional[str],
    date_str: Optional[str],
    days_ahead: Optional[int],
    time_range: Optional[str],
    fire_reference_ts: float,
) -> tuple[str, str]:
    """Build ISO-8601 start/end strings with +08:00 timezone."""
    if start_iso and end_iso:
        return start_iso, end_iso

    if not time_range or "-" not in time_range:
        raise ValueError("请提供 --start 和 --end，或者提供 --time HH:MM-HH:MM 搭配 --date YYYY-MM-DD / --days-ahead N")

    t_start, t_end = [x.strip() for x in time_range.split("-", 1)]
    if len(t_start) == 5:
        t_start += ":00"
    if len(t_end) == 5:
        t_end += ":00"

    if date_str:
        day = date_str.strip()
    elif days_ahead is not None:
        # Base on the date of the firing moment (e.g. 00:00:00 of tomorrow + days_ahead)
        base_dt = datetime.fromtimestamp(fire_reference_ts)
        target_day = base_dt + timedelta(days=int(days_ahead))
        day = target_day.strftime("%Y-%m-%d")
    else:
        raise ValueError("使用 --time 时必须同时指定 --date YYYY-MM-DD 或 --days-ahead N")

    return f"{day}T{t_start}+08:00", f"{day}T{t_end}+08:00"


def cmd_sync(_args: argparse.Namespace) -> int:
    print("正在拉取全部仪器分组与列表（并发加速中）...")
    t0 = time.perf_counter()
    rc, out, err, parsed, _ = _run_dws(["calendar", "room", "list-groups"])
    if rc != 0 or not parsed:
        print(f"拉取分组失败: {out or err}")
        return rc or 1

    groups = parsed.get("result", {}).get("groupList", [])
    now = datetime.now()
    # Query 4 diverse daytime/evening slots so instruments busy in one slot still appear
    slots = [
        (now.strftime("%Y-%m-%dT21:00:00+08:00"), now.strftime("%Y-%m-%dT21:30:00+08:00")),
        ((now + timedelta(days=1)).strftime("%Y-%m-%dT08:00:00+08:00"), (now + timedelta(days=1)).strftime("%Y-%m-%dT08:30:00+08:00")),
        ((now + timedelta(days=1)).strftime("%Y-%m-%dT13:00:00+08:00"), (now + timedelta(days=1)).strftime("%Y-%m-%dT13:30:00+08:00")),
        ((now + timedelta(days=2)).strftime("%Y-%m-%dT08:00:00+08:00"), (now + timedelta(days=2)).strftime("%Y-%m-%dT08:30:00+08:00")),
    ]

    def _fetch(gid: int, s: str, e: str) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        page = "0"
        for _ in range(6):
            rc_s, _, _, p_s, _ = _run_dws([
                "calendar", "room", "search",
                "--group-id", str(gid),
                "--start", s, "--end", e,
                "--limit", "50", "--page", page,
            ])
            if rc_s != 0 or not p_s:
                break
            r = p_s.get("result", {})
            for it in (r.get("result") or []):
                if it.get("roomId"):
                    found.append(it)
            if not r.get("hasMore"):
                break
            nxt = str(r.get("nextPageIndex", ""))
            if not nxt or nxt == page:
                break
            page = nxt
        return found

    jobs = [(g["groupId"], s, e) for g in groups for (s, e) in slots]
    # Keep previously known rooms so chronically busy instruments aren't lost
    rooms: dict[str, dict[str, Any]] = {r["roomId"]: r for r in load_catalog() if r.get("roomId")}
    with ThreadPoolExecutor(max_workers=8) as ex:
        for batch in ex.map(lambda j: _fetch(*j), jobs):
            for it in batch:
                rooms[it["roomId"]] = it

    sorted_rooms = sorted(rooms.values(), key=lambda x: (x.get("fullGroupPath", ""), x.get("roomName", "")))
    CATALOG_PATH.write_text(
        json.dumps({"updated_at": datetime.now().isoformat(), "groups": groups, "rooms": sorted_rooms}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(f"✓ 同步完成（耗时 {time.perf_counter() - t0:.1f}s）：共 {len(groups)} 个分组，{len(sorted_rooms)} 台仪器 -> {CATALOG_PATH}")
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    rooms = load_catalog()
    if not rooms:
        print("本地名录为空，正在先自动同步...")
        rc = cmd_sync(args)
        if rc != 0:
            return rc
        rooms = load_catalog()

    kw = (args.keyword or "").strip().lower()
    filtered = [
        r for r in rooms
        if not kw
        or kw in r.get("roomName", "").lower()
        or kw in (r.get("fullGroupPath") or "").lower()
    ]
    print(f"共匹配 {len(filtered)} 台仪器（总数 {len(rooms)}）：")
    cur_group = None
    for r in filtered:
        gp = r.get("fullGroupPath") or "未分组"
        if gp != cur_group:
            cur_group = gp
            print(f"\n[{gp}]")
        rec = "可周期" if r.get("supportRecurring") else "仅单次"
        print(f"  - {r.get('roomName')}  ({rec})  id={r.get('roomId')}")
    return 0


def cmd_busy(args: argparse.Namespace) -> int:
    targets = resolve_rooms(args.room, args.room_id)
    day = args.date or datetime.now().strftime("%Y-%m-%d")
    start_iso = f"{day}T00:00:00+08:00"
    end_iso = f"{day}T23:59:59+08:00"
    room_ids = ",".join(rid for rid, _ in targets)
    print(f"查询 {day} 占用情况：{', '.join(name for _, name in targets)}")
    rc, out, err, parsed, elapsed = _run_dws([
        "calendar", "busy", "search",
        "--rooms", room_ids,
        "--start", start_iso,
        "--end", end_iso,
    ])
    if rc != 0:
        print(f"查询失败 ({elapsed:.0f}ms): {out or err}")
        return rc
    print(json.dumps(parsed, ensure_ascii=False, indent=2) if parsed is not None else out)
    return 0


def _measure_dws_boot_ms() -> float:
    """Measure local dws binary startup overhead using --dry-run (no network)."""
    samples = []
    for _ in range(2):
        rc, _, _, _, ms = _run_dws([
            "calendar", "room", "add",
            "--event", "calib", "--rooms", "calib", "--dry-run",
        ])
        if rc == 0:
            samples.append(ms)
    return min(samples) if samples else 120.0


def cmd_book(args: argparse.Namespace) -> int:
    # 1. Verify auth
    rc, out, err, parsed, _ = _run_dws(["auth", "status"])
    if not parsed or not parsed.get("authenticated"):
        print("✗ dws 尚未登录。请先运行: dws auth login --recommend")
        return 1

    # 2. Resolve instruments
    targets = resolve_rooms(args.room, args.room_id)
    room_ids_csv = ",".join(rid for rid, _ in targets)
    room_names_str = " + ".join(name for _, name in targets)

    # 3. Sync Aliyun NTP
    print("正在同步阿里云 NTP 时钟并标定 dws 启动耗时...")
    sync = sync_clock(samples=5)
    boot_ms = _measure_dws_boot_ms()

    now_server = time.time() + sync.offset_sec
    target_ts = parse_target_time(at_str=args.at, in_seconds=args.in_sec, now_server_ts=now_server)
    start_iso, end_iso = resolve_slot(
        args.start, args.end, args.date, args.days_ahead, args.time_range, target_ts
    )

    # Total lead time = local dws boot + network/TLS/keychain lead
    if args.lead_ms is not None:
        lead_ms = float(args.lead_ms)
    else:
        lead_ms = round(boot_ms + args.net_lead_ms, 1)

    waves = [int(x.strip()) for x in args.wave_offsets.split(",") if x.strip()]
    if not waves:
        waves = [0]

    fire_ts = target_ts - lead_ms / 1000.0
    print(f"  ✓ 时钟源={sync.source} | 本机偏差={sync.offset_ms:+.2f}ms | RTT={sync.rtt_ms:.1f}ms")
    print(f"  ✓ dws 本地冷/热启动实测={boot_ms:.0f}ms | 总提前触发={lead_ms:.0f}ms（含网络/鉴权补偿 {args.net_lead_ms:.0f}ms）")
    print(f"  ✓ 目标仪器: {room_names_str}")
    print(f"  ✓ 预约时段: {start_iso}  ~  {end_iso}")
    print(f"  ✓ 日程标题: {args.title}")
    print(f"  ✓ 目标零点: {format_ts_ms(target_ts)}（第 1 波将于 {format_ts_ms(fire_ts)} 启动进程，波次偏移 {waves}ms）")
    if args.dry_run:
        print("  ! 当前为 --dry-run 演练模式，不会真正创建日程或预定仪器。")

    caffeinate_proc = subprocess.Popen(
        ["caffeinate", "-dims", "-w", str(os.getpid())],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    event_id: Optional[str] = args.event_id

    def _precreate_event() -> None:
        nonlocal event_id
        if event_id or args.single_step:
            return
        print(f"\n[预热] 提前建空日程获取 eventId ({format_ts_ms(time.time() + sync.offset_sec)})...", flush=True)
        create_args = [
            "calendar", "event", "create",
            "--title", args.title,
            "--start", start_iso,
            "--end", end_iso,
            "--add-online-meeting=false",
        ]
        if args.dry_run:
            create_args.append("--dry-run")
        rc_c, out_c, err_c, parsed_c, ms_c = _run_dws(create_args)
        if args.dry_run:
            print(f"  [dry-run 建日程预览] ({ms_c:.0f}ms) OK")
            event_id = "DRY_RUN_EVENT_ID"
            return
        eid = _extract_event_id(parsed_c)
        if rc_c == 0 and eid:
            event_id = eid
            print(f"  ✓ 预热成功 ({ms_c:.0f}ms)，eventId = {event_id}", flush=True)
        else:
            print(f"  ! 预热建日程未拿到 eventId（将自动改用单步 create --rooms）: {out_c or err_c}", flush=True)

    def _on_resync(new_sync: ClockSyncResult) -> None:
        nonlocal boot_ms, lead_ms
        # Re-warm disk cache & measure fresh boot_ms at T-30s
        boot_ms = _measure_dws_boot_ms()
        if args.lead_ms is None:
            lead_ms = round(boot_ms + args.net_lead_ms, 1)
        print(
            f"[T-30s 二次校准] NTP={new_sync.source} 偏差={new_sync.offset_ms:+.2f}ms | 热启动={boot_ms:.0f}ms | 总提前={lead_ms:.0f}ms",
            flush=True,
        )

    def _on_status(rem: float) -> None:
        print(f"  倒计时 {rem:6.1f} s ...", flush=True)

    def _build_book_args() -> list[str]:
        if event_id and not args.single_step:
            a = ["calendar", "room", "add", "--event", event_id, "--rooms", room_ids_csv]
        else:
            a = [
                "calendar", "event", "create",
                "--title", args.title,
                "--start", start_iso,
                "--end", end_iso,
                "--rooms", room_ids_csv,
                "--add-online-meeting=false",
            ]
        if args.dry_run:
            a.append("--dry-run")
        return a

    try:
        # Phase 1: pre-create event at T-45s
        rem_init = fire_ts - (time.time() + sync.offset_sec)
        if not args.single_step and not event_id:
            if rem_init <= 60.0:
                _precreate_event()
            else:
                sync = wait_until(
                    target_server_ts=target_ts - 45.0,
                    sync_result=sync,
                    lead_ms=0.0,
                    resync_before_sec=999999.0,
                    prepare_before_sec=0.0,
                    on_status=_on_status,
                )
                _precreate_event()

        # Phase 2: wait until exact calibrated launch moment
        sync = wait_until(
            target_server_ts=target_ts,
            sync_result=sync,
            lead_ms=lead_ms,
            on_resync=_on_resync,
            on_status=_on_status,
        )

        # Phase 3: Staggered wave burst (default 3 polite requests covering -20ms ~ +200ms server arrival)
        t_burst0 = time.perf_counter()
        print(f"\n>>> 启动发射波次！对齐时间: {format_ts_ms(time.time() + sync.offset_sec)}", flush=True)

        book_args = _build_book_args()
        results: list[dict[str, Any]] = []
        lock = threading.Lock()
        won_event = threading.Event()

        def _worker(wave_idx: int, offset_ms: int) -> None:
            if offset_ms > 0:
                target_mono = t_burst0 + offset_ms / 1000.0
                while time.perf_counter() < target_mono:
                    if won_event.is_set():
                        return
                    time.sleep(0.002)
            if won_event.is_set():
                return
            t_start = time.time() + sync.offset_sec
            rc_w, out_w, err_w, parsed_w, cost_ms = _run_dws(book_args)
            ok = _is_dws_success(rc_w, parsed_w)
            if ok:
                won_event.set()
            with lock:
                results.append({
                    "wave": wave_idx,
                    "offset_ms": offset_ms,
                    "sent_at": format_ts_ms(t_start),
                    "cost_ms": round(cost_ms, 1),
                    "ok": ok,
                    "out": parsed_w if parsed_w is not None else (out_w or err_w),
                })

        threads = [
            threading.Thread(target=_worker, args=(i + 1, off), daemon=True)
            for i, off in enumerate(waves)
        ]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

        results.sort(key=lambda x: x["wave"])
        any_ok = any(r["ok"] for r in results)
        for r in results:
            flag = "✓ 成功" if r["ok"] else "✗ 未中"
            print(f"  [第 {r['wave']} 波 +{r['offset_ms']}ms] {flag} | 启动={r['sent_at']} | 耗时={r['cost_ms']}ms")
            if r["ok"] or not any_ok:
                snippet = json.dumps(r["out"], ensure_ascii=False) if isinstance(r["out"], dict) else str(r["out"])
                print(f"    返回: {snippet[:300]}")

        if any_ok:
            print(f"\n🎉 预约成功：{room_names_str} ({start_iso} ~ {end_iso})")
            return 0

        # Fallback serial retries (at most args.fallback_retries) in case all waves landed slightly early
        for r_idx in range(1, args.fallback_retries + 1):
            time.sleep(0.15)
            t_start = time.time() + sync.offset_sec
            rc_r, out_r, err_r, parsed_r, cost_ms = _run_dws(book_args)
            if _is_dws_success(rc_r, parsed_r):
                print(f"  [兜底重试 #{r_idx}] ✓ 成功！启动={format_ts_ms(t_start)} | 耗时={cost_ms:.0f}ms")
                print(f"\n🎉 预约成功：{room_names_str} ({start_iso} ~ {end_iso})")
                return 0
            print(f"  [兜底重试 #{r_idx}] ✗ 失败 ({cost_ms:.0f}ms): {(out_r or err_r)[:250]}")

        print("\n未能成功预定，请检查上面服务端返回原因（如已被抢、超出提前天数或时间段不可约）。")
        return 2
    except KeyboardInterrupt:
        print("\n已手动中止。")
        return 130
    finally:
        caffeinate_proc.terminate()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dws_sniper.py",
        description="钉钉官方 dws CLI 毫秒级自动抢仪器（智能会议室）工具",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_sync = sub.add_parser("sync", help="从钉钉拉取并更新本地仪器名录 rooms_catalog.json")
    p_sync.set_defaults(func=cmd_sync)

    p_list = sub.add_parser("list", help="列出或按关键词搜索本地仪器名录")
    p_list.add_argument("keyword", nargs="?", default=None, help="仪器名或分组关键词（如 激光器、定位仪、Thunder）")
    p_list.set_defaults(func=cmd_list)

    p_busy = sub.add_parser("busy", help="查询某台仪器指定日期的占用时段")
    p_busy.add_argument("--room", default=None, help="仪器名称关键词（支持逗号分隔多台）")
    p_busy.add_argument("--room-id", default=None, help="直接传 roomId（可选）")
    p_busy.add_argument("--date", default=None, help="查询日期 YYYY-MM-DD（默认今天）")
    p_busy.set_defaults(func=cmd_busy)

    p_b = sub.add_parser("book", help="定时毫秒级抢预定仪器（支持一次同时绑定最多 5 台）")
    p_b.add_argument("--room", default=None, help="仪器名称关键词，多台用逗号分隔，如 '定位仪1-左右,注射泵1-通道1,气体麻醉系统1'")
    p_b.add_argument("--room-id", default=None, help="直接指定 roomId（可选，优先于 --room）")
    p_b.add_argument("--date", default=None, help="预约日期 YYYY-MM-DD（配合 --time 使用）")
    p_b.add_argument("--days-ahead", type=int, default=None, help="按开抢日往后顺延 N 天（如零点抢 7 天后就填 7，配合 --time 使用）")
    p_b.add_argument("--time", dest="time_range", default=None, help="预约时段 HH:MM-HH:MM，如 09:00-12:00")
    p_b.add_argument("--start", default=None, help="完整 ISO 开始时间（可替代 --date/--time）")
    p_b.add_argument("--end", default=None, help="完整 ISO 结束时间（可替代 --date/--time）")
    p_b.add_argument("--title", default="仪器实验预约", help="日程标题")
    p_b.add_argument("--at", default="00:00:00", help="开抢时刻，默认下一个 00:00:00")
    p_b.add_argument("--in", dest="in_sec", type=float, default=None, help="N 秒后触发（测试演练用）")
    p_b.add_argument("--lead-ms", type=float, default=None, help="手动指定总提前毫秒数（留空则自动=实测dws启动耗时+net-lead-ms）")
    p_b.add_argument("--net-lead-ms", type=float, default=120.0, help="除进程启动外的网络/鉴权提前补偿毫秒数（默认 120ms）")
    p_b.add_argument("--wave-offsets", default="0,80,180", help="错峰发射波次偏移毫秒，逗号分隔（默认 0,80,180，共 3 波）")
    p_b.add_argument("--fallback-retries", type=int, default=2, help="三波全失败时的串行兜底重试次数（默认 2）")
    p_b.add_argument("--event-id", default=None, help="可选：绑定到已有日程 eventId")
    p_b.add_argument("--single-step", action="store_true", help="跳过预热建日程，零点直接单步 create --rooms")
    p_b.add_argument("--dry-run", action="store_true", help="演练预览，不实际提交")
    p_b.set_defaults(func=cmd_book)

    return parser


def main() -> int:
    args = build_parser().parse_args()
    try:
        return args.func(args)
    except ValueError as e:
        print(f"参数错误：{e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
