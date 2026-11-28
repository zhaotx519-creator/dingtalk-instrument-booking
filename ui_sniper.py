#!/usr/bin/env python3
"""Mac 钉钉客户端毫秒级自动抢仪器（智能会议室）工具。

特性：
- 零第三方 Python 依赖，直接调用 macOS CoreGraphics (CGEvent)，单次点击 < 1ms。
- 自动同步阿里云 NTP 时钟（并在 T-30s 二次校准），支持 --lead-ms 微调提前量。
- 支持单击、双击、拖拽（日历时间轴拖选）、按键、多步编排与安全重复点击。
- 运行时自动挂起 caffeinate 防止 Mac 休眠/锁屏，T-3s 自动置顶钉钉窗口。
- 紧急刹车：Ctrl+C 或将鼠标甩到屏幕左上角 (0, 0) 立即中止。
"""

from __future__ import annotations

import argparse
import ctypes
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from ntp_sync import ClockSyncResult, format_ts_ms, parse_target_time, sync_clock, wait_until

BASE_DIR = Path(__file__).resolve().parent
PROFILES_DIR = BASE_DIR / "profiles"

# --- macOS CoreGraphics / ApplicationServices ctypes bindings (arm64-safe explicit signatures) ---

_cg = ctypes.CDLL("/System/Library/Frameworks/CoreGraphics.framework/CoreGraphics")
_cf = ctypes.CDLL("/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation")
_as = ctypes.CDLL("/System/Library/Frameworks/ApplicationServices.framework/ApplicationServices")


class CGPoint(ctypes.Structure):
    _fields_ = [("x", ctypes.c_double), ("y", ctypes.c_double)]


_cg.CGEventCreate.argtypes = [ctypes.c_void_p]
_cg.CGEventCreate.restype = ctypes.c_void_p

_cg.CGEventGetLocation.argtypes = [ctypes.c_void_p]
_cg.CGEventGetLocation.restype = CGPoint

_cg.CGEventCreateMouseEvent.argtypes = [ctypes.c_void_p, ctypes.c_uint32, CGPoint, ctypes.c_uint32]
_cg.CGEventCreateMouseEvent.restype = ctypes.c_void_p

_cg.CGEventSetIntegerValueField.argtypes = [ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int64]
_cg.CGEventSetIntegerValueField.restype = None

_cg.CGEventCreateKeyboardEvent.argtypes = [ctypes.c_void_p, ctypes.c_uint16, ctypes.c_bool]
_cg.CGEventCreateKeyboardEvent.restype = ctypes.c_void_p

_cg.CGEventSetFlags.argtypes = [ctypes.c_void_p, ctypes.c_uint64]
_cg.CGEventSetFlags.restype = None

_cg.CGEventPost.argtypes = [ctypes.c_uint32, ctypes.c_void_p]
_cg.CGEventPost.restype = None

_cf.CFRelease.argtypes = [ctypes.c_void_p]
_cf.CFRelease.restype = None

_as.AXIsProcessTrusted.argtypes = []
_as.AXIsProcessTrusted.restype = ctypes.c_bool

kCGEventLeftMouseDown = 1
kCGEventLeftMouseUp = 2
kCGEventMouseMoved = 5
kCGEventLeftMouseDragged = 6
kCGMouseButtonLeft = 0
kCGMouseEventClickState = 1
kCGHIDEventTap = 0

MOD_FLAGS = {
    "shift": 0x00020000,
    "ctrl": 0x00040000,
    "control": 0x00040000,
    "alt": 0x00080000,
    "option": 0x00080000,
    "cmd": 0x00100000,
    "command": 0x00100000,
}

KEYCODES = {
    "return": 36,
    "enter": 36,
    "tab": 48,
    "space": 49,
    "delete": 51,
    "backspace": 51,
    "esc": 53,
    "escape": 53,
    "a": 0, "s": 1, "d": 2, "f": 3, "h": 4, "g": 5, "z": 6, "x": 7, "c": 8, "v": 9,
    "b": 11, "q": 12, "w": 13, "e": 14, "r": 15, "y": 16, "t": 17,
    "1": 18, "2": 19, "3": 20, "4": 21, "6": 22, "5": 23, "9": 25, "7": 26, "8": 28, "0": 29,
    "o": 31, "u": 32, "i": 34, "p": 35, "l": 37, "j": 38, "k": 40, "n": 45, "m": 46,
    "f5": 96,
    "left": 123, "right": 124, "down": 125, "up": 126,
}


def is_accessibility_trusted() -> bool:
    return bool(_as.AXIsProcessTrusted())


def open_accessibility_settings() -> None:
    subprocess.run(
        ["open", "x-apple.systempreferences:com.apple.preference.security?Privacy_Accessibility"],
        check=False,
    )


def get_mouse_pos() -> tuple[float, float]:
    ev = _cg.CGEventCreate(None)
    if not ev:
        raise RuntimeError("CGEventCreate 失败")
    try:
        pt = _cg.CGEventGetLocation(ev)
        return float(pt.x), float(pt.y)
    finally:
        _cf.CFRelease(ev)


def check_failsafe(planned_x: float = 100.0, planned_y: float = 100.0) -> None:
    """If user threw cursor to top-left corner (<=3, <=3), abort safely."""
    if planned_x <= 10 and planned_y <= 10:
        return
    x, y = get_mouse_pos()
    if x <= 3.0 and y <= 3.0:
        raise KeyboardInterrupt("触发左上角紧急刹车，已立即中止后续操作！")


def _post_mouse(event_type: int, x: float, y: float, click_state: int = 0) -> None:
    pt = CGPoint(float(x), float(y))
    ev = _cg.CGEventCreateMouseEvent(None, event_type, pt, kCGMouseButtonLeft)
    if not ev:
        raise RuntimeError(f"CGEventCreateMouseEvent 失败 (type={event_type})")
    try:
        if click_state > 0:
            _cg.CGEventSetIntegerValueField(ev, kCGMouseEventClickState, click_state)
        _cg.CGEventPost(kCGHIDEventTap, ev)
    finally:
        _cf.CFRelease(ev)


def move_mouse(x: float, y: float) -> None:
    _post_mouse(kCGEventMouseMoved, x, y)


def click_mouse(x: float, y: float, double: bool = False, hold_ms: float = 18.0) -> None:
    move_mouse(x, y)
    time.sleep(0.012)
    clicks = 2 if double else 1
    for c in range(1, clicks + 1):
        _post_mouse(kCGEventLeftMouseDown, x, y, click_state=c)
        time.sleep(hold_ms / 1000.0)
        _post_mouse(kCGEventLeftMouseUp, x, y, click_state=c)
        if c < clicks:
            time.sleep(0.035)


def drag_mouse(x1: float, y1: float, x2: float, y2: float, duration_ms: float = 180.0, steps: int = 16) -> None:
    move_mouse(x1, y1)
    time.sleep(0.02)
    _post_mouse(kCGEventLeftMouseDown, x1, y1, click_state=1)
    time.sleep(0.03)
    steps = max(2, int(steps))
    step_sleep = max(0.005, (duration_ms / 1000.0) / steps)
    for i in range(1, steps + 1):
        ratio = i / steps
        cx = x1 + (x2 - x1) * ratio
        cy = y1 + (y2 - y1) * ratio
        _post_mouse(kCGEventLeftMouseDragged, cx, cy, click_state=1)
        time.sleep(step_sleep)
    time.sleep(0.025)
    _post_mouse(kCGEventLeftMouseUp, x2, y2, click_state=1)


def press_key(combo: str) -> None:
    parts = [p.strip().lower() for p in combo.split("+") if p.strip()]
    if not parts:
        return
    flags = 0
    key_name = parts[-1]
    for mod in parts[:-1]:
        if mod not in MOD_FLAGS:
            raise ValueError(f"未知修饰键: {mod!r}")
        flags |= MOD_FLAGS[mod]
    if key_name not in KEYCODES:
        raise ValueError(f"暂不支持的按键: {key_name!r}")
    keycode = KEYCODES[key_name]

    down = _cg.CGEventCreateKeyboardEvent(None, keycode, True)
    up = _cg.CGEventCreateKeyboardEvent(None, keycode, False)
    try:
        if flags:
            _cg.CGEventSetFlags(down, flags)
            _cg.CGEventSetFlags(up, flags)
        _cg.CGEventPost(kCGHIDEventTap, down)
        time.sleep(0.02)
        _cg.CGEventPost(kCGHIDEventTap, up)
    finally:
        if down:
            _cf.CFRelease(down)
        if up:
            _cf.CFRelease(up)


def activate_dingtalk() -> bool:
    """Bring DingTalk Desktop window to front if installed/running."""
    scripts = [
        'tell application id "com.alibaba.DingTalkMac" to activate',
        'tell application "DingTalk" to activate',
        'tell application "钉钉" to activate',
    ]
    for sc in scripts:
        res = subprocess.run(["osascript", "-e", sc], capture_output=True, text=True)
        if res.returncode == 0:
            return True
    return False


def find_dingtalk_app() -> list[str]:
    found: list[str] = []
    for root in [Path("/Applications"), Path.home() / "Applications"]:
        if not root.exists():
            continue
        for item in root.iterdir():
            if "dingtalk" in item.name.lower() or "钉钉" in item.name:
                found.append(str(item))
    return found


def profile_path(name: str) -> Path:
    PROFILES_DIR.mkdir(parents=True, exist_ok=True)
    p = Path(name)
    if p.suffix == ".json" and p.exists():
        return p
    clean = name[:-5] if name.endswith(".json") else name
    return PROFILES_DIR / f"{clean}.json"


def load_profile(name: str) -> dict[str, Any]:
    path = profile_path(name)
    if not path.exists():
        raise FileNotFoundError(f"找不到方案文件: {path}")
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def execute_steps(
    steps: list[dict[str, Any]],
    sync_result: ClockSyncResult,
    move_only: bool = False,
) -> None:
    for idx, step in enumerate(steps, start=1):
        action = step.get("action", "click")
        label = step.get("label", f"步骤{idx}")
        repeat = max(1, int(step.get("repeat", 1)))
        interval_ms = float(step.get("interval_ms", 80.0))
        delay_ms = float(step.get("delay_ms", 0.0))

        for r in range(1, repeat + 1):
            tx = float(step.get("x", 100.0))
            ty = float(step.get("y", 100.0))
            check_failsafe(tx, ty)

            ts_str = format_ts_ms(time.time() + sync_result.offset_sec)
            rep_tag = f" ({r}/{repeat})" if repeat > 1 else ""
            mode_tag = "[仅移动预览]" if move_only else "[执行]"

            if action == "click":
                print(f"  {ts_str} {mode_tag} #{idx}{rep_tag} 单击 ({tx:.1f}, {ty:.1f}) - {label}", flush=True)
                if move_only:
                    move_mouse(tx, ty)
                else:
                    click_mouse(tx, ty, double=False)
            elif action == "double_click":
                print(f"  {ts_str} {mode_tag} #{idx}{rep_tag} 双击 ({tx:.1f}, {ty:.1f}) - {label}", flush=True)
                if move_only:
                    move_mouse(tx, ty)
                else:
                    click_mouse(tx, ty, double=True)
            elif action == "drag":
                x2 = float(step["x2"])
                y2 = float(step["y2"])
                dur = float(step.get("duration_ms", 180.0))
                print(
                    f"  {ts_str} {mode_tag} #{idx}{rep_tag} 拖拽 ({tx:.1f},{ty:.1f}) -> ({x2:.1f},{y2:.1f}) - {label}",
                    flush=True,
                )
                if move_only:
                    move_mouse(tx, ty)
                    time.sleep(0.25)
                    move_mouse(x2, y2)
                else:
                    drag_mouse(tx, ty, x2, y2, duration_ms=dur)
            elif action == "key":
                combo = str(step["key"])
                print(f"  {ts_str} {mode_tag} #{idx}{rep_tag} 按键 [{combo}] - {label}", flush=True)
                if not move_only:
                    press_key(combo)
            else:
                raise ValueError(f"未知动作类型: {action}")

            if r < repeat and interval_ms > 0:
                time.sleep(interval_ms / 1000.0)

        if delay_ms > 0 and idx < len(steps):
            time.sleep(delay_ms / 1000.0)


def _countdown_capture(prompt_msg: str, countdown_sec: int = 3) -> tuple[float, float]:
    input(f"{prompt_msg}（准备好后按回车开始 {countdown_sec} 秒倒计时）> ")
    for i in range(countdown_sec, 0, -1):
        x, y = get_mouse_pos()
        print(f"  {i}... 当前光标 ({x:.1f}, {y:.1f})", flush=True)
        time.sleep(1.0)
    x, y = get_mouse_pos()
    print(f"  ✓ 已记录坐标: ({x:.1f}, {y:.1f})")
    return round(x, 1), round(y, 1)


def cmd_check(args: argparse.Namespace) -> int:
    print("=== 1. macOS 辅助功能权限检查 ===")
    trusted = is_accessibility_trusted()
    if trusted:
        print("  ✓ 已获得辅助功能权限，可发送毫秒级鼠标/键盘事件。")
    else:
        print("  ✗ 尚未获得辅助功能权限！")
        print("    请在「系统设置 → 隐私与安全性 → 辅助功能」中勾选你正在使用的终端（如 终端 / iTerm）。")
        if args.prompt:
            print("    正在为你打开系统设置面板...")
            open_accessibility_settings()

    print("\n=== 2. 钉钉桌面客户端检查 ===")
    apps = find_dingtalk_app()
    if apps:
        print(f"  ✓ 已检测到钉钉客户端: {', '.join(apps)}")
    else:
        print("  ! 未在 /Applications 检测到钉钉 Mac 客户端。")
        print("    建议先从 https://www.dingtalk.com/download 安装 Mac 版钉钉（电脑端比手机端延迟低且更稳定）。")

    print("\n=== 3. 阿里云 NTP 时钟对时检查 ===")
    sync = sync_clock(samples=5)
    print(f"  时钟源: {sync.source} (成功采样 {sync.samples_ok}/5)")
    print(f"  本机偏差: {sync.offset_ms:+.2f} ms（正值表示本机偏慢，负值表示本机偏快）")
    print(f"  网络往返 RTT: {sync.rtt_ms:.2f} ms（单程网络延迟约 {sync.rtt_ms / 2:.1f} ms）")
    print(f"  对齐后当前时间: {format_ts_ms(time.time() + sync.offset_sec)}")
    return 0


def cmd_pos(_args: argparse.Namespace) -> int:
    print("实时显示鼠标屏幕坐标（按 Ctrl+C 退出）：")
    try:
        while True:
            x, y = get_mouse_pos()
            print(f"\r  x = {x:7.1f},  y = {y:7.1f}   ", end="", flush=True)
            time.sleep(0.08)
    except KeyboardInterrupt:
        print("\n已退出。")
    return 0


def cmd_record(args: argparse.Namespace) -> int:
    target = profile_path(args.name)
    print(f"开始录制方案: {args.name} -> {target}")
    print("提示：请先打开 Mac 钉钉并固定窗口位置（建议最大化或靠屏幕左上角固定，防止坐标偏移）。")

    steps: list[dict[str, Any]] = []
    while True:
        print(f"\n当前已录 {len(steps)} 步。请选择要添加的动作：")
        print("  [1] 单击 (click)        - 适合切日期、点时间格、点提交按钮")
        print("  [2] 双击 (double_click)")
        print("  [3] 拖拽 (drag)         - 适合日历会议室视图拖选时间段")
        print("  [4] 按键 (key)          - 例如 return / cmd+r")
        print("  [d] 完成并保存")
        choice = input("选择 > ").strip().lower()
        if choice in ("d", "done", "q"):
            break

        step: dict[str, Any] = {}
        if choice in ("1", "2"):
            step["action"] = "click" if choice == "1" else "double_click"
            step["label"] = input("给这一步起个名字（如：点击确定预定）> ").strip() or f"步骤{len(steps) + 1}"
            x, y = _countdown_capture(f"请将鼠标移到【{step['label']}】按钮正中央", args.countdown)
            step["x"], step["y"] = x, y
        elif choice == "3":
            step["action"] = "drag"
            step["label"] = input("给这一步起个名字（如：拖选09:00-12:00）> ").strip() or f"步骤{len(steps) + 1}"
            x1, y1 = _countdown_capture("第一步：将鼠标移到拖拽【起点】", args.countdown)
            x2, y2 = _countdown_capture("第二步：将鼠标移到拖拽【终点】", args.countdown)
            step["x"], step["y"], step["x2"], step["y2"] = x1, y1, x2, y2
            dur_raw = input("拖拽耗时毫秒数（默认 180）> ").strip()
            step["duration_ms"] = float(dur_raw) if dur_raw else 180.0
        elif choice == "4":
            step["action"] = "key"
            step["label"] = input("给这一步起个名字（如：回车提交）> ").strip() or f"步骤{len(steps) + 1}"
            step["key"] = input("输入按键组合（如 return、cmd+r、esc）> ").strip().lower()
        else:
            print("无效选项，请重新输入。")
            continue

        rep_raw = input("本步重复次数（默认 1；如果是最后一步提交按钮，建议填 3 防提前几毫秒失败）> ").strip()
        repeat = int(rep_raw) if rep_raw else 1
        if repeat > 1:
            step["repeat"] = repeat
            int_raw = input("重复间隔毫秒数（默认 80）> ").strip()
            step["interval_ms"] = float(int_raw) if int_raw else 80.0

        delay_raw = input("执行完本步后等待多少毫秒再进下一步（最后一步填 0，默认 150）> ").strip()
        step["delay_ms"] = float(delay_raw) if delay_raw else 150.0
        steps.append(step)

    if not steps:
        print("未录制任何步骤，取消保存。")
        return 1

    # Last step doesn't need trailing delay
    steps[-1]["delay_ms"] = 0
    data = {
        "name": args.name,
        "description": input("可选备注（如：共聚焦显微镜 09:00-12:00）> ").strip(),
        "default_lead_ms": 25,
        "activate_dingtalk": True,
        "steps": steps,
    }
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

    print(f"\n✓ 已保存方案到 {target}")
    print(f"建议先运行演练确认坐标准确：\n  python3 ui_sniper.py test {args.name}")
    return 0


def cmd_list(_args: argparse.Namespace) -> int:
    PROFILES_DIR.mkdir(parents=True, exist_ok=True)
    files = sorted(PROFILES_DIR.glob("*.json"))
    if not files:
        print("暂无录制方案。请先运行：python3 ui_sniper.py record <方案名>")
        return 0
    for f in files:
        try:
            data = json.loads(f.read_text(encoding="utf-8"))
            desc = data.get("description", "")
            n_steps = len(data.get("steps", []))
            print(f"  - {f.stem:20s} ({n_steps} 步) {desc}")
        except Exception as e:
            print(f"  - {f.stem:20s} [读取失败: {e}]")
    return 0


def cmd_test(args: argparse.Namespace) -> int:
    data = load_profile(args.name)
    steps = data.get("steps", [])
    if not steps:
        print("方案里没有任何步骤。")
        return 1

    if not is_accessibility_trusted():
        print("✗ 尚未开启辅助功能权限！请先运行：python3 ui_sniper.py check --prompt")
        return 1

    mode_str = "真实点击" if args.real_click else "仅移动光标预览（不会点击）"
    print(f"准备演练方案【{args.name}】({len(steps)} 步) — 模式：{mode_str}")
    print("3 秒后开始（如需紧急中止，按 Ctrl+C 或把鼠标甩到左上角）...")
    time.sleep(3.0)

    if data.get("activate_dingtalk", True) and not args.no_activate:
        activate_dingtalk()
        time.sleep(0.3)

    sync = ClockSyncResult(offset_sec=0.0, rtt_sec=0.0, source="local", samples_ok=0)
    try:
        execute_steps(steps, sync, move_only=not args.real_click)
        print("✓ 演练完成。")
    except KeyboardInterrupt as e:
        print(f"\n已中止：{e}")
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    data = load_profile(args.name)
    steps = data.get("steps", [])
    if not steps:
        print("方案里没有任何步骤。")
        return 1

    if not args.move_only and not is_accessibility_trusted():
        print("✗ 尚未开启辅助功能权限，无法执行点击！")
        print("  请先运行：python3 ui_sniper.py check --prompt")
        return 1

    print("正在同步阿里云 NTP 时钟...")
    sync = sync_clock(samples=5)
    print(
        f"  ✓ 时钟源={sync.source} | 本机偏差={sync.offset_ms:+.2f}ms | RTT={sync.rtt_ms:.2f}ms"
    )

    now_server = time.time() + sync.offset_sec
    target_ts = parse_target_time(at_str=args.at, in_seconds=args.in_sec, now_server_ts=now_server)
    lead_ms = args.lead_ms if args.lead_ms is not None else float(data.get("default_lead_ms", 25.0))
    fire_ts = target_ts - lead_ms / 1000.0

    print(f"方案名称: {args.name}（{len(steps)} 步）")
    print(f"目标时间: {format_ts_ms(target_ts)}（阿里云对齐时间）")
    print(f"提前补偿: {lead_ms:+.1f} ms -> 实际触发时刻: {format_ts_ms(fire_ts)}")
    if args.move_only:
        print("当前模式: --move-only（安全演练，只移动不点击）")
    print("安全提示: 挂机期间已开启防息屏；随时按 Ctrl+C 或将鼠标甩到屏幕左上角可紧急中止。\n")

    # Keep Mac awake & screen on until script exits
    caffeinate_proc = subprocess.Popen(
        ["caffeinate", "-dims", "-w", str(os.getpid())],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    def _on_resync(new_sync: ClockSyncResult) -> None:
        print(
            f"[T-30s 二次对时] 时钟源={new_sync.source} | 偏差={new_sync.offset_ms:+.2f}ms | RTT={new_sync.rtt_ms:.2f}ms",
            flush=True,
        )

    def _on_prepare() -> None:
        if data.get("activate_dingtalk", True) and not args.no_activate:
            ok = activate_dingtalk()
            print(f"[T-3s 预热] 置顶钉钉窗口: {'成功' if ok else '未找到窗口（将直接按当前前台窗口执行）'}", flush=True)

    def _on_status(rem: float) -> None:
        print(f"  倒计时 {rem:6.1f} s ...", flush=True)

    try:
        sync = wait_until(
            target_server_ts=target_ts,
            sync_result=sync,
            lead_ms=lead_ms,
            on_resync=_on_resync,
            on_prepare=_on_prepare,
            on_status=_on_status,
        )
        print(f"\n>>> 开抢！对齐时间: {format_ts_ms(time.time() + sync.offset_sec)}", flush=True)
        execute_steps(steps, sync, move_only=args.move_only)
        print(f">>> 全部动作执行完毕！结束时间: {format_ts_ms(time.time() + sync.offset_sec)}")
    except KeyboardInterrupt as e:
        print(f"\n已中止：{e}")
        return 130
    finally:
        caffeinate_proc.terminate()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ui_sniper.py",
        description="Mac 钉钉客户端毫秒级自动抢仪器脚本（阿里云 NTP 对时 + CoreGraphics 原生点击）",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_check = sub.add_parser("check", help="检查辅助功能权限、钉钉客户端与阿里云 NTP 对时")
    p_check.add_argument("--prompt", action="store_true", help="若无权限则自动打开系统设置辅助功能页")
    p_check.set_defaults(func=cmd_check)

    p_pos = sub.add_parser("pos", help="实时显示当前鼠标屏幕坐标")
    p_pos.set_defaults(func=cmd_pos)

    p_rec = sub.add_parser("record", help="交互式录制一套抢仪器点击/拖拽动作")
    p_rec.add_argument("name", help="方案名称（如 confocal、facs）")
    p_rec.add_argument("--countdown", type=int, default=3, help="录坐标前倒计时秒数（默认 3）")
    p_rec.set_defaults(func=cmd_record)

    p_list = sub.add_parser("list", help="列出已保存的方案")
    p_list.set_defaults(func=cmd_list)

    p_test = sub.add_parser("test", help="演练已录制的方案（默认只移鼠标不点击）")
    p_test.add_argument("name", help="方案名称")
    p_test.add_argument("--real-click", action="store_true", help="真实执行点击（谨慎用于演练测试）")
    p_test.add_argument("--no-activate", action="store_true", help="不自动切换置顶钉钉窗口")
    p_test.set_defaults(func=cmd_test)

    p_run = sub.add_parser("run", help="正式定时开抢")
    p_run.add_argument("name", help="方案名称")
    p_run.add_argument("--at", default="00:00:00", help="目标时间，默认下一个 00:00:00（也可填 2026-11-28T00:00:00）")
    p_run.add_argument("--in", dest="in_sec", type=float, default=None, help="N 秒后触发（覆盖 --at，适合试跑）")
    p_run.add_argument("--lead-ms", type=float, default=None, help="提前触发毫秒数（默认读方案配置 25ms，用于补偿网络延迟）")
    p_run.add_argument("--move-only", action="store_true", help="只移动光标不点击（定时演练用）")
    p_run.add_argument("--no-activate", action="store_true", help="不自动置顶钉钉窗口")
    p_run.set_defaults(func=cmd_run)

    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
