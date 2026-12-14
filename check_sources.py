#!/usr/bin/env python3
"""
LibreTV 自建数据源测速、过滤与托管工具（零第三方依赖，纯 Python 标准库实现）。

功能：
1. 读取本地 candidates.json，并可选拉取其中的 upstreamSubscriptions 远程订阅合并去重。
2. 并发检测每个点播源（Apple CMS V10 JSON 接口）和直播源（M3U 订阅）的连通性与延迟。
3. 过滤失效源，按响应延迟升序排列，输出标准 LibreTV-SourceList v2 JSON 文件。
4. 支持一次性执行（适合 GitHub Actions / Cron）与常驻定时测速 + HTTP 托管模式（适合 NAS Docker）。
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import functools
import http.server
import json
import os
import pathlib
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

USER_AGENT = "LibreTV-SourceManager/1.0 (+https://github.com/LibreSpark/LibreTV)"
MAX_VOD_SOURCES = 100
MAX_LIVE_SOURCES = 50


def normalize_url(url: str) -> str:
    """规范化 URL，去除首尾空白及末尾多余斜杠。"""
    return url.strip().rstrip("/")


def build_ssl_context(insecure: bool = False) -> ssl.SSLContext:
    """构建 SSL 上下文。"""
    if insecure:
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        return ctx
    return ssl.create_default_context()


def http_get_text(
    url: str,
    timeout: float,
    ssl_ctx: ssl.SSLContext,
    max_bytes: int = 512 * 1024,
) -> tuple[int, str, float]:
    """发起 HTTP GET 请求并返回 (状态码, 文本内容, 耗时ms)。"""
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": USER_AGENT,
            "Accept": "application/json, text/plain, */*",
        },
        method="GET",
    )
    start = time.perf_counter()
    with urllib.request.urlopen(req, timeout=timeout, context=ssl_ctx) as resp:
        status = getattr(resp, "status", resp.getcode())
        raw = resp.read(max_bytes)
        elapsed_ms = round((time.perf_counter() - start) * 1000, 1)
        text = raw.decode("utf-8", errors="replace")
        return status, text, elapsed_ms


def load_upstream_subscription(
    sub_url: str, timeout: float, ssl_ctx: ssl.SSLContext
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """拉取单个上游 LibreTV-SourceList 订阅，提取点播源与直播源。"""
    try:
        status, text, _ = http_get_text(sub_url, timeout=timeout, ssl_ctx=ssl_ctx, max_bytes=2 * 1024 * 1024)
        if status != 200:
            print(f"[WARN] 上游订阅返回非 200 ({status}): {sub_url}")
            return [], []
        data = json.loads(text)
        vod = data.get("sources") if isinstance(data, dict) else []
        live = data.get("liveSources") if isinstance(data, dict) else []
        vod_list = [item for item in vod if isinstance(item, dict) and item.get("url")] if isinstance(vod, list) else []
        live_list = [item for item in live if isinstance(item, dict) and item.get("url")] if isinstance(live, list) else []
        print(f"[INFO] 已加载上游订阅 {sub_url} -> 点播 {len(vod_list)} 个, 直播 {len(live_list)} 个")
        return vod_list, live_list
    except Exception as exc:
        print(f"[WARN] 拉取上游订阅失败 {sub_url}: {exc}")
        return [], []


def deduplicate_items(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """按规范化后的 URL 去重，保留先出现的条目。"""
    seen: set[str] = set()
    result: list[dict[str, Any]] = []
    for item in items:
        raw_url = str(item.get("url", "")).strip()
        if not raw_url or not raw_url.startswith(("http://", "https://")):
            continue
        norm = normalize_url(raw_url)
        if norm in seen:
            continue
        seen.add(norm)
        cleaned = dict(item)
        cleaned["url"] = norm
        if not cleaned.get("name"):
            cleaned["name"] = urllib.parse.urlparse(norm).hostname or norm
        result.append(cleaned)
    return result


def check_vod_source(
    item: dict[str, Any], timeout: float, ssl_ctx: ssl.SSLContext
) -> dict[str, Any]:
    """检测单个苹果 CMS V10 点播源可用性及延迟。"""
    base_url = item["url"]
    sep = "&" if "?" in base_url else "?"
    test_url = f"{base_url}{sep}ac=videolist&pg=1"
    try:
        status, text, latency_ms = http_get_text(test_url, timeout=timeout, ssl_ctx=ssl_ctx)
        if status != 200:
            return {"ok": False, "item": item, "latency_ms": None, "reason": f"HTTP {status}"}
        payload = json.loads(text)
        if not isinstance(payload, dict) or not isinstance(payload.get("list"), list) or len(payload["list"]) == 0:
            return {"ok": False, "item": item, "latency_ms": latency_ms, "reason": "JSON 缺少有效 list 数据"}
        return {"ok": True, "item": item, "latency_ms": latency_ms, "reason": "OK"}
    except Exception as exc:
        return {"ok": False, "item": item, "latency_ms": None, "reason": str(exc)}


def check_live_source(
    item: dict[str, Any], timeout: float, ssl_ctx: ssl.SSLContext
) -> dict[str, Any]:
    """检测单个 M3U 直播源可用性及延迟。"""
    url = item["url"]
    try:
        status, text, latency_ms = http_get_text(url, timeout=timeout, ssl_ctx=ssl_ctx, max_bytes=128 * 1024)
        if status != 200:
            return {"ok": False, "item": item, "latency_ms": None, "reason": f"HTTP {status}"}
        if "#EXTM3U" not in text[:2048].upper():
            return {"ok": False, "item": item, "latency_ms": latency_ms, "reason": "响应内容不是有效 M3U 列表"}
        return {"ok": True, "item": item, "latency_ms": latency_ms, "reason": "OK"}
    except Exception as exc:
        return {"ok": False, "item": item, "latency_ms": None, "reason": str(exc)}


def run_check(
    config_path: pathlib.Path,
    output_dir: pathlib.Path,
    timeout: float = 8.0,
    workers: int = 10,
    include_adult: bool = False,
    dry_run: bool = False,
    insecure: bool = False,
) -> dict[str, Any]:
    """执行一次完整的候选源拉取、并发测速与结果生成。"""
    config = json.loads(config_path.read_text(encoding="utf-8"))
    ssl_ctx = build_ssl_context(insecure=insecure)

    vod_candidates: list[dict[str, Any]] = list(config.get("sources", []))
    live_candidates: list[dict[str, Any]] = list(config.get("liveSources", []))

    for sub_url in config.get("upstreamSubscriptions", []):
        if isinstance(sub_url, str) and sub_url.strip():
            up_vod, up_live = load_upstream_subscription(sub_url.strip(), timeout=timeout, ssl_ctx=ssl_ctx)
            vod_candidates.extend(up_vod)
            live_candidates.extend(up_live)

    vod_candidates = deduplicate_items(vod_candidates)
    live_candidates = deduplicate_items(live_candidates)

    if not include_adult:
        vod_candidates = [s for s in vod_candidates if not bool(s.get("isAdult", False))]

    print(f"[INFO] 开始并发测速：点播源 {len(vod_candidates)} 个，直播源 {len(live_candidates)} 个 (timeout={timeout}s, workers={workers})")

    vod_results: list[dict[str, Any]] = []
    live_results: list[dict[str, Any]] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        vod_futures = [pool.submit(check_vod_source, item, timeout, ssl_ctx) for item in vod_candidates]
        live_futures = [pool.submit(check_live_source, item, timeout, ssl_ctx) for item in live_candidates]
        for fut in concurrent.futures.as_completed(vod_futures):
            vod_results.append(fut.result())
        for fut in concurrent.futures.as_completed(live_futures):
            live_results.append(fut.result())

    passed_vod = sorted(
        [r for r in vod_results if r["ok"]],
        key=lambda r: r["latency_ms"] if r["latency_ms"] is not None else 999999,
    )
    passed_live = sorted(
        [r for r in live_results if r["ok"]],
        key=lambda r: r["latency_ms"] if r["latency_ms"] is not None else 999999,
    )

    def sanitize_vod(item: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {"name": item["name"], "url": item["url"]}
        if item.get("detail"):
            out["detail"] = str(item["detail"]).strip().rstrip("/")
        if "isAdult" in item:
            out["isAdult"] = bool(item["isAdult"])
        return out

    def sanitize_live(item: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {"name": item["name"], "url": item["url"]}
        if item.get("epg"):
            out["epg"] = str(item["epg"]).strip()
        return out

    subscription_payload = {
        "name": config.get("name", "我的自建精选影视与直播源"),
        "version": 2,
        "sources": [sanitize_vod(r["item"]) for r in passed_vod[:MAX_VOD_SOURCES]],
        "liveSources": [sanitize_live(r["item"]) for r in passed_live[:MAX_LIVE_SOURCES]],
    }

    now_iso = dt.datetime.now(dt.timezone.utc).astimezone().isoformat(timespec="seconds")
    report_payload = {
        "updatedAt": now_iso,
        "summary": {
            "vodTotal": len(vod_candidates),
            "vodPassed": len(passed_vod),
            "liveTotal": len(live_candidates),
            "livePassed": len(passed_live),
        },
        "vodDetails": [
            {
                "name": r["item"]["name"],
                "url": r["item"]["url"],
                "ok": r["ok"],
                "latencyMs": r["latency_ms"],
                "reason": r["reason"],
            }
            for r in sorted(vod_results, key=lambda x: (not x["ok"], x["latency_ms"] or 999999))
        ],
        "liveDetails": [
            {
                "name": r["item"]["name"],
                "url": r["item"]["url"],
                "ok": r["ok"],
                "latencyMs": r["latency_ms"],
                "reason": r["reason"],
            }
            for r in sorted(live_results, key=lambda x: (not x["ok"], x["latency_ms"] or 999999))
        ],
    }

    print(
        f"[DONE] 测速完成：点播可用 {len(passed_vod)}/{len(vod_candidates)}，"
        f"直播可用 {len(passed_live)}/{len(live_candidates)}"
    )

    if dry_run:
        print("[DRY-RUN] 预览模式未写入文件。可用前 5 个点播源：")
        for r in passed_vod[:5]:
            print(f"  - {r['item']['name']} ({r['latency_ms']} ms): {r['item']['url']}")
        return report_payload

    output_dir.mkdir(parents=True, exist_ok=True)
    sub_file = output_dir / "libretv-sources.json"
    report_file = output_dir / "report.json"

    # 原子写入，避免托管 HTTP 读取到半截文件
    sub_tmp = output_dir / ".libretv-sources.json.tmp"
    sub_tmp.write_text(json.dumps(subscription_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(sub_tmp, sub_file)

    rep_tmp = output_dir / ".report.json.tmp"
    rep_tmp.write_text(json.dumps(report_payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(rep_tmp, report_file)

    print(f"[SAVED] 已写入订阅文件：{sub_file}")
    print(f"[SAVED] 已写入测速报告：{report_file}")
    return report_payload


def start_scheduler_and_server(args: argparse.Namespace) -> None:
    """后台定时执行测速，同时通过内置 HTTP 服务托管输出目录。"""
    config_path = pathlib.Path(args.config)
    output_dir = pathlib.Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    def loop_worker() -> None:
        interval_sec = max(300, int(args.interval_minutes * 60))
        while True:
            try:
                run_check(
                    config_path=config_path,
                    output_dir=output_dir,
                    timeout=args.timeout,
                    workers=args.workers,
                    include_adult=args.include_adult,
                    dry_run=False,
                    insecure=args.insecure,
                )
            except Exception as exc:
                print(f"[ERROR] 定时测速异常: {exc}", file=sys.stderr)
            print(f"[INFO] 下次自动测速将在 {args.interval_minutes} 分钟后执行...")
            time.sleep(interval_sec)

    t = threading.Thread(target=loop_worker, daemon=True)
    t.start()

    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(output_dir))
    server = http.server.ThreadingHTTPServer(("0.0.0.0", args.port), handler)
    print(f"[HTTP] 订阅托管服务已启动：http://0.0.0.0:{args.port}/libretv-sources.json")
    print(f"[HTTP] 测速报告地址：http://0.0.0.0:{args.port}/report.json")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[INFO] 收到退出信号，服务已停止。")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="LibreTV 自建数据源并发测速、过滤与托管工具")
    parser.add_argument("--config", default="candidates.json", help="候选源配置文件路径（默认: candidates.json）")
    parser.add_argument("--output-dir", default="output", help="输出目录路径（默认: output）")
    parser.add_argument("--timeout", type=float, default=8.0, help="单源请求超时时间秒数（默认: 8.0）")
    parser.add_argument("--workers", type=int, default=10, help="并发测速线程数（默认: 10）")
    parser.add_argument("--include-adult", action="store_true", help="是否保留标记为 isAdult=true 的源（默认过滤）")
    parser.add_argument("--dry-run", action="store_true", help="仅测速并打印结果，不写入输出文件")
    parser.add_argument("--insecure", action="store_true", help="跳过 HTTPS 证书校验（仅排障时使用）")
    parser.add_argument("--serve", action="store_true", help="启动常驻定时测速与 HTTP 托管服务")
    parser.add_argument("--port", type=int, default=8000, help="HTTP 托管端口（默认: 8000，仅 --serve 模式有效）")
    parser.add_argument("--interval-minutes", type=int, default=360, help="定时测速间隔分钟数（默认: 360 即 6 小时）")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.serve:
        start_scheduler_and_server(args)
        return 0

    run_check(
        config_path=pathlib.Path(args.config),
        output_dir=pathlib.Path(args.output_dir),
        timeout=args.timeout,
        workers=args.workers,
        include_adult=args.include_adult,
        dry_run=args.dry_run,
        insecure=args.insecure,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
