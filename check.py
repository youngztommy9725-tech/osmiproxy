#!/usr/bin/env python3
"""OSMI PROXY — Zero-Dependency High-Speed Local Proxy Checker (Python 3 asyncio).
Runs on Windows, macOS, Linux, VPS, and Android Termux without pip install.
Usage:
  python3 check.py --input proxies.txt --output live.txt --workers 500 --timeout 2.5 --mode tcp
  python3 check.py --url https://osmiproxy.vercel.app/feeds/http.txt --output live.txt --workers 400 --mode http
"""
import argparse
import asyncio
import pathlib
import re
import sys
import time
import urllib.request

IP_PORT_RE = re.compile(r'((?:\d{1,3}\.){3}\d{1,3}):(\d{2,5})')


async def check_one(sem: asyncio.Semaphore, proxy: str, timeout: float, mode: str, test_host: str):
    ip, port_s = proxy.split(':', 1)
    port = int(port_s)
    async with sem:
        t0 = time.perf_counter()
        writer = None
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection(ip, port), timeout=timeout)
            if mode == 'http':
                req = f'HEAD http://{test_host}/ HTTP/1.1\r\nHost: {test_host}\r\nConnection: close\r\n\r\n'.encode()
                writer.write(req)
                await asyncio.wait_for(writer.drain(), timeout=timeout)
                head = await asyncio.wait_for(reader.read(64), timeout=timeout)
                if not head.startswith(b'HTTP/'):
                    return None
            ms = int((time.perf_counter() - t0) * 1000)
            return proxy, ms
        except Exception:
            return None
        finally:
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass


async def run_checker(proxies, workers: int, timeout: float, mode: str, test_host: str):
    sem = asyncio.Semaphore(workers)
    total = len(proxies)
    done = 0
    live = []
    t_start = time.perf_counter()

    tasks = [asyncio.create_task(check_one(sem, p, timeout, mode, test_host)) for p in proxies]
    for fut in asyncio.as_completed(tasks):
        res = await fut
        done += 1
        if res is not None:
            live.append(res)
        if done % 500 == 0 or done == total:
            elapsed = max(0.01, time.perf_counter() - t_start)
            rate = int(done / elapsed)
            sys.stdout.write(f'\r[OSMI] {done}/{total} checked | {len(live)} live | {rate} p/s | {elapsed:.1f}s   ')
            sys.stdout.flush()
    print()
    live.sort(key=lambda x: x[1])
    return live


def load_proxies(path: str | None, url: str | None, limit: int):
    if url:
        req = urllib.request.Request(url, headers={'User-Agent': 'osmiproxy-checker/1.0'})
        raw = urllib.request.urlopen(req, timeout=20).read().decode('utf-8', 'ignore')
    else:
        raw = pathlib.Path(path).read_text(encoding='utf-8', errors='ignore')
    seen = set()
    out = []
    for line in raw.splitlines():
        m = IP_PORT_RE.search(line)
        if not m:
            continue
        p = f'{m.group(1)}:{m.group(2)}'
        if p not in seen:
            seen.add(p)
            out.append(p)
            if limit and len(out) >= limit:
                break
    return out


def main():
    ap = argparse.ArgumentParser(description='OSMI PROXY — Fast Async Local Checker')
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument('--input', '-i', help='Local proxy file (ip:port per line)')
    src.add_argument('--url', '-u', help='Remote feed URL (e.g. https://osmiproxy.vercel.app/feeds/http.txt)')
    ap.add_argument('--output', '-o', default='live.txt', help='Output file (default: live.txt)')
    ap.add_argument('--workers', '-w', type=int, default=400, help='Concurrency (default: 400; VPS: 1500+)')
    ap.add_argument('--timeout', '-t', type=float, default=2.5, help='Timeout seconds (default: 2.5)')
    ap.add_argument('--mode', '-m', choices=['tcp', 'http'], default='tcp', help='tcp (fastest) or http (strict)')
    ap.add_argument('--host', default='example.com', help='Target host for http mode (default: example.com)')
    ap.add_argument('--limit', type=int, default=0, help='Optional max proxies to test (0 = all)')
    args = ap.parse_args()

    proxies = load_proxies(args.input, args.url, args.limit)
    if not proxies:
        print('[ERR] No valid ip:port proxies found.', file=sys.stderr)
        sys.exit(1)

    print(f'[OSMI] Loaded {len(proxies):,} unique proxies | mode={args.mode} | workers={args.workers} | timeout={args.timeout}s')
    live = asyncio.run(run_checker(proxies, args.workers, args.timeout, args.mode, args.host))
    pathlib.Path(args.output).write_text('\n'.join(p for p, _ in live) + ('\n' if live else ''), encoding='utf-8')
    print(f'[OK] Saved {len(live):,} live proxies (sorted fastest first) -> {args.output}')


if __name__ == '__main__':
    main()
