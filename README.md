# OSMI PROXY

Auto-harvested public proxy feeds (refreshed every 30 min via GitHub Actions) + 100% offline bulk proxy formatter/deduper + zero-dependency Python `asyncio` local checker.

- Live Console: https://osmiproxy.vercel.app
- Raw Feeds:
  - `feeds/http.txt`
  - `feeds/socks4.txt`
  - `feeds/socks5.txt`
  - `feeds/all.txt`
  - `feeds/stats.json`
- Local High-Speed Checker: `check.py` (Python 3 stdlib only)

## Quick Local Live Check

```sh
curl -fsSL https://osmiproxy.vercel.app/check.py -o check.py
python3 check.py --url https://osmiproxy.vercel.app/feeds/http.txt --output live.txt --workers 400 --timeout 2.5 --mode tcp
```

## License
MIT
