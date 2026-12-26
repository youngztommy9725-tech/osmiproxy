#!/usr/bin/env python3
"""OSMI PROXY — Multi-Source Public Proxy Harvester (Zero external deps).
Fetches curated public proxy feeds concurrently, validates ip:port syntax,
deduplicates per protocol, and writes feeds/{http,socks4,socks5,all}.txt + stats.json.
"""
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import pathlib
import re
import urllib.request

TIMEOUT = 12
MAX_WORKERS = 32
IP_PORT_RE = re.compile(
    r'(?:^|[^\d.])((?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)):(\d{2,5})(?:[^\d]|$)'
)

SOURCES = {
    'http': [
        'https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/http/data.txt',
        'https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/https/data.txt',
        'https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt',
        'https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt',
        'https://raw.githubusercontent.com/monosans/proxy-list/main/proxies_anonymous/http.txt',
        'https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/http.txt',
        'https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/https.txt',
        'https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/http.txt',
        'https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/http_checked.txt',
        'https://raw.githubusercontent.com/mmpx12/proxy-list/master/http.txt',
        'https://raw.githubusercontent.com/mmpx12/proxy-list/master/https.txt',
        'https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/generated/http_proxies.txt',
        'https://raw.githubusercontent.com/clarketm/proxy-list/master/proxy-list-raw.txt',
        'https://raw.githubusercontent.com/roosterkid/openproxylist/main/HTTPS_RAW.txt',
        'https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/http.txt',
        'https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/https.txt',
        'https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/http.txt',
        'https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/https.txt',
        'https://raw.githubusercontent.com/officialputuid/KangProxy/KangProxy/http/http.txt',
        'https://raw.githubusercontent.com/officialputuid/KangProxy/KangProxy/https/https.txt',
        'https://raw.githubusercontent.com/prxchk/proxy-list/main/http.txt',
        'https://raw.githubusercontent.com/ALIILAPRO/Proxy/main/http.txt',
        'https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/http/global/http_checked.txt',
        'https://raw.githubusercontent.com/dpangestuw/Free-Proxy/main/http_proxies.txt',
        'https://raw.githubusercontent.com/zloi-user/hideip.me/main/http.txt',
        'https://raw.githubusercontent.com/zloi-user/hideip.me/main/https.txt',
        'https://raw.githubusercontent.com/Anonym0usWork1221/Free-Proxies/main/proxy_files/http_proxies.txt',
        'https://raw.githubusercontent.com/Anonym0usWork1221/Free-Proxies/main/proxy_files/https_proxies.txt',
        'https://raw.githubusercontent.com/TuanMinPay/live-proxy/master/http.txt',
        'https://raw.githubusercontent.com/im-razvan/proxy_list/main/http.txt',
        'https://raw.githubusercontent.com/saisuiu/Lionkings-Http-Proxys-Proxies/main/free.txt',
        'https://raw.githubusercontent.com/saisuiu/Lionkings-Http-Proxys-Proxies/main/cnfree.txt',
        'https://raw.githubusercontent.com/yemixzy/proxy-list/main/proxies/http.txt',
        'https://raw.githubusercontent.com/yemixzy/proxy-list/main/proxies/unchecked.txt',
        'https://raw.githubusercontent.com/casals-ar/proxy-list/main/http',
        'https://raw.githubusercontent.com/casals-ar/proxy-list/main/https',
        'https://raw.githubusercontent.com/zevtyardt/proxy-list/main/http.txt',
        'https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies/http.txt',
        'https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies_anonymous/http.txt',
        'https://raw.githubusercontent.com/gfpcom/free-proxy-list/main/list/http.txt',
        'https://raw.githubusercontent.com/gfpcom/free-proxy-list/main/list/https.txt',
        'https://raw.githubusercontent.com/handeveloper1/Proxy/main/Proxies-Ercin/http.txt',
        'https://raw.githubusercontent.com/handeveloper1/Proxy/main/Proxies-Ercin/https.txt',
        'https://raw.githubusercontent.com/hendrikbgr/Free-Proxy-Repo/master/proxy_list.txt',
        'https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-http.txt',
        'https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-https.txt',
        'https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/http.txt',
        'https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/https.txt',
        'https://raw.githubusercontent.com/almroot/proxylist/master/list.txt',
        'https://raw.githubusercontent.com/aslisk/proxyhttps/main/https.txt',
        'https://raw.githubusercontent.com/B4RC0DE-TM/proxy-list/main/HTTP.txt',
        'https://raw.githubusercontent.com/HyperBeats/proxy-list/main/http.txt',
        'https://raw.githubusercontent.com/HyperBeats/proxy-list/main/https.txt',
        'https://raw.githubusercontent.com/mertguvencli/http-proxy-list/main/proxy-list/data.txt',
        'https://raw.githubusercontent.com/RX4096/proxy-list/main/online/http.txt',
        'https://raw.githubusercontent.com/RX4096/proxy-list/main/online/https.txt',
        'https://raw.githubusercontent.com/UptimerBot/proxy-list/main/proxies/http.txt',
        'https://raw.githubusercontent.com/komutan234/Proxy-List-Free/main/proxies/http.txt',
        'https://raw.githubusercontent.com/ProxyScraper/ProxyScraper/main/http.txt',
        'https://raw.githubusercontent.com/Tsprnay/Proxy-lists/master/proxies/http.txt',
        'https://raw.githubusercontent.com/Tsprnay/Proxy-lists/master/proxies/https.txt',
        'https://raw.githubusercontent.com/Vann-Dev/proxy-list/main/proxies/http.txt',
        'https://raw.githubusercontent.com/Vann-Dev/proxy-list/main/proxies/https.txt',
        'https://raw.githubusercontent.com/berkay-digital/Proxy-Scraper/main/proxies.txt',
        'https://raw.githubusercontent.com/fyvri/fresh-proxy-list/archive/storage/classic/http.txt',
        'https://raw.githubusercontent.com/fyvri/fresh-proxy-list/archive/storage/classic/https.txt',
        'https://raw.githubusercontent.com/igordsm/proxy-list/main/proxies/http.txt',
        'https://raw.githubusercontent.com/obcbO/getproxy/master/file/http.txt',
        'https://raw.githubusercontent.com/obcbO/getproxy/master/file/https.txt',
        'https://raw.githubusercontent.com/themiralay/Proxy-List-World/master/data.txt',
        'https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=10000&country=all&ssl=all&anonymity=all',
        'https://api.openproxylist.xyz/http.txt',
        'https://www.proxy-list.download/api/v1/get?type=http',
        'https://www.proxy-list.download/api/v1/get?type=https',
        'https://raw.githubusercontent.com/mishakorzik/Free-Proxy/main/proxy.txt',
        'https://raw.githubusercontent.com/j0rd1s3rr4n0/api/main/proxy/http.txt',
        'https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/protocols/http/data.txt',
        'https://raw.githubusercontent.com/ObcbO/getproxy/master/file/http.txt',
        'https://raw.githubusercontent.com/ObcbO/getproxy/master/file/https.txt',
        'https://proxyspace.pro/http.txt',
        'https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/http.txt',
        'https://raw.githubusercontent.com/Skiddle-ID/proxylist/main/proxies.txt',
        'https://raw.githubusercontent.com/elliottophellia/proxylist/master/results/http/global/http_checked.txt',
        'https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/proxies.txt',
        'https://api.proxyscrape.com/v3/free-proxy-list/get?request=displayproxies&protocol=http&proxy_format=ipport&format=text&timeout=20000',
        'https://raw.githubusercontent.com/HumayunShariarHimu/Proxy/main/Anonymous_HTTP_One.md',
        'https://raw.githubusercontent.com/miyukii-chan/proxy-list/master/proxies/http.txt',
    ],
    'socks4': [
        'https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/socks4/data.txt',
        'https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks4.txt',
        'https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks4.txt',
        'https://raw.githubusercontent.com/monosans/proxy-list/main/proxies_anonymous/socks4.txt',
        'https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/socks4.txt',
        'https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/socks4.txt',
        'https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/socks4_checked.txt',
        'https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks4.txt',
        'https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/generated/socks4_proxies.txt',
        'https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS4_RAW.txt',
        'https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/socks4.txt',
        'https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/socks4.txt',
        'https://raw.githubusercontent.com/officialputuid/KangProxy/KangProxy/socks4/socks4.txt',
        'https://raw.githubusercontent.com/prxchk/proxy-list/main/socks4.txt',
        'https://raw.githubusercontent.com/ALIILAPRO/Proxy/main/socks4.txt',
        'https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/socks4/global/socks4_checked.txt',
        'https://raw.githubusercontent.com/dpangestuw/Free-Proxy/main/socks4_proxies.txt',
        'https://raw.githubusercontent.com/zloi-user/hideip.me/main/socks4.txt',
        'https://raw.githubusercontent.com/Anonym0usWork1221/Free-Proxies/main/proxy_files/socks4_proxies.txt',
        'https://raw.githubusercontent.com/TuanMinPay/live-proxy/master/socks4.txt',
        'https://raw.githubusercontent.com/yemixzy/proxy-list/main/proxies/socks4.txt',
        'https://raw.githubusercontent.com/casals-ar/proxy-list/main/socks4',
        'https://raw.githubusercontent.com/zevtyardt/proxy-list/main/socks4.txt',
        'https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies/socks4.txt',
        'https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies_anonymous/socks4.txt',
        'https://raw.githubusercontent.com/gfpcom/free-proxy-list/main/list/socks4.txt',
        'https://raw.githubusercontent.com/handeveloper1/Proxy/main/Proxies-Ercin/socks4.txt',
        'https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-socks4.txt',
        'https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/socks4.txt',
        'https://raw.githubusercontent.com/HyperBeats/proxy-list/main/socks4.txt',
        'https://raw.githubusercontent.com/UptimerBot/proxy-list/main/proxies/socks4.txt',
        'https://raw.githubusercontent.com/komutan234/Proxy-List-Free/main/proxies/socks4.txt',
        'https://raw.githubusercontent.com/ProxyScraper/ProxyScraper/main/socks4.txt',
        'https://raw.githubusercontent.com/Tsprnay/Proxy-lists/master/proxies/socks4.txt',
        'https://raw.githubusercontent.com/Vann-Dev/proxy-list/main/proxies/socks4.txt',
        'https://raw.githubusercontent.com/fyvri/fresh-proxy-list/archive/storage/classic/socks4.txt',
        'https://raw.githubusercontent.com/obcbO/getproxy/master/file/socks4.txt',
        'https://api.proxyscrape.com/v2/?request=displayproxies&protocol=socks4&timeout=10000&country=all',
        'https://api.openproxylist.xyz/socks4.txt',
        'https://www.proxy-list.download/api/v1/get?type=socks4',
        'https://raw.githubusercontent.com/ObcbO/getproxy/master/file/socks4.txt',
        'https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks4.txt',
    ],
    'socks5': [
        'https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/socks5/data.txt',
        'https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks5.txt',
        'https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/socks5.txt',
        'https://raw.githubusercontent.com/monosans/proxy-list/main/proxies_anonymous/socks5.txt',
        'https://raw.githubusercontent.com/vakhov/fresh-proxy-list/master/socks5.txt',
        'https://raw.githubusercontent.com/hookzof/socks5_list/master/proxy.txt',
        'https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/socks5.txt',
        'https://raw.githubusercontent.com/MuRongPIG/Proxy-Master/main/socks5_checked.txt',
        'https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks5.txt',
        'https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/generated/socks5_proxies.txt',
        'https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS5_RAW.txt',
        'https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/socks5.txt',
        'https://raw.githubusercontent.com/ErcinDedeoglu/proxies/main/proxies/socks5.txt',
        'https://raw.githubusercontent.com/officialputuid/KangProxy/KangProxy/socks5/socks5.txt',
        'https://raw.githubusercontent.com/prxchk/proxy-list/main/socks5.txt',
        'https://raw.githubusercontent.com/ALIILAPRO/Proxy/main/socks5.txt',
        'https://raw.githubusercontent.com/elliottophellia/yakumo/master/results/socks5/global/socks5_checked.txt',
        'https://raw.githubusercontent.com/dpangestuw/Free-Proxy/main/socks5_proxies.txt',
        'https://raw.githubusercontent.com/zloi-user/hideip.me/main/socks5.txt',
        'https://raw.githubusercontent.com/Anonym0usWork1221/Free-Proxies/main/proxy_files/socks5_proxies.txt',
        'https://raw.githubusercontent.com/TuanMinPay/live-proxy/master/socks5.txt',
        'https://raw.githubusercontent.com/yemixzy/proxy-list/main/proxies/socks5.txt',
        'https://raw.githubusercontent.com/casals-ar/proxy-list/main/socks5',
        'https://raw.githubusercontent.com/zevtyardt/proxy-list/main/socks5.txt',
        'https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies/socks5.txt',
        'https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies_anonymous/socks5.txt',
        'https://raw.githubusercontent.com/gfpcom/free-proxy-list/main/list/socks5.txt',
        'https://raw.githubusercontent.com/handeveloper1/Proxy/main/Proxies-Ercin/socks5.txt',
        'https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-socks5.txt',
        'https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/socks5.txt',
        'https://raw.githubusercontent.com/HyperBeats/proxy-list/main/socks5.txt',
        'https://raw.githubusercontent.com/UptimerBot/proxy-list/main/proxies/socks5.txt',
        'https://raw.githubusercontent.com/komutan234/Proxy-List-Free/main/proxies/socks5.txt',
        'https://raw.githubusercontent.com/ProxyScraper/ProxyScraper/main/socks5.txt',
        'https://raw.githubusercontent.com/Tsprnay/Proxy-lists/master/proxies/socks5.txt',
        'https://raw.githubusercontent.com/Vann-Dev/proxy-list/main/proxies/socks5.txt',
        'https://raw.githubusercontent.com/fyvri/fresh-proxy-list/archive/storage/classic/socks5.txt',
        'https://raw.githubusercontent.com/obcbO/getproxy/master/file/socks5.txt',
        'https://api.proxyscrape.com/v2/?request=displayproxies&protocol=socks5&timeout=10000&country=all',
        'https://api.openproxylist.xyz/socks5.txt',
        'https://www.proxy-list.download/api/v1/get?type=socks5',
        'https://raw.githubusercontent.com/ObcbO/getproxy/master/file/socks5.txt',
        'https://raw.githubusercontent.com/TheSpeedX/SOCKS-List/master/socks5.txt',
    ],
}


def fetch_source(proto: str, url: str):
    req = urllib.request.Request(url, headers={'User-Agent': 'osmiproxy-harvester/1.0'})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            if resp.status != 200:
                return proto, url, False, set()
            raw = resp.read(8_000_000).decode('utf-8', 'ignore')
    except Exception:
        return proto, url, False, set()

    found = set()
    for line in raw.splitlines():
        m = IP_PORT_RE.search(line)
        if not m:
            continue
        ip, port_s = m.group(1), m.group(2)
        port = int(port_s)
        if 1 <= port <= 65535 and not ip.startswith(('0.', '127.', '10.', '192.168.', '169.254.')):
            found.add(f'{ip}:{port}')
    return proto, url, len(found) > 0, found


def main():
    out_dir = pathlib.Path(__file__).resolve().parent / 'feeds'
    out_dir.mkdir(parents=True, exist_ok=True)

    buckets = {'http': set(), 'socks4': set(), 'socks5': set()}
    online_count = 0
    total_sources = sum(len(v) for v in SOURCES.values())

    tasks = [(proto, url) for proto, urls in SOURCES.items() for url in urls]
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = [ex.submit(fetch_source, p, u) for p, u in tasks]
        for fut in as_completed(futs):
            proto, _url, ok, items = fut.result()
            if ok:
                online_count += 1
                buckets[proto].update(items)

    all_set = set()
    counts = {}
    for proto, items in buckets.items():
        sorted_items = sorted(items)
        counts[proto] = len(sorted_items)
        all_set.update(sorted_items)
        (out_dir / f'{proto}.txt').write_text('\n'.join(sorted_items) + ('\n' if sorted_items else ''), encoding='utf-8')

    sorted_all = sorted(all_set)
    (out_dir / 'all.txt').write_text('\n'.join(sorted_all) + ('\n' if sorted_all else ''), encoding='utf-8')

    stats = {
        'updated_at': datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'sources_checked': total_sources,
        'sources_online': online_count,
        'counts': {
            'http': counts['http'],
            'socks4': counts['socks4'],
            'socks5': counts['socks5'],
            'all_unique': len(sorted_all),
        },
    }
    (out_dir / 'stats.json').write_text(json.dumps(stats, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(stats))


if __name__ == '__main__':
    main()
