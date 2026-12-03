#!/usr/bin/env python3
"""Refreshes assets/usdm-data.js with the latest U.S. Drought Monitor statistics. Run from the repository root:

    python tools/refresh_usdm.py

Takes about 10 minutes (33 counties at once, one request per HUC-8, then the state). The Drought Monitor's service
does not allow web pages to call it, which is why these figures are stored in the site.
"""
import base64, datetime, gzip, json, os, re, sys, hashlib, time, urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
API = 'https://usdmdataservices.unl.edu/api/'
KEYS = ('d0', 'd1', 'd2', 'd3', 'd4')

def get(url):
    for attempt in range(5):
        try:
            req = urllib.request.Request(url, headers={'Accept': 'application/json', 'User-Agent': 'drought-dashboard-refresh'})
            return json.load(urllib.request.urlopen(req, timeout=180))
        except Exception as e:
            print('  retrying:', e, file=sys.stderr); time.sleep(5 * (attempt + 1))
    raise SystemExit('Could not read ' + url)

def main():
    end = datetime.date.today(); span = f'startdate=1/1/2000&enddate={end.month}/{end.day}/{end.year}&statisticsType=1'
    stat = 'GetDroughtSeverityStatisticsByAreaPercent'
    share = json.load(open(os.path.join(ROOT, 'tools', 'huc_nm_share.json')))
    series = {}
    def add(code, rows):
        series.setdefault(code, {}).update({r['mapDate'][:10]: [round(r[k] * 10) for k in KEYS] for r in rows})
    print('counties'); [add(r['fips'], [r]) for r in get(f'{API}CountyStatistics/{stat}?aoi=NM&{span}')]
    for i, code in enumerate(sorted(share), 1):
        print(f'HUC-8 {i}/{len(share)} {code}', flush=True)
        add(code, get(f'{API}HUCStatistics/{stat}?aoi={code}&hucLevel=8&{span}'))
    print('state'); add('NM', get(f'{API}StateStatistics/{stat}?aoi=35&{span}'))
    dates = sorted(series['NM'])
    bad = [c for c, v in series.items() if sorted(v) != dates]
    if bad or len(series) != 33 + len(share) + 1: raise SystemExit(f'Incomplete download, nothing written: {bad[:5]} ({len(series)} areas)')
    snap = {'first': dates[0], 'last': dates[-1], 'n': len(dates), 'share': share, 'c': {}}
    for code, v in sorted(series.items()):
        cols = list(zip(*[v[d] for d in dates]))
        snap['c'][code] = [[c[0]] + [b - a for a, b in zip(c, c[1:])] for c in cols]
    b64 = base64.b64encode(gzip.compress(json.dumps(snap, separators=(',', ':')).encode(), 9, mtime=0)).decode()
    text = f'const USDM_B64 = "{b64}";\n'
    open(os.path.join(ROOT, 'assets', 'usdm-data.js'), 'w', newline='\n').write(text)
    index = os.path.join(ROOT, 'index.html'); page = open(index, encoding='utf-8').read()
    page = re.sub(r'assets/usdm-data\.js\?v=\w+', 'assets/usdm-data.js?v=' + hashlib.sha256(text.encode()).hexdigest()[:10], page)
    open(index, 'w', encoding='utf-8', newline='\n').write(page)
    print('Done: data through', dates[-1])

if __name__ == '__main__':
    main()
