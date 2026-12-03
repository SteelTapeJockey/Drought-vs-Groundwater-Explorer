#!/usr/bin/env python3
"""Updates assets/stations.js, the stored list of precipitation stations, from RCC-ACIS. Run from the repository root:

    python tools/refresh_stations.py

Storing the list lets the stations draw as soon as the page opens. Each station's own record is still read live.
"""
import base64, gzip, hashlib, json, os, re, urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
body = json.dumps({'bbox': '-109.5,30.9,-102.5,37.4', 'meta': 'name,sids,ll,elev,valid_daterange', 'elems': 'pcpn'}).encode()
req = urllib.request.Request('https://data.rcc-acis.org/StnMeta', data=body, headers={'Content-Type': 'application/json', 'User-Agent': 'drought-dashboard-refresh'})
meta = json.load(urllib.request.urlopen(req, timeout=120))['meta']
keep = [{k: s[k] for k in ('name', 'sids', 'll', 'elev', 'valid_daterange') if k in s} for s in meta if s.get('ll') and s.get('sids')]
if len(keep) < 1000:
    raise SystemExit(f'Only {len(keep)} stations came back, so nothing was written.')
b64 = base64.b64encode(gzip.compress(json.dumps(keep, separators=(',', ':')).encode(), 9, mtime=0)).decode()
text = f'const STATIONS_B64 = "{b64}";\n'
open(os.path.join(ROOT, 'assets', 'stations.js'), 'w', newline='\n').write(text)
page = os.path.join(ROOT, 'index.html'); t = open(page, encoding='utf-8').read()
t = re.sub(r'assets/stations\.js\?v=\w+', 'assets/stations.js?v=' + hashlib.sha256(text.encode()).hexdigest()[:10], t)
open(page, 'w', encoding='utf-8', newline='\n').write(t)
print(len(keep), 'stations written')
