#!/usr/bin/env python3
"""Adds new weeks to assets/usdm-huc10.js. The Drought Monitor doesn't publish HUC-10 figures, so they are computed
from its weekly map files. Run after tools/refresh_usdm.py, from the repository root:

    pip install numpy pillow pyshp pyproj
    python tools/refresh_usdm_huc10.py

Each area's figure is the share of its grid cells (about 450 m) in each category, over the part inside New Mexico.
"""
import base64, datetime, gzip, hashlib, io, json, os, re, sys, urllib.request, zipfile
import numpy as np, pyproj, shapefile
from PIL import Image, ImageDraw

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAPS = 'https://droughtmonitor.unl.edu/data/shapefiles_m/USDM_%s_M.zip'
COUNTIES = 'https://services3.arcgis.com/btGPJYeJkAc5Bpuh/ArcGIS/rest/services/Counties/FeatureServer/0/query?where=1%3D1&outFields=GEOID&outSR=4326&f=geojson&geometryPrecision=3'
X0, X1, Y0, Y1, CELL = -109.15, -102.85, 31.25, 37.10, 0.005
W, H = round((X1 - X0) / CELL), round((Y1 - Y0) / CELL)
COSLAT = np.cos(np.radians(Y1 - (np.arange(H) + .5) * CELL))[:, None] * np.ones((H, W))

def fetch(url):
    req = urllib.request.Request(url, headers={'User-Agent': 'drought-dashboard-refresh'})
    return urllib.request.urlopen(req, timeout=300).read()

def evenodd(rings):
    out = np.zeros((H, W), dtype=bool)
    for r in rings:
        a = np.asarray(r, dtype=float)
        if len(a) < 3:
            continue
        a = np.column_stack(((a[:, 0] - X0) / CELL - .5, (Y1 - a[:, 1]) / CELL - .5))
        if a[:, 0].max() < 0 or a[:, 0].min() >= W or a[:, 1].max() < 0 or a[:, 1].min() >= H:
            continue
        x0, x1 = max(int(a[:, 0].min()) - 1, 0), min(int(a[:, 0].max()) + 2, W)
        y0, y1 = max(int(a[:, 1].min()) - 1, 0), min(int(a[:, 1].max()) + 2, H)
        im = Image.new('1', (x1 - x0, y1 - y0))
        ImageDraw.Draw(im).polygon([(float(p[0] - x0), float(p[1] - y0)) for p in a], fill=1)
        out[y0:y1, x0:x1] ^= np.asarray(im, dtype=bool)
    return out

def rings_of(geom):
    polys = [geom['coordinates']] if geom['type'] == 'Polygon' else geom['coordinates']
    return [r for p in polys for r in p]

def week_grid(raw):
    z = zipfile.ZipFile(io.BytesIO(raw))
    stem = next(n[:-4] for n in z.namelist() if n.lower().endswith('.shp'))
    sf = shapefile.Reader(shp=io.BytesIO(z.read(stem + '.shp')), dbf=io.BytesIO(z.read(stem + '.dbf')))
    tr = None
    if stem + '.prj' in z.namelist():
        crs = pyproj.CRS.from_wkt(z.read(stem + '.prj').decode('latin1'))
        if crs.is_projected:
            tr = pyproj.Transformer.from_crs(crs, 4326, always_xy=True)
    fields = [f[0] for f in sf.fields[1:]]; col = next(i for i, k in enumerate(fields) if k.upper() == 'DM')
    cat = np.full((H, W), -1, dtype=np.int8)
    for rec, shp in zip(sf.records(), sf.shapes()):
        pts = np.asarray(shp.points)
        if tr is not None and len(pts):
            pts = np.column_stack(tr.transform(pts[:, 0], pts[:, 1]))
        idx = list(shp.parts) + [len(pts)]
        m = evenodd([pts[a:b] for a, b in zip(idx, idx[1:])])
        dm = int(rec[col]); cat[m & (cat < dm)] = dm
    return cat

def unpack(path, name):
    text = open(path, encoding='utf-8').read()
    return json.loads(gzip.decompress(base64.b64decode(re.search(name + r' = "([^"]*)"', text).group(1))))

def main():
    h10 = os.path.join(ROOT, 'assets', 'usdm-huc10.js')
    main_set = unpack(os.path.join(ROOT, 'assets', 'usdm-data.js'), 'USDM_B64')
    snap = unpack(h10, 'USDM_H10_B64')
    day = datetime.date.fromisoformat(snap['first'])
    new = [day + datetime.timedelta(7 * i) for i in range(snap['n'], main_set['n'])]
    if not new:
        print('Already up to date through', snap['last']); return
    nm = np.zeros((H, W), dtype=bool)
    for f in json.loads(fetch(COUNTIES))['features']:
        nm |= evenodd(rings_of(f['geometry']))
    labels = np.full((H, W), -1, dtype=np.int32); codes = sorted(snap['c'])
    where = {str(f['properties']['huc10']): f for f in json.load(open(os.path.join(ROOT, 'kriged', 'huc10.geojson')))['features']}
    # area numbers follow the geojson order so overlaps at shared edges resolve as they did in the original build
    order = [str(f['properties']['huc10']) for f in json.load(open(os.path.join(ROOT, 'kriged', 'huc10.geojson')))['features']]
    index = {}
    for code in order:
        m = evenodd(rings_of(where[code]['geometry'])) & nm
        i = len(index); index[code] = i; labels[m & (labels < 0)] = i
    ok = labels >= 0; lab = labels[ok]; wt = COSLAT[ok]; tot = np.bincount(lab, weights=wt, minlength=len(index))
    last = {c: [sum(col) for col in snap['c'][c]] for c in codes}
    for d in new:
        s = d.strftime('%Y%m%d'); print('week', s, flush=True)
        c = week_grid(fetch(MAPS % s))[ok]
        for k in range(5):
            vals = np.bincount(lab[c >= k], weights=wt[c >= k], minlength=len(index))
            for code in codes:
                i = index[code]; v = int(np.round(vals[i] / tot[i] * 1000))
                snap['c'][code][k].append(v - last[code][k]); last[code][k] = v
        snap['n'] += 1; snap['last'] = d.isoformat()
    b64 = base64.b64encode(gzip.compress(json.dumps(snap, separators=(',', ':')).encode(), 9, mtime=0)).decode()
    text = f'const USDM_H10_B64 = "{b64}";\n'
    open(h10, 'w', newline='\n').write(text)
    page = os.path.join(ROOT, 'index.html'); t = open(page, encoding='utf-8').read()
    t = re.sub(r'assets/usdm-huc10\.js\?v=\w+', 'assets/usdm-huc10.js?v=' + hashlib.sha256(text.encode()).hexdigest()[:10], t)
    open(page, 'w', encoding='utf-8', newline='\n').write(t)
    print('Done: data through', snap['last'])

if __name__ == '__main__':
    main()
