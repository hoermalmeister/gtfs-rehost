#!/usr/bin/env python3
"""Lika Line / AureaBus – checks the timetables against the stop coordinates in stops.txt.

1. Possibly swapped stops: two neighbouring stops X, Y where the order Y, X would
   make the route (straight-line distances) clearly shorter.  Detours (závleky) also
   show up here, so for each candidate the times are compared too: if the times fit
   the printed order (similar speed on all three legs), it is probably a detour.
2. Impossible times: straight-line speed between two stops above ~90 km/h
   (typo in the PDF, or a wrong coordinate).
3. Stops without coordinates / outside the region.

Swaps from fixes.json are applied first, so fixed places disappear from the list.
Usage: hr_pdf_check.py <feed>  -> Markdown report on stdout
"""
import collections
import csv
import glob
import math
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import build_hr_pdf as B  # noqa: E402

feed = sys.argv[1] if len(sys.argv) > 1 else "likaline"
S = {r["stop_id"]: r for r in csv.DictReader(open(os.path.join(feed, "stops.txt"), encoding="utf-8-sig"))}
smap = B.load_json(feed, "stops_map.json", {})
fixes = B.load_json(feed, "fixes.json", {})
BBOX = B.load_json(feed, "feed.json", {}).get("bbox", [-90, 90, -180, 180])  # lat_min, lat_max, lon_min, lon_max

if os.path.exists(os.path.join(feed, "stations.txt")):  # stops.txt are OSM platforms: use the stations
    sts = {r["stop_id"]: dict(r) for r in csv.DictReader(open(os.path.join(feed, "stations.txt"), encoding="utf-8-sig"))}
    for sid, r in sts.items():
        if sid in S:
            r["stop_lat"], r["stop_lon"] = S[sid]["stop_lat"], S[sid]["stop_lon"]
    S = sts
    try:
        import osm_platforms as OP
        P = OP.Platforms(feed, list(sts.values()), "")
        for sid, r in sts.items():
            g = P.group_of("", sid) or P.manual.get(sid)
            if not r.get("stop_lat") and g in P.gall:
                c = list(P.gall[g].values())
                r["stop_lat"] = str(sum(n["lat"] for n in c) / len(c))
                r["stop_lon"] = str(sum(n["lon"] for n in c) / len(c))
    except FileNotFoundError:
        pass

coord, bad = {}, []
for sid, r in S.items():
    try:
        la, lo = float(r["stop_lat"]), float(r["stop_lon"])
        if not (BBOX[0] < la < BBOX[1] and BBOX[2] < lo < BBOX[3]):
            raise ValueError
        coord[sid] = (la, lo)
    except ValueError:
        bad.append(sid)


def dist(a, b):
    (la1, lo1), (la2, lo2) = coord[a], coord[b]
    x = math.radians(lo2 - lo1) * math.cos(math.radians((la1 + la2) / 2))
    return 6371 * math.hypot(x, math.radians(la2 - la1))


def speed(km, sec):  # km/h with minute rounding tolerance
    return (km + 0.15) / ((max(sec, 0) + 30) / 3600)


def hm(s):
    return f"{s // 3600}:{s % 3600 // 60:02d}"


swaps, fast = collections.defaultdict(list), collections.defaultdict(list)
for f in sorted(glob.glob(os.path.join(feed, "timetables", "*.txt"))):
    line = os.path.basename(f)[:-4]
    tables = B.parse_timetable(open(f, encoding="utf-8").read())
    B.apply_swaps(tables, fixes.get("swap", {}).get(line, []), line)
    for t in tables:
        ids = [smap.get(f"{line}|{B.norm_name(n)}") or smap.get(B.norm_name(n)) for n, _ in t["stops"]]
        for k in range(len(t["days"])):
            seq = []
            for (n, cells), sid in zip(t["stops"], ids):
                v = B.cell_times(cells[k])
                if v and v != "a" and sid in coord:
                    seq.append((sid, n, v[0], v[1]))
            if len(seq) < 3:
                continue
            vs = sorted(speed(dist(a[0], b[0]), b[2] - a[3]) for a, b in zip(seq, seq[1:]))
            med = vs[len(vs) // 2]
            for a, b in zip(seq, seq[1:]):
                km = dist(a[0], b[0])
                if km / ((b[2] - a[3] + 60) / 3600) > 90:
                    fast[(line, t["title"], a[1], b[1], round(km, 1), (b[2] - a[3]) // 60)].append(k + 1)
            for i in range(len(seq) - 1):
                A = seq[i - 1] if i > 0 else None
                X, Y = seq[i], seq[i + 1]
                E = seq[i + 2] if i + 2 < len(seq) else None
                if X[0] == Y[0] or (A and A[0] in (X[0], Y[0])) or (E and E[0] in (X[0], Y[0])):
                    continue
                if A and E and A[0] == E[0]:
                    continue
                legs_o = [(A, X), (X, Y), (Y, E)]
                legs_s = [(A, Y), (Y, X), (X, E)]
                do = sum(dist(p[0], q[0]) for p, q in legs_o if p and q)
                ds = sum(dist(p[0], q[0]) for p, q in legs_s if p and q)
                if not (do - ds > 1.0 and ds < 0.8 * do):
                    continue
                times = [(A, X), (X, Y), (Y, E)]
                dts = [q[2] - p[3] if p and q else None for p, q in times]

                def fit(legs):
                    return sum(math.log(speed(dist(p[0], q[0]), dt) / med) ** 2
                               for (p, q), dt in zip(legs, dts) if p and q)
                verdict = "časy sedí na prohození" if fit(legs_s) < fit(legs_o) else "časy sedí na pořadí z PDF (spíš závlek)"
                ts = " ".join(hm(s[2]) if s else "–" for s in (A, X, Y, E))
                swaps[(line, t["title"], A[1] if A else "(začátek)", X[1], Y[1], E[1] if E else "(konec)")].append(
                    (k + 1, round(do, 1), round(ds, 1), verdict, ts))

print(f"# {os.path.basename(os.path.abspath(feed))} – kontrola pořadí zastávek a časů\n")
print("## Možná prohozené zastávky\n")
if not swaps:
    print("Nic.\n")
for (line, title, a, x, y, e), v in sorted(swaps.items(), key=lambda kv: kv[0][0].zfill(3)):
    k, do, ds, verdict, ts = v[0]
    print(f"- **{line}** {title}: {a} → **{x} ↔ {y}** → {e} — {do} km → {ds} km, časy {ts}; {verdict} "
          f"(sloupce {', '.join(str(c[0]) for c in v)})")
print("\n## Nemožné časy (vzdušnou čarou > 90 km/h)\n")
if not fast:
    print("Nic.\n")
for (line, title, a, b, km, mins), cols in sorted(fast.items(), key=lambda kv: kv[0][0].zfill(3)):
    print(f"- **{line}** {title}: {a} → {b}: {km} km za {mins} min (sloupce {', '.join(map(str, cols))})")
used = {smap.get(k) for k in smap}
nb = [s for s in bad if s in used]
print("\n## Zastávky bez platných souřadnic\n")
print(", ".join(nb) if nb else "Nic.")
