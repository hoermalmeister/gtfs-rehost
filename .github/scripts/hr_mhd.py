#!/usr/bin/env python3
"""City buses of Požega (Slavonija Bus) inside the AureaBus feed.

The operator publishes only pictures: for every line the departure times from the terminus and
the list of streets / stops.  <feed>/mhd/pozega.json is a transcription of them; its stops are
OpenStreetMap nodes (a list = a pair of platforms, chosen by the side of the road for the
direction of the trip).  Times at the stops are not published: they are estimated from the road
travel time between the stops (OSRM, cached in distances.json; straight-line estimate until the
workflow fills it) and written with timepoint=0; only the departure from the terminus is exact.
"""
import hashlib
import json
import math
import os
import re
import unicodedata

import build_hr_pdf as B


def slug(s):
    s = unicodedata.normalize("NFKD", s.replace("đ", "d").replace("Đ", "D"))
    s = "".join(c for c in s if not unicodedata.combining(c))
    return re.sub(r'[^A-Z0-9]+', '_', s.upper()).strip('_')


def xy(lat, lon):
    return lon * math.cos(math.radians(45.33)) * 111320, lat * 110540


def load_nodes(feed, P):
    nodes = {}
    path = os.path.join(feed, "osm", "busstops.json")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for e in json.load(f):
                if e["type"] == "node":
                    nodes[e["id"]] = e
    if P is not None:
        for nid, n in P.nodes.items():
            nodes.setdefault(nid, n)
            if "_road" in n:
                nodes[nid]["_road"] = n["_road"]
    return nodes


def add(feed, P, stops, routes, trips, st, codes, compute, log, alerts):
    with open(os.path.join(feed, "mhd", "pozega.json"), encoding="utf-8") as f:
        M = json.load(f)
    nodes = load_nodes(feed, P)
    by_id = {s["stop_id"]: s for s in stops}
    sid_of = {}
    taken = set(by_id) | (set(P.sid.values()) if P else set())
    key_of = {}
    for key, v in M["stops"].items():
        for nid in (v if isinstance(v, list) else [v]):
            key_of.setdefault(nid, key)
    missing = sorted({key for key, v in M["stops"].items() for nid in (v if isinstance(v, list) else [v])
                      if nid not in nodes})
    if missing:
        alerts.append("MHD Požega: uzly zastávek nejsou v OSM (smazané?): " + ", ".join(missing))

    new_rows = []

    def stop_of(nid):
        if nid in sid_of:
            return sid_of[nid]
        n = nodes[nid]
        if P is not None and nid in P.sid:
            sid = P.sid[nid]
        else:
            sid = n.get("tags", {}).get("ref") or slug(n.get("tags", {}).get("name") or key_of[nid])
            if sid in taken:
                sid = f"{sid}_{nid}"
        taken.add(sid)
        sid_of[nid] = sid
        if sid not in by_id:
            row = {k: "" for k in stops[0]}
            row.update({"stop_id": sid, "stop_name": key_of.get(nid) or n["tags"].get("name", sid),
                        "stop_lat": f"{n['lat']:.7f}", "stop_lon": f"{n['lon']:.7f}", "zone_id": sid,
                        "location_type": "0", "parent_station": "",
                        "_group": "SB_" + slug(key_of.get(nid, sid)), "_gname": key_of.get(nid, sid)})
            new_rows.append(row)
            stops.append(row)
            by_id[sid] = row
        return sid

    def cands(key):
        v = M["stops"][key]
        return [x for x in (v if isinstance(v, list) else [v]) if x in nodes]

    def centre(cs):
        ps = [xy(nodes[c]["lat"], nodes[c]["lon"]) for c in cs]
        return sum(p[0] for p in ps) / len(ps), sum(p[1] for p in ps) / len(ps)

    def choose(keys, k):
        cs = cands(keys[k])
        if len(cs) <= 1:
            return cs[0] if cs else None
        c = centre(cs)
        p0 = centre(cands(keys[k - 1])) if k and cands(keys[k - 1]) else c
        p1 = centre(cands(keys[k + 1])) if k + 1 < len(keys) and cands(keys[k + 1]) else c
        vx, vy = p1[0] - p0[0], p1[1] - p0[1]
        if all("_road" in nodes[x] for x in cs):
            right = []
            for x in cs:
                r = nodes[x]["_road"]
                along = r["tx"] * vx + r["ty"] * vy
                if abs(along) >= 0.3 * math.hypot(vx, vy) and (r["off"] > 0) != (along > 0):
                    right.append(x)
            if len(right) == 1:
                return right[0]
        return min(cs, key=lambda x: vx * (xy(nodes[x]["lat"], nodes[x]["lon"])[1] - c[1]) -
                   vy * (xy(nodes[x]["lat"], nodes[x]["lon"])[0] - c[0]))

    agency = M["agency"]["agency_id"]
    seqs = []  # (route, dir, days, deps, [stop ids])
    for line in M["lines"]:
        routes.append({"route_id": line["id"], "agency_id": agency, "route_short_name": line.get("short", ""),
                       "route_long_name": line["name"], "route_type": "3",
                       "route_color": line.get("color", M.get("route_color", "")),
                       "route_text_color": line.get("text_color", M.get("route_text_color", "")),
                       "route_url": M["source"]})
        for t in line["trips"]:
            keys = t["stops"]
            ids = []
            for k in range(len(keys)):
                nid = choose(keys, k)
                if nid is not None:
                    ids.append(stop_of(nid))
            seqs.append((line["id"], t["dir"], t["days"], t["deps"], ids))

    group_stops(new_rows)

    if compute:  # road distances + travel times of the new segments
        tmp = [{"trip_id": f"mhd{i}", "stop_id": s, "stop_sequence": str(j)}
               for i, (_, _, _, _, ids) in enumerate(seqs) for j, s in enumerate(ids, 1)]
        B.compute_distances(feed, stops, tmp)
    dist = B.load_json(feed, "distances.json", {})
    tm = M.get("timing", {})
    factor, dwell, kmh = tm.get("factor", 1.3), tm.get("dwell_s", 20), tm.get("fallback_kmh", 22)
    estimated = 0

    detours = set()

    def seg(a, b):
        nonlocal estimated
        e = dist.get(B.seg_key(a, b))
        (ax, ay), (bx, by) = (xy(float(by_id[x]["stop_lat"]), float(by_id[x]["stop_lon"])) for x in (a, b))
        line = math.hypot(ax - bx, ay - by)
        if e and e.get("s"):
            if e["km"] * 1000 <= 2 * line + 500:
                return e["s"] * factor + dwell
            detours.add(f"{a}–{b} ({e['km']:.1f} km, vzdušně {line / 1000:.1f} km)")  # OSRM went round (turn ban, one-way)
        estimated += 1
        return line * 1.35 / (kmh / 3.6) + dwell

    name = {s["stop_id"]: s["stop_name"] for s in stops}
    n = 0
    for rid, d, days, deps, ids in seqs:
        svc = B.service_id(days, "")
        codes[svc] = (days, "")
        offs = [0.0]
        for a, b in zip(ids, ids[1:]):
            offs.append(offs[-1] + seg(a, b))
        for dep in deps:
            n += 1
            t0 = B.secs(dep)
            tid = f"{rid}-{d}-{n}"
            trips.append({"route_id": rid, "service_id": svc, "trip_id": tid, "direction_id": str(d),
                          "trip_headsign": name.get(ids[-1], ""), "_dep": t0})
            last = -1
            for k, (sid, o) in enumerate(zip(ids, offs), 1):
                t = max(last, t0 + int(round(o / 60.0)) * 60)
                last = t
                st.append({"trip_id": tid, "arrival_time": B.gtime(t), "departure_time": B.gtime(t),
                           "stop_id": sid, "stop_sequence": str(k), "timepoint": "1" if k == 1 else "0"})
    if detours:
        log("mhd: OSRM objížďka, použit odhad: " + "; ".join(sorted(detours)))
    log(f"mhd: {len(M['lines'])} lines, {n} trips, {len(sid_of)} stops"
        + (f", {estimated} segments with an estimated travel time" if estimated else ""))
    return M


def group_stops(rows):
    """one station for the platforms of one stop: same key, or < 60 m apart with the same street /
    place name (house numbers differ by direction: Jagodnjak 178 / Jagodnjak 184)"""
    def stem(name):
        return re.sub(r'[\s,]*(\(.*?\)|\d+[a-z]?)\s*$', '', re.sub(r'\(.*?\)', '', name)).strip(' ,')
    parent = {r["_group"]: r["_group"] for r in rows}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x
    for i, a in enumerate(rows):
        for b in rows[i + 1:]:
            if stem(a["_gname"]) and stem(a["_gname"]) == stem(b["_gname"]):
                (ax, ay), (bx, by) = (xy(float(r["stop_lat"]), float(r["stop_lon"])) for r in (a, b))
                if math.hypot(ax - bx, ay - by) < 60:
                    parent[find(a["_group"])] = find(b["_group"])
    names = {}
    for r in rows:
        names.setdefault(find(r["_group"]), set()).add(r["_gname"])
    for r in rows:
        g = find(r["_group"])
        r["_group"] = g
        ns = names[g]
        r["_gname"] = next(iter(ns)) if len(ns) == 1 else stem(sorted(ns)[0])


def fare(M):
    f = M["fare"]
    return {"price": f["price"], "name": f["name"], "agency_id": M["agency"]["agency_id"],
            "routes": [l["id"] for l in M["lines"]]}


def check_source(feed, log, alerts):
    """alert when the pictures on the operator's page change"""
    import requests
    with open(os.path.join(feed, "mhd", "pozega.json"), encoding="utf-8") as f:
        M = json.load(f)
    url = M["source"]
    try:
        r = requests.get(url, headers=B.UA, timeout=60)
        r.raise_for_status()
    except Exception as e:  # noqa: BLE001
        log(f"mhd: source page failed: {e}")
        return
    imgs = sorted(set(re.findall(r'https://slavonija-bus\.hr/wp-content/uploads/[^"\'\s)]+?\.(?:png|jpe?g)', r.text)))
    imgs = [u for u in imgs if not re.search(r'-\d+x\d+\.(png|jpe?g)$', u) and "logotip" not in u.lower()]
    path = os.path.join(feed, "mhd", "source_hash.json")
    old = B.load_json(feed, os.path.join("mhd", "source_hash.json"), None) if os.path.exists(path) else None
    if not imgs:
        # an error / bot-check page instead of the timetable page – keep the known hashes, no alert
        log("mhd: source page lists no timetable pictures, check skipped")
        return
    h, failed = {}, 0
    for u in imgs:
        try:
            r = requests.get(u, headers=B.UA, timeout=60)
            r.raise_for_status()
            h[u] = hashlib.sha256(r.content).hexdigest()[:16]
        except Exception:  # noqa: BLE001
            failed += 1
            if old and u in old:
                h[u] = old[u]  # not downloaded this time: not a change
    if failed:
        log(f"mhd: {failed} pictures could not be downloaded")
    if not old:
        old = None  # first run (or an empty file): nothing to compare with
    if old is not None and old != h:
        changed = sorted(set(old) ^ set(h) | {u for u in h if u in old and old[u] != h[u]})
        alerts.append("MHD Požega: na " + url + " se změnily jízdní řády (obrázky): " +
                      ", ".join(u.rsplit('/', 1)[-1] for u in changed) + " – zkontroluj aureabus/mhd/pozega.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(h, f, ensure_ascii=False, indent=1)
    log(f"mhd: source has {len(h)} pictures")
