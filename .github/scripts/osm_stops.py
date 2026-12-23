#!/usr/bin/env python3
"""Stops of a feed <-> OpenStreetMap.

export <feed>   JOSM file for uploading the stops and route relations to OSM:
                - a GTFS stop with an existing OSM bus stop (highway=bus_stop or
                  public_transport=platform) within 50 m reuses that node and only
                  gets the missing tags (network, ref, name, ...)
                - other stops become new nodes
                - one route relation (PTv2, stops only, ways to be added in JOSM) per
                  timetable table (= direction / variant) and a route_master per line
                Writes <feed>/osm/<feed>_josm.osm and <feed>/osm/report.md.
                Route relations get colour=#<route color> from lines.json; relations
                already in OSM (network + ref) only get a missing/changed colour.
dump <feed>     all nodes and relations with network=<osm_network> (with members) to
                <feed>/osm/osm_dump.json, for matching stops created in OSM by hand.
sync <feed>     stop coordinates from OSM: nodes with network=<osm_network> and
                ref=<stop_id> move the stop in stops.txt (so a stop is corrected in OSM).

Settings in <feed>/feed.json: "osm_network" (e.g. "hr:Likaline"), "bbox".
"""
import csv
import io
import json
import math
import os
import re
import sys
import xml.sax.saxutils as su

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import build_hr_pdf as B  # noqa: E402

OVERPASS = ["https://overpass-api.de/api/interpreter", "https://overpass.private.coffee/api/interpreter",
            "https://maps.mail.ru/osm/tools/overpass/api/interpreter", "https://overpass.kumi.systems/api/interpreter"]
MATCH_M = 50
UA = {"User-Agent": "gtfs-rehost (+https://github.com/hoermalmeister/gtfs-rehost)"}


def dist_m(a, b):
    x = math.radians(b[1] - a[1]) * math.cos(math.radians((a[0] + b[0]) / 2))
    return 6371000 * math.hypot(x, math.radians(b[0] - a[0]))


def overpass(query):
    import time
    import requests
    import datetime
    last, stale = None, None
    for attempt in range(4):  # Overpass servers are often busy: retry with a pause
        for url in OVERPASS:
            try:
                r = requests.post(url, data={"data": query}, headers=UA, timeout=300)
                r.raise_for_status()
                try:
                    data = r.json()
                except ValueError:
                    raise RuntimeError(f"not JSON: {r.text[:300]!r}")
                # some mirrors lag behind by weeks or months: take them only when nothing else works
                ts = data.get("osm3s", {}).get("timestamp_osm_base", "")
                age = (datetime.datetime.now(datetime.timezone.utc) -
                       datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))) if ts else None
                if age is not None and age > datetime.timedelta(hours=6):
                    print(f"overpass {url}: data from {ts}, too old", flush=True)
                    if stale is None or ts > stale[0]:
                        stale = (ts, data)
                    continue
                return data
            except Exception as e:  # noqa: BLE001
                last = e
                print(f"overpass {url}: {e}", flush=True)
        time.sleep(30 * (attempt + 1))
    if stale:
        print(f"overpass: only old data ({stale[0]}) available", flush=True)
        return stale[1]
    raise SystemExit(f"Overpass failed: {last}")


def load_stops(feed):
    with open(os.path.join(feed, "stops.txt"), encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    return rows


def bbox_of(stops, pad=0.01):
    la = [float(s["stop_lat"]) for s in stops if s.get("stop_lat")]
    lo = [float(s["stop_lon"]) for s in stops if s.get("stop_lon")]
    return min(la) - pad, min(lo) - pad, max(la) + pad, max(lo) + pad


def has_network(tags, net):
    return net in [x.strip() for x in tags.get("network", "").split(";")]


def norm(s):
    s = s.lower()
    for a, b in (("č", "c"), ("ć", "c"), ("š", "s"), ("ž", "z"), ("đ", "d")):
        s = s.replace(a, b)
    return re.sub(r'[^a-z0-9]', '', s)


# ------------------------------------------------------------------ export

def export(feed):
    cfg = B.load_json(feed, "feed.json")
    if cfg.get("osm_platforms"):
        # the stops are maintained in OSM now; a new export would create them a second time
        print(f"export: {feed} takes its stops from OSM (osm_platforms) – nothing to export, use dump/dedup")
        return
    B.CFG.update(cfg)
    net = cfg["osm_network"]
    lines = B.load_json(feed, "lines.json")
    smap = B.load_json(feed, "stops_map.json", {})
    fixes = B.load_json(feed, "fixes.json", {})
    served = set()  # only stops served by a line go to OSM
    for line in lines:
        with open(os.path.join(feed, "timetables", f"{line}.txt"), encoding="utf-8") as f:
            for t in B.parse_timetable(f.read()):
                for n_, cells in t["stops"]:
                    if any(B.cell_times(c) for c in cells):
                        served.add(smap.get(f"{line}|{B.norm_name(n_)}") or smap.get(B.norm_name(n_)))
    all_stops = load_stops(feed)
    unserved = sorted(s["stop_id"] for s in all_stops if s["stop_id"] not in served)
    stops = [s for s in all_stops if s.get("stop_lat") and s.get("stop_lon") and s["stop_id"] in served]
    s_, w_, n_, e_ = bbox_of(stops)
    bb = f"{s_:.4f},{w_:.4f},{n_:.4f},{e_:.4f}"
    data = overpass(f"""[out:json][timeout:240];
(
  node["highway"="bus_stop"]({bb});
  node["public_transport"="platform"]({bb});
  node["network"~"{re.escape(net)}"]({bb});
);
out meta;
relation["network"~"{re.escape(net)}"]({bb})->.r;
(.r; rel(br.r)["network"~"{re.escape(net)}"];);
out meta;""")
    osm_nodes = {el["id"]: el for el in data["elements"] if el["type"] == "node"}
    osm_rels = [el for el in data["elements"] if el["type"] == "relation"]
    cands = [n for n in osm_nodes.values()
             if n.get("tags", {}).get("highway") == "bus_stop"
             or (n.get("tags", {}).get("public_transport") == "platform"
                 and n["tags"].get("railway") != "platform" and n["tags"].get("tram") != "yes")
             or has_network(n.get("tags", {}), net)]

    # 1) nodes already tagged with our network + ref (re-run of the export)
    match, used = {}, set()
    for s in stops:
        for n in cands:
            t = n.get("tags", {})
            if has_network(t, net) and t.get("ref") == s["stop_id"] and n["id"] not in used:
                match[s["stop_id"]] = n
                used.add(n["id"])
                break
    # 2) nearest bus stop within 50 m, one-to-one, closest pairs first
    pairs = []
    for s in stops:
        if s["stop_id"] in match:
            continue
        p = (float(s["stop_lat"]), float(s["stop_lon"]))
        for n in cands:
            if n["id"] in used:
                continue
            d = dist_m(p, (n["lat"], n["lon"]))
            if d <= MATCH_M:
                # same name breaks ties
                bonus = -15 if norm(n.get("tags", {}).get("name", "")) == norm(s["stop_name"]) else 0
                pairs.append((d + bonus, d, s["stop_id"], n["id"]))
    for _, d, sid, nid in sorted(pairs):
        if sid in match or nid in used:
            continue
        match[sid] = osm_nodes[nid]
        used.add(nid)

    report = [f"# {cfg.get('name', feed)} – zastávky do OSM\n",
              f"Overpass: {len(cands)} existujících zastávek v okolí, {len(osm_rels)} relací se sítí `{net}`.\n"]
    conflicts, out_nodes, node_id = [], [], {}
    new_id = -1
    for s in sorted(stops, key=lambda s: s["stop_id"]):
        sid = s["stop_id"]
        want = {"highway": "bus_stop", "public_transport": "platform", "bus": "yes",
                "name": s["stop_name"], "ref": sid, "network": net}
        if sid in match:
            n = match[sid]
            tags = dict(n.get("tags", {}))
            changed = False
            for k, v in want.items():
                old = tags.get(k)
                if old is None:
                    tags[k] = v
                    changed = True
                elif k == "network" and not has_network(tags, net):
                    tags[k] = old + ";" + net
                    changed = True
                elif k in ("name", "ref") and old != v:
                    conflicts.append((sid, n["id"], k, old, v))
            d = dist_m((float(s["stop_lat"]), float(s["stop_lon"])), (n["lat"], n["lon"]))
            node_id[sid] = n["id"]
            out_nodes.append({"id": n["id"], "version": n["version"], "lat": n["lat"], "lon": n["lon"],
                              "tags": tags, "modify": changed, "dist": d, "sid": sid})
        else:
            node_id[sid] = new_id
            out_nodes.append({"id": new_id, "lat": float(s["stop_lat"]), "lon": float(s["stop_lon"]),
                              "tags": want, "modify": True, "dist": None, "sid": sid})
            new_id -= 1

    # route relations: one per timetable table, route_master per line
    rels = []
    existing_refs = {r.get("tags", {}).get("ref") for r in osm_rels}

    def colour(info):
        c = info.get("color") or cfg.get("route_color")
        return {"colour": "#" + c.upper()} if c else {}
    recoloured = []
    for r in osm_rels:  # relations already uploaded: only the colour tag
        t = dict(r.get("tags", {}))
        info = lines.get(t.get("ref"))
        if info is None or t.get("type") not in ("route", "route_master") or not colour(info):
            continue
        if t.get("colour", "").upper() != colour(info)["colour"]:
            t.update(colour(info))
            rels.append({"id": r["id"], "version": r["version"], "tags": t,
                         "members": [(m["type"], m["ref"], m.get("role", "")) for m in r.get("members", [])]})
            recoloured.append(f"{t.get('ref')} ({r['id']})")
    name = {s["stop_id"]: s["stop_name"] for s in stops}
    missing_coord = set()
    for line, info in lines.items():
        if line in existing_refs:
            report.append(f"- linka {line}: v OSM už relace se sítí `{net}` je, nevytvářím")
            continue
        with open(os.path.join(feed, "timetables", f"{line}.txt"), encoding="utf-8") as f:
            tables = B.parse_timetable(f.read())
        B.apply_swaps(tables, fixes.get("swap", {}).get(line, []), line)
        routes, seen = [], set()
        for t in tables:
            ids = []
            for n_, cells in t["stops"]:
                if not any(B.cell_times(c) for c in cells):
                    continue  # row without any stop in this table
                sid = smap.get(f"{line}|{B.norm_name(n_)}") or smap.get(B.norm_name(n_))
                if sid not in node_id:
                    missing_coord.add(sid)
                    continue
                if not ids or ids[-1] != sid:
                    ids.append(sid)
            if len(ids) < 2 or tuple(ids) in seen:
                continue
            seen.add(tuple(ids))
            frm, to = name.get(ids[0], ids[0]), name.get(ids[-1], ids[-1])
            rid = new_id
            new_id -= 1
            rels.append({"id": rid, "members": [("node", node_id[x], "platform") for x in ids],
                         "tags": {"type": "route", "route": "bus", "public_transport:version": "2",
                                  "ref": line, "network": net, "name": f"Bus {line}: {frm} => {to}",
                                  "from": frm, "to": to, **colour(info)}})
            routes.append(rid)
        if routes:
            rels.append({"id": new_id, "members": [("relation", r, "") for r in routes],
                         "tags": {"type": "route_master", "route_master": "bus", "ref": line, "network": net,
                                  "name": f"Bus {line}: {info.get('name', '')}", **colour(info)}})
            new_id -= 1

    # write JOSM file
    out = io.StringIO()
    out.write("<?xml version='1.0' encoding='UTF-8'?>\n<osm version='0.6' generator='gtfs-rehost osm_stops.py' "
              "upload='true'>\n")

    def tagxml(tags):
        return "".join(f"    <tag k={su.quoteattr(k)} v={su.quoteattr(v)} />\n" for k, v in sorted(tags.items()))
    for n in out_nodes:
        attrs = f"id='{n['id']}' lat='{n['lat']:.7f}' lon='{n['lon']:.7f}'"
        if n["id"] > 0:
            attrs += f" version='{n['version']}'" + (" action='modify'" if n["modify"] else "")
        out.write(f"  <node {attrs}>\n{tagxml(n['tags'])}  </node>\n")
    for r in rels:
        attrs = f"id='{r['id']}'" + (f" version='{r['version']}' action='modify'" if r["id"] > 0 else "")
        out.write(f"  <relation {attrs}>\n")
        for typ, ref, role in r["members"]:
            out.write(f"    <member type='{typ}' ref='{ref}' role='{role}' />\n")
        out.write(tagxml(r["tags"]) + "  </relation>\n")
    out.write("</osm>\n")
    os.makedirs(os.path.join(feed, "osm"), exist_ok=True)
    fname = os.path.join(feed, "osm", f"{os.path.basename(os.path.abspath(feed))}_josm.osm")
    with open(fname, "w", encoding="utf-8") as f:
        f.write(out.getvalue())

    reused = [n for n in out_nodes if n["id"] > 0]
    report.append(f"\n- použité existující zastávky: **{len(reused)}** (z toho upravené {sum(n['modify'] for n in reused)})")
    report.append(f"- nové zastávky: **{sum(1 for n in out_nodes if n['id'] < 0)}**")
    report.append(f"- nové relace: **{sum(1 for r in rels if r['id'] < 0 and r['tags']['type'] == 'route')}** route + "
                  f"**{sum(1 for r in rels if r['id'] < 0 and r['tags']['type'] == 'route_master')}** route_master")
    if recoloured:
        report.append(f"- existující relace s doplněnou/změněnou barvou (colour): {len(recoloured)} – {', '.join(recoloured)}")
    if unserved:
        report.append(f"- zastávky bez linky (do OSM nejdou): {', '.join(unserved)}")
    if missing_coord:
        report.append(f"- zastávky bez souřadnic (vynechány z relací): {', '.join(sorted(map(str, missing_coord)))}")
    if conflicts:
        report.append("\n## Rozdíly u existujících zastávek (ponechána hodnota z OSM)\n")
        report.append("| stop_id | OSM node | tag | v OSM | z GTFS |\n|---|---|---|---|---|")
        for sid, nid, k, old, v in conflicts:
            report.append(f"| {sid} | [{nid}](https://www.openstreetmap.org/node/{nid}) | {k} | {old} | {v} |")
    near = []
    for n in out_nodes:
        if n["id"] > 0:
            continue
        p = (n["lat"], n["lon"])
        for c in cands:
            if c["id"] in used:
                continue
            d = dist_m(p, (c["lat"], c["lon"]))
            if MATCH_M < d <= 100:
                near.append((n["sid"], c["id"], d, c.get("tags", {}).get("name", "")))
    if near:
        report.append("\n## Nové zastávky s existující zastávkou v OSM 50–100 m (zvaž sloučení v JOSM)\n")
        report.append("| stop_id | jméno | OSM node | vzdálenost | jméno v OSM |\n|---|---|---|---|---|")
        for sid, nid, d, nm in sorted(near, key=lambda x: x[2]):
            report.append(f"| {sid} | {name[sid]} | [{nid}](https://www.openstreetmap.org/node/{nid}) | {d:.0f} m | {nm} |")
    report.append("\n## Spárované zastávky\n")
    report.append("| stop_id | jméno | OSM node | vzdálenost | jméno v OSM |\n|---|---|---|---|---|")
    for n in sorted(reused, key=lambda n: -n["dist"]):
        report.append(f"| {n['sid']} | {name[n['sid']]} | [{n['id']}](https://www.openstreetmap.org/node/{n['id']}) | "
                      f"{n['dist']:.0f} m | {osm_nodes[n['id']].get('tags', {}).get('name', '')} |")
    with open(os.path.join(feed, "osm", "report.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(report) + "\n")
    print("\n".join(report[:9]))


# -------------------------------------------------------------------- dump

def dump(feed):
    cfg = B.load_json(feed, "feed.json")
    net = cfg.get("osm_network") or "hr:" + cfg["name"]  # matched case-insensitively
    la0, la1, lo0, lo1 = cfg["bbox"]
    data = overpass(f"""[out:json][timeout:240];
(
  node["network"~"{re.escape(net)}",i]({la0},{lo0},{la1},{lo1});
  relation["network"~"{re.escape(net)}",i]({la0},{lo0},{la1},{lo1});
)->.base;
rel(br.base)["type"="route_master"]->.masters;
(.base; .masters; .base >;);
out meta;""")
    keep = []
    for el in data["elements"]:
        if el["type"] == "way":  # route ways: only their ids are needed
            continue
        if el["type"] == "node" and not el.get("tags"):
            continue
        keep.append(el)
    # the road next to every platform (direction + which side the platform is on), so that
    # the platform of a pair can be chosen by the direction of the trip
    roads = overpass(f"""[out:json][timeout:240];
(
  node["network"~"{re.escape(net)}",i]({la0},{lo0},{la1},{lo1});
  relation["network"~"{re.escape(net)}",i]({la0},{lo0},{la1},{lo1});
);
node._->.p;
(.p; node(r);)->.p;
way(around.p:40)["highway"]["highway"!~"^(footway|path|cycleway|steps|pedestrian|platform|track|bridleway|corridor|proposed|construction|bus_stop|elevator)$"];
out geom;""")
    segs = []
    for w in roads["elements"]:
        g = w.get("geometry") or []
        for a, b in zip(g, g[1:]):
            segs.append((w.get("tags", {}).get("highway", ""), a, b))
    kx = math.cos(math.radians((la0 + la1) / 2)) * 111320
    ky = 110540
    for el in keep:
        if el["type"] != "node":
            continue
        px, py = el["lon"] * kx, el["lat"] * ky
        best = None
        for hw, a, b in segs:
            ax, ay, bx, by = a["lon"] * kx, a["lat"] * ky, b["lon"] * kx, b["lat"] * ky
            dx, dy = bx - ax, by - ay
            L2 = dx * dx + dy * dy
            if not L2:
                continue
            t = max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / L2))
            fx, fy = ax + t * dx, ay + t * dy
            d = math.hypot(px - fx, py - fy)
            if best is None or d < best[0]:
                L = math.sqrt(L2)
                # offset > 0: platform on the left when going along (tx, ty)
                best = (d, dx / L, dy / L, (dx * (py - ay) - dy * (px - ax)) / L, hw)
        if best and best[0] <= 40:
            el["_road"] = {"d": round(best[0], 1), "tx": round(best[1], 4), "ty": round(best[2], 4),
                           "off": round(best[3], 1), "highway": best[4]}
    os.makedirs(os.path.join(feed, "osm"), exist_ok=True)
    with open(os.path.join(feed, "osm", "osm_dump.json"), "w", encoding="utf-8") as f:
        json.dump({"osm3s": data.get("osm3s", {}), "elements": keep}, f, ensure_ascii=False, indent=0)
    print(f"dump: {sum(e['type'] == 'node' for e in keep)} nodes ({sum('_road' in e for e in keep)} with a road), "
          f"{sum(e['type'] == 'relation' for e in keep)} relations")


# ------------------------------------------------------------------ dedup

def dedup(feed):
    """Objects uploaded twice (same ref / same relation): JOSM file that deletes the copy and points the
    relations at the kept node.  Kept: the more edited one (higher version), otherwise the older one.
    Uses <feed>/osm/osm_dump.json; writes <feed>/osm/<feed>_dedup.osm + dedup.md.  Kept route
    relations also get colour= from lines.json."""
    cfg = B.load_json(feed, "feed.json")
    lines = B.load_json(feed, "lines.json")
    with open(os.path.join(feed, "osm", "osm_dump.json"), encoding="utf-8") as f:
        els = json.load(f)["elements"]
    nodes = {e["id"]: e for e in els if e["type"] == "node" and e.get("tags", {}).get("ref")}
    rels = {e["id"]: e for e in els if e["type"] == "relation"}
    byref = {}
    for n in nodes.values():
        byref.setdefault(n["tags"]["ref"], []).append(n)
    twin, dele_n, report = {}, [], []
    for ref, ns in sorted(byref.items()):
        if len(ns) < 2:
            continue
        ns.sort(key=lambda n: (-n["version"], n["id"]))
        keep = ns[0]
        for n in ns[1:]:
            d = dist_m(keep["lat"], keep["lon"], n["lat"], n["lon"])
            if d > (200 if keep["version"] > n["version"] else 30):  # two platforms with one ref: leave it
                report.append(f"- `{ref}`: {keep['id']} a {n['id']} jsou {d:.0f} m od sebe – nechávám, oprav ručně")
                continue
            twin[n["id"]] = keep["id"]
            dele_n.append(n)
    def mapped(r):
        return [(m["type"], twin.get(m["ref"], m["ref"]) if m["type"] == "node" else m["ref"], m.get("role", ""))
                for m in r.get("members", [])]
    groups = {}
    for r in rels.values():
        t = r.get("tags", {})
        groups.setdefault((t.get("type"), t.get("ref"), t.get("from"), t.get("to"), t.get("name")), []).append(r)
    rtwin, dele_r = {}, []
    import difflib
    for k, rs in groups.items():
        # uploaded twice: the same relation once from each upload (older ids / newer ids)
        if len(rs) < 2:
            continue
        ts = sorted({r["timestamp"][:10] for r in rs})
        rs = sorted(rs, key=lambda r: r["id"])
        half = len(rs) // 2
        if len(rs) % 2 or not all(a["id"] < b["id"] for a, b in zip(rs[:half], rs[half:])):
            report.append(f"- relace {k[1]} {k[2]} → {k[3]}: {len(rs)}× – nevím, které jsou dvojice, nechávám")
            continue
        olds, news = rs[:half], rs[half:]
        free = list(news)
        for a in olds:  # pair by the most similar member list
            b = max(free, key=lambda b: difflib.SequenceMatcher(None, mapped(a), mapped(b)).ratio())
            free.remove(b)
            keep, drop = sorted((a, b), key=lambda r: (-r["version"], r["id"]))
            rtwin[drop["id"]] = keep["id"]
            dele_r.append(drop)
        del ts
    modify = []
    gone = {r["id"] for r in dele_r}
    for r in rels.values():
        if r["id"] in gone:
            continue
        mem = [(t, rtwin.get(ref, ref) if t == "relation" else ref, role) for t, ref, role in mapped(r)]
        tags = dict(r.get("tags", {}))
        info = lines.get(tags.get("ref"), {})
        c = info.get("color") or cfg.get("route_color")
        if tags.get("type") == "route_master" and not tags.get("network") and cfg.get("osm_network"):
            tags["network"] = cfg["osm_network"]
        if c and tags.get("type") in ("route", "route_master") and not tags.get("colour"):
            tags["colour"] = "#" + c.upper()
        old = [(m["type"], m["ref"], m.get("role", "")) for m in r.get("members", [])]
        if mem != old or tags != r.get("tags", {}):
            modify.append((r, tags, mem))

    def esc(v):
        return str(v).replace("&", "&amp;").replace("'", "&apos;").replace("<", "&lt;").replace(">", "&gt;")
    out = ["<?xml version='1.0' encoding='UTF-8'?>", "<osm version='0.6' generator='gtfs-rehost osm_stops.py dedup'>"]
    for n in dele_n:
        out.append(f"  <node id='{n['id']}' version='{n['version']}' action='delete' lat='{n['lat']}' lon='{n['lon']}'>")
        out += [f"    <tag k='{esc(k)}' v='{esc(v)}' />" for k, v in n["tags"].items()]
        out.append("  </node>")
    for r, tags, mem in modify:
        out.append(f"  <relation id='{r['id']}' version='{r['version']}' action='modify'>")
        out += [f"    <member type='{t}' ref='{ref}' role='{esc(role)}' />" for t, ref, role in mem]
        out += [f"    <tag k='{esc(k)}' v='{esc(v)}' />" for k, v in tags.items()]
        out.append("  </relation>")
    for r in dele_r:
        out.append(f"  <relation id='{r['id']}' version='{r['version']}' action='delete'>")
        out += [f"    <member type='{m['type']}' ref='{m['ref']}' role='{esc(m.get('role', ''))}' />" for m in r.get("members", [])]
        out += [f"    <tag k='{esc(k)}' v='{esc(v)}' />" for k, v in r.get("tags", {}).items()]
        out.append("  </relation>")
    out.append("</osm>")
    with open(os.path.join(feed, "osm", f"{feed}_dedup.osm"), "w", encoding="utf-8") as f:
        f.write("\n".join(out) + "\n")
    head = [f"# {cfg['name']} – duplicity v OSM\n",
            f"Soubor `{feed}_dedup.osm` (otevřít v JOSM a nahrát): smaže **{len(dele_n)}** zdvojených zastávek "
            f"a **{len(dele_r)}** zdvojených relací, **{len(modify)}** relací upraví (členové → ponechaná zastávka, colour).\n",
            "Ponechán je vždy objekt s víc úpravami (vyšší verze), jinak ten starší.\n"]
    with open(os.path.join(feed, "osm", "dedup.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(head + report) + "\n")
    print(f"dedup: delete {len(dele_n)} nodes, {len(dele_r)} relations; modify {len(modify)} relations")


def dist_m(la1, lo1, la2, lo2):
    x = math.radians(lo2 - lo1) * math.cos(math.radians((la1 + la2) / 2))
    return 6371000 * math.hypot(x, math.radians(la2 - la1))


# --------------------------------------------------------------- busstops

def busstops(feed):
    """every bus stop in feed.json "mhd_bbox" (all tags) -> <feed>/osm/busstops.json"""
    cfg = B.load_json(feed, "feed.json")
    la0, la1, lo0, lo1 = cfg.get("mhd_bbox") or cfg["bbox"]
    data = overpass(f"""[out:json][timeout:240];
(
  node["highway"="bus_stop"]({la0},{lo0},{la1},{lo1});
  node["public_transport"="platform"]["bus"="yes"]({la0},{lo0},{la1},{lo1});
  node["public_transport"="stop_position"]["bus"="yes"]({la0},{lo0},{la1},{lo1});
);
out meta;
relation["route"="bus"]({la0},{lo0},{la1},{lo1});
out tags;""")
    os.makedirs(os.path.join(feed, "osm"), exist_ok=True)
    with open(os.path.join(feed, "osm", "busstops.json"), "w", encoding="utf-8") as f:
        json.dump(data["elements"], f, ensure_ascii=False, indent=0)
    print(f"busstops: {len(data['elements'])} elements, OSM data from {data.get('osm3s', {}).get('timestamp_osm_base')}")


def streets(feed):
    """named streets, schools, cemeteries and addresses in feed.json "bbox" (with geometry)
    -> <feed>/osm/streets.json – for placing new stops by street name"""
    cfg = B.load_json(feed, "feed.json")
    la0, la1, lo0, lo1 = cfg.get("mhd_bbox") or cfg["bbox"]
    bb = f"{la0},{lo0},{la1},{lo1}"
    data = overpass(f"""[out:json][timeout:240];
(
  way["highway"]["name"]({bb});
  nwr["amenity"~"school|grave_yard|bus_station"]({bb});
  nwr["landuse"="cemetery"]({bb});
  nwr["addr:housenumber"]["addr:street"]({bb});
  nwr["shop"="supermarket"]({bb});
  nwr["power"="substation"]({bb});
  nwr["tourism"="hotel"]({bb});
);
out tags geom;""")
    os.makedirs(os.path.join(feed, "osm"), exist_ok=True)
    with open(os.path.join(feed, "osm", "streets.json"), "w", encoding="utf-8") as f:
        json.dump(data["elements"], f, ensure_ascii=False)
    print(f"streets: {len(data['elements'])} elements")


# -------------------------------------------------------------------- sync

def sync(feed, log=print):
    """Move stops in stops.txt to the position of their OSM node (network + ref). Returns moved count."""
    cfg = B.load_json(feed, "feed.json")
    net = cfg.get("osm_network")
    if not net:
        return 0
    rows = load_stops(feed)
    if not rows:
        return 0
    s_, w_, n_, e_ = bbox_of(rows, pad=0.05)
    data = overpass(f"""[out:json][timeout:120];
node["network"~"{re.escape(net)}"]["ref"]({s_:.4f},{w_:.4f},{n_:.4f},{e_:.4f});
out;""")
    pos = {}
    for el in data["elements"]:
        t = el.get("tags", {})
        if has_network(t, net):
            pos.setdefault(t["ref"], []).append((el["lat"], el["lon"]))
    moved, unknown = [], sorted(set(pos) - {r["stop_id"] for r in rows})
    for r in rows:
        p = pos.get(r["stop_id"])
        if not p:
            continue
        if len(p) > 1:
            log(f"osm: {r['stop_id']} is on {len(p)} OSM nodes, keeping stops.txt")
            continue
        lat, lon = p[0]
        old = (float(r["stop_lat"]), float(r["stop_lon"])) if r.get("stop_lat") else None
        if old is None or dist_m(old, (lat, lon)) > 1:
            moved.append((r["stop_id"], old and round(dist_m(old, (lat, lon)))))
            r["stop_lat"], r["stop_lon"] = f"{lat:.7f}", f"{lon:.7f}"
    if moved:
        B.write_csv(feed, "stops.txt", list(rows[0].keys()), rows)
        log(f"osm: {len(moved)} stops moved to their OSM position: " +
            ", ".join(f"{s} ({d} m)" if d is not None else s for s, d in moved[:20]))
    if unknown:
        log(f"osm: nodes with network={net} and unknown ref: {', '.join(unknown[:20])}")
    log(f"osm: {sum(1 for r in rows if r['stop_id'] in pos)} of {len(rows)} stops linked to OSM")
    return len(moved)


if __name__ == "__main__":
    cmd, feed = sys.argv[1], sys.argv[2].rstrip("/")
    if cmd == "export":
        export(feed)
    elif cmd == "sync":
        sync(feed)
    elif cmd == "dump":
        dump(feed)
    elif cmd == "busstops":
        busstops(feed)
    elif cmd == "streets":
        streets(feed)
    elif cmd == "dedup":
        dedup(feed)
    else:
        raise SystemExit(__doc__)
