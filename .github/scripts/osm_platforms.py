#!/usr/bin/env python3
"""Stops of a feed taken from OpenStreetMap platforms (AureaBus).

The operator's stops were mapped in OSM by hand: one node per platform (often a pair,
`<ID>_TAM` / `<ID>_ZPET`, sometimes three), network=<osm_network>, ref=<id>, and one route
relation per line with the platforms the line serves, in route order.  Some relations
contain stops that are not printed in the timetable, but the bus stops there.

This module turns the timetable stops (stations.txt, ids from stops_map.json) into
platforms:
- a timetable stop is matched to a group of platforms of the line's relation (same ref
  without the _TAM/_ZPET suffix, a manual entry in osm_match.json, or a similar name);
- the platform for a trip is chosen by the TAM/ZPET suffix: for every line and direction the
  suffix whose platforms are mostly on the right-hand side of the road wins; platforms
  without a suffix are chosen by the side of the road alone;
- relation stops between two neighbouring timetable stops are inserted into the trip with
  times interpolated by distance (timepoint=0).

Input: <feed>/osm/osm_dump.json (osm_stops.py dump), <feed>/stations.txt,
<feed>/osm_match.json ({"map": {"STOP_ID" or "LINE|STOP_ID": "OSM ref without suffix"}}).
Writes <feed>/osm/platforms.md (matching report for the person maintaining OSM).
"""
import collections
import difflib
import json
import math
import os
import re

SUFFIX = re.compile(r'_(TAM|ZPET)(\d+|_I+)?$', re.I)
PLATFORM = re.compile(r'_[A-D]$', re.I)  # a stop split into platforms: X_A, X_B (Lika Line)


def base(ref):
    return PLATFORM.sub('', SUFFIX.sub('', ref)).upper()


def line_sort(x):
    m = re.match(r'\d+', x)
    return (0, int(m.group()), x) if m else (1, 0, x)


def networks(n):
    return {x.strip().lower() for x in n.get("tags", {}).get("network", "").split(";")}


def label(ref):
    """direction label of a platform: TAM / ZPET, or the letter of X_A / X_B"""
    m = SUFFIX.search(ref)
    if m:
        return m.group(1).upper()
    m = PLATFORM.search(ref)
    return ref[-1].upper() if m else None


def nn(s):
    s = s.lower()
    for a, b in (("č", "c"), ("ć", "c"), ("š", "s"), ("ž", "z"), ("đ", "d")):
        s = s.replace(a, b)
    s = re.sub(r'\(.*?\)', '', s)
    return re.sub(r'[^a-z0-9]', '', s)


def xy(n):
    return (n["lon"] * math.cos(math.radians(45.3)) * 111320, n["lat"] * 110540)


def dist(a, b):
    (ax, ay), (bx, by) = a, b
    return math.hypot(ax - bx, ay - by)


def centroid(nodes):
    ps = [xy(n) for n in nodes]
    return (sum(p[0] for p in ps) / len(ps), sum(p[1] for p in ps) / len(ps))


class Platforms:
    def __init__(self, feed, stations, net):
        self.feed = feed
        path = os.path.join(feed, "osm", "osm_dump.json")
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        mpath = os.path.join(feed, "osm_match.json")
        self.manual, self.order, self.line_rel, self.join, self.force = {}, {}, {}, {}, {}
        if os.path.exists(mpath):
            with open(mpath, encoding="utf-8") as f:
                mj = json.load(f)
                self.manual = {k: v.upper() for k, v in mj.get("map", {}).items()}
                self.order = {k.upper(): [g.upper() for g in v] for k, v in mj.get("order", {}).items()}
                # line -> relation ref or name, for relations without the line's ref
                self.line_rel = {k: v.upper() for k, v in mj.get("relations", {}).items()}
                # "join": [["A", "B"], ...] – refs (without suffix) that are one stop: the platforms of the
                # two directions carry different names/numbers (Kolodvorska 63 / Kolodvorska 76); the
                # platform for a trip is then chosen by the side of the road like for X_A / X_B
                self.join = {b.upper(): grp[0].upper() for grp in mj.get("join", []) for b in grp[1:]}
                # "platform": {"LINE|GROUP": "REF"} – the platform a line always uses (a stop with a
                # platform on a side road, e.g. Kušanec - Okujski put _C for the buses to Okuje)
                self.force = {k.upper(): v.upper() for k, v in mj.get("platform", {}).items()}
        self.st_name = {s["stop_id"]: s["stop_name"] for s in stations}
        self.st_zone = {s["stop_id"]: s.get("zone_id", "") for s in stations}
        self.notes = []  # report lines
        self.alias = {}
        self.node_group = {}
        nodes = {e["id"]: e for e in data["elements"] if e["type"] == "node" and e.get("tags", {}).get("ref")}
        # stops that are not in OSM (yet): <feed>/extra_stops.txt (stop_id,stop_name,stop_lat,stop_lon)
        xpath = os.path.join(feed, "extra_stops.txt")
        if os.path.exists(xpath):
            import csv
            with open(xpath, encoding="utf-8-sig") as f:
                for i, r in enumerate(csv.DictReader(f), 1):
                    nodes[-i] = {"type": "node", "id": -i, "lat": float(r["stop_lat"]), "lon": float(r["stop_lon"]),
                                 "version": 1, "tags": {"ref": r["stop_id"], "name": r.get("stop_name") or r["stop_id"],
                                                        "network": net}}
        # the same stop uploaded twice (same ref, same place): keep one copy (as osm_stops.py dedup)
        self.twin = {}
        byref = collections.defaultdict(list)
        for n in nodes.values():
            byref[n["tags"]["ref"]].append(n)
        ndup = 0
        # feed.json "osm_twin_m": max. distance of such copies; default: 200 m when one of them was
        # edited since (a higher version), else 30 m.  Feeds whose platform pairs share one ref
        # (ŠIKBus) set a few metres, so that the pairs stay two platforms.
        try:
            with open(os.path.join(feed, "feed.json"), encoding="utf-8") as f:
                twin_m = json.load(f).get("osm_twin_m")
        except (OSError, ValueError):
            twin_m = None
        for ref, ns in byref.items():
            ns.sort(key=lambda n: (-n.get("version", 1), n["id"]))
            for n in ns[1:]:
                d = dist(xy(ns[0]), xy(n))
                lim = twin_m if twin_m is not None else (200 if ns[0].get("version", 1) > n.get("version", 1) else 30)
                if d <= lim:
                    self.twin[n["id"]] = ns[0]["id"]
                    ndup += 1
        for t in self.twin:
            del nodes[t]
        if ndup:
            self.notes.append(f"- {ndup} zastávek je v OSM dvakrát (stejný ref i poloha) – beru jen jednu; "
                              f"opravu pro JOSM vytvoří `osm_stops.py dedup`")
        self.nodes = nodes
        bad_net = [n for n in nodes.values() if net.lower() not in networks(n)]
        for n in bad_net:
            self.notes.append(f"- node [{n['id']}](https://www.openstreetmap.org/node/{n['id']}) "
                              f"{n['tags'].get('name', '')}: `network={n['tags'].get('network', '')}` (má být `{net}`)")
        # the same stop under two refs (typo in one of the pair, e.g. KAPTO_TAM / KAPTOL_ZPET)
        self.alias = dict(self.join)
        lab = [n for n in nodes.values() if label(n["tags"]["ref"])]
        for a in lab:
            for b in lab:
                ba, bb = base(a["tags"]["ref"]), base(b["tags"]["ref"])
                if ba < bb and nn(a["tags"].get("name", "")) == nn(b["tags"].get("name", "")) and \
                        dist(xy(a), xy(b)) < 300 and difflib.SequenceMatcher(None, ba, bb).ratio() >= 0.8:
                    short, long_ = sorted((ba, bb), key=len)
                    self.alias[short] = long_
                    self.notes.append(f"- `{a['tags']['ref']}` a `{b['tags']['ref']}` beru jako jednu zastávku `{long_}`")
        # unique stop ids from refs (a ref used twice gets _A, _B ...)
        byref = collections.defaultdict(list)
        for n in nodes.values():
            byref[n["tags"]["ref"]].append(n)
        self.sid = {}
        for ref, ns in byref.items():
            if len(ns) == 1:
                self.sid[ns[0]["id"]] = ref
            else:
                ns.sort(key=lambda n: n["id"])
                self.notes.append(f"- `ref={ref}` je na {len(ns)} uzlech: " + ", ".join(
                    f"[{n['id']}](https://www.openstreetmap.org/node/{n['id']})" for n in ns) +
                    " – v GTFS dostanou přípony " + ", ".join(f"_{chr(65 + i)}" for i in range(len(ns))))
                far = max(dist(xy(a), xy(b)) for a in ns for b in ns) > 300
                for i, n in enumerate(ns):
                    self.sid[n["id"]] = f"{ref}_{chr(65 + i)}"
                    if far:  # two different stops: separate groups
                        self.node_group[n["id"]] = self.sid[n["id"]]
        # relations: per line the ordered groups and their platforms
        self.rel = {}
        for e in data["elements"]:
            if e["type"] == "relation" and e.get("tags", {}).get("type") == "route":
                order, plats = [], collections.defaultdict(list)
                for m in e.get("members", []):
                    n = nodes.get(self.twin.get(m["ref"], m["ref"])) if m["type"] == "node" else None
                    if not n:
                        continue
                    g = self.group_key(n)
                    if g not in plats:
                        order.append(g)
                    plats[g].append(n)
                line = (e["tags"].get("ref") or e["tags"].get("name", "")).upper()
                want = self.order.get(line)
                if want:  # osm_match.json "order": the real order of the stops of a line
                    order = [g for g in want if g in plats] + [g for g in order if g not in want]
                # a line can have more relations (directions, variants): orders kept apart, platforms merged
                orders, allp = self.rel.get(line, ([], collections.defaultdict(list)))
                if order not in orders:
                    orders.append(order)
                for g, ns in plats.items():
                    for n in ns:
                        if n not in allp[g]:
                            allp[g].append(n)
                self.rel[line] = (orders, allp)
        # all platforms of a group (over every relation; a group not in a line's relation)
        self.gall = collections.defaultdict(dict)
        for _, plats in self.rel.values():
            for g, ns in plats.items():
                for n in ns:
                    self.gall[g][n["id"]] = n
        for n in nodes.values():
            self.gall[self.group_key(n)].setdefault(n["id"], n)
        self.match = {}      # line -> {timetable stop_id: group}
        self.global_match = {}
        self.used = {}       # stop_id -> node
        self.stations = {}   # group -> station stop_id
        self.votes = collections.defaultdict(collections.Counter)
        self.unsure = collections.defaultdict(set)
        self.not_in_rel = {}
        self.how = collections.Counter()
        self.extras_used = collections.defaultdict(set)
        self.skipped = collections.defaultdict(set)

    def group_key(self, n):
        if n["id"] in self.node_group:
            return self.node_group[n["id"]]
        b = base(n["tags"]["ref"])
        return self.alias.get(b, b)

    # ---------------------------------------------------------------- matching
    def score(self, sid, g):
        if g == sid.upper():
            return 1.0
        ns = list(self.gall[g].values())
        names = {nn(n["tags"].get("name", "")) for n in ns} | {nn(g)}
        targets = {nn(self.st_name.get(sid, sid)), nn(sid)}
        best = 0.0
        for x in names:
            for y in targets:
                if not x or not y:
                    continue
                best = max(best, difflib.SequenceMatcher(None, x, y).ratio())
                if (y.endswith(x) or x.endswith(y)) and min(len(x), len(y)) >= 3:
                    best = max(best, 0.9)
        return best

    def rk(self, line):
        return self.line_rel.get(line, line).upper()

    def union(self, line):
        out = []
        for o in self.rel.get(self.rk(line), ([], {}))[0]:
            out += [g for g in o if g not in out]
        return out

    def match_line(self, line, sids):
        order = self.union(line)
        m, used = {}, set()
        for sid in sids:
            g = self.manual.get(f"{line}|{sid}") or self.manual.get(sid)
            if g and g in self.gall:
                m[sid] = g
                used.add(g)
        for thr in (0.8, 0.7):
            cand = sorted(((self.score(s, g), s, g) for s in sids if s not in m for g in order if g not in used),
                          reverse=True)
            for sc, s, g in cand:
                if sc >= thr and s not in m and g not in used:
                    m[s] = g
                    used.add(g)
        self.match[line] = m
        if order:
            self.not_in_rel[line] = [x for x in sids if x not in m]
        for s, g in m.items():
            self.global_match.setdefault(s, g)
        return m

    def group_of(self, line, sid):
        g = self.match.get(line, {}).get(sid)
        if g:
            return g
        g = self.manual.get(sid) or self.global_match.get(sid)
        if g:
            return g
        if sid.upper() in self.gall:
            return sid.upper()
        for (l2, m) in self.match.items():  # matched on another line
            if sid in m:
                return m[sid]
        return None

    # ------------------------------------------------------------ trips
    def candidates(self, line, g):
        _, plats = self.rel.get(self.rk(line), ([], {}))
        return plats.get(g) or list(self.gall[g].values())

    def resolve(self, line, d, seq, alerts):
        """seq: [(arr, dep, timetable_stop_id)] -> [(arr, dep, stop_id, timepoint)]; call collect() first."""
        orders = self.rel.get(self.rk(line), ([], {}))[0]
        matched = set(self.match.get(line, {}).values())

        def between_of(g1, g2):
            """stops between g1 and g2 in the relation where they are closest; None if in none"""
            best = None
            for o in orders:
                if g1 in o and g2 in o:
                    i1, i2 = o.index(g1), o.index(g2)
                    step = 1 if i2 > i1 else -1
                    b = o[i1 + step:i2:step]
                    if best is None or len(b) < len(best):
                        best = b
            return best
        seq = [x if len(x) == 4 else (*x, "1") for x in seq]
        gs = [self.group_of(line, x[2]) for x in seq]
        # chain of (arr, dep, group, timepoint) with extras between neighbouring timetable stops
        chain = []
        for k, ((a, b, s, tp0), g) in enumerate(zip(seq, gs)):
            between = between_of(gs[k - 1], g) if k and g and gs[k - 1] else None
            if between is not None:
                if between and not any(x in matched for x in between):
                    extra = [x for x in between if x not in matched]
                    pts = [centroid(self.candidates(line, gs[k - 1]))] + \
                          [centroid(self.candidates(line, x)) for x in extra] + [centroid(self.candidates(line, g))]
                    cum = [0.0]
                    for p, q in zip(pts, pts[1:]):
                        cum.append(cum[-1] + dist(p, q))
                    t0, t1 = chain[-1][1], a
                    for x, c in zip(extra, cum[1:-1]):
                        t = t0 + (t1 - t0) * c / cum[-1] if cum[-1] else t0
                        t = max(t0, min(t1, int(round(t / 60.0)) * 60))
                        chain.append((t, t, x, "0"))
                        self.extras_used[line].add(x)
                elif between:
                    ex = [x for x in between if x not in matched]
                    if ex:
                        self.skipped[line].add((gs[k - 1], g, tuple(ex)))
            chain.append((a, b, g if g else "?" + s, tp0))
        # stops without a printed time: by distance between the neighbouring printed times
        if any(c[3] == "0" for c in chain):
            pos = [None if c[2].startswith("?") else centroid(self.candidates(line, c[2])) for c in chain]
            known = [i for i, c in enumerate(chain) if c[3] in ("1", "~")]
            for i0, i1 in zip(known, known[1:]):
                if i1 - i0 < 2 or any(p is None for p in pos[i0:i1 + 1]):
                    continue
                cum = [0.0]
                for i in range(i0, i1):
                    cum.append(cum[-1] + dist(pos[i], pos[i + 1]))
                t0, t1 = chain[i0][1], chain[i1][0]
                last = t0
                for i in range(i0 + 1, i1):
                    t = t0 + (t1 - t0) * cum[i - i0] / cum[-1] if cum[-1] else t0
                    t = max(last, min(t1, int(round(t / 60.0)) * 60))
                    chain[i] = (t, t, chain[i][2], "0")
                    last = t
        # platforms
        out = []
        for k, (a, b, g, tp) in enumerate(chain):
            if g.startswith("?"):
                msg = f"Linka {line}: zastávka {g[1:]} nemá v OSM označník"
                if msg not in alerts:
                    alerts.append(msg)
                out.append((a, b, g[1:], tp))
                continue
            cand = self.candidates(line, g)
            forced = [c for c in cand if c["tags"]["ref"].upper() == self.force.get(f"{line}|{g}".upper())]
            n = forced[0] if forced else cand[0] if len(cand) == 1 else self.pick(line, d, chain, k, cand)
            out.append((a, b, self.sid[n["id"]], tp))
            self.used[self.sid[n["id"]]] = (n, g)
        return out

    def side(self, chain, k, cand, line, road_only=False):
        """platform on the right-hand side of the road, or None.  Uses the road next to each
        platform (direction and side, from the dump); without it the centre of the pair."""
        c = centroid(cand)
        v = self.travel(chain, k, line, c)
        if v is None:
            return None
        vx, vy = v
        if all("_road" in n for n in cand):
            right = []
            for n in cand:
                r = n["_road"]
                along = r["tx"] * vx + r["ty"] * vy
                if abs(along) < 0.3 * math.hypot(vx, vy):
                    continue  # road across the direction of travel (junction): no answer
                if (r["off"] > 0) != (along > 0):  # left of the road direction, travelling against it
                    right.append(n)
            if len(right) == 1:
                return right[0]
            if right:
                return None
        if road_only:
            return None
        best = min(cand, key=lambda n: vx * (xy(n)[1] - c[1]) - vy * (xy(n)[0] - c[0]))
        return best

    def travel(self, chain, k, line, c):
        """direction of travel at chain[k] (from the previous to the next stop)"""
        prev = centroid(self.candidates(line, chain[k - 1][2])) if k and not chain[k - 1][2].startswith("?") else None
        nxt = centroid(self.candidates(line, chain[k + 1][2])) if k + 1 < len(chain) and \
            not chain[k + 1][2].startswith("?") else None
        if prev is None and nxt is None:
            return None
        p0 = prev or c
        p1 = nxt or c
        vx, vy = p1[0] - p0[0], p1[1] - p0[1]
        L = math.hypot(vx, vy)
        if L < 1:
            return None
        return vx / L, vy / L

    def collect(self, line, d, gs_seq):
        """first pass: for platforms without a usable road, which suffix is on the right in this
        line + direction (by the road side of the other pairs)"""
        chain = [(0, 0, g, "1") for g in gs_seq]
        for k, (_, _, g, _) in enumerate(chain):
            if g.startswith("?"):
                continue
            cand = self.candidates(line, g)
            labs = {label(n["tags"]["ref"]) for n in cand}
            if len(cand) > 1 and None not in labs and len(labs) == len(cand):
                r = self.side(chain, k, cand, line, road_only=True)
                if r is not None:
                    self.votes[(line, d)][label(r["tags"]["ref"])] += 1

    def pick(self, line, d, chain, k, cand):
        g = chain[k][2]
        r = self.side(chain, k, cand, line, road_only=True)
        if r is not None:
            self.how["road"] += 1
            return r
        v = self.votes.get((line, d))
        if v and v.most_common(1)[0][1] * 3 >= sum(v.values()) * 2:  # clear majority
            want = v.most_common(1)[0][0]
            same = [n for n in cand if label(n["tags"]["ref"]) == want]
            if len(same) == 1:
                self.how["suffix"] += 1
                self.unsure[line].add(g)
                return same[0]
        self.how["centre"] += 1
        self.unsure[line].add(g)
        return self.side(chain, k, cand, line) or cand[0]

    def gtfs_stops(self, zones=False):
        """stops.txt rows of the used platforms; "_group"/"_gname" for add_parent_stations()"""
        by_group = collections.defaultdict(list)
        for sid, (n, g) in self.used.items():
            by_group[g].append((sid, n))
        inv = {}
        for line, m in self.match.items():
            for s, g in m.items():
                inv.setdefault(g, s)
        rows = []
        for g, ps in sorted(by_group.items()):
            # the other platforms of the stop too (not in this feed's relations / unused), so that the
            # station is in the centre of all of them
            have = {n["id"] for _, n in ps}
            ps = ps + [(self.sid[n["id"]], n) for n in self.gall.get(g, {}).values() if n["id"] not in have]
            st = inv.get(g) or (g if g in self.st_name else None) or \
                next((x for x, gg in self.global_match.items() if gg == g), None)
            name = self.st_name.get(st) if st else None
            name = name or ps[0][1]["tags"].get("name", g)
            joined = g in self.join.values()
            for sid, n in sorted(ps):
                # joined pairs ("join"): every platform keeps its own name, the station gets the joint one
                pname = n["tags"].get("name", name) if joined else name
                rows.append({"stop_id": sid, "stop_name": pname, "stop_lat": f"{n['lat']:.7f}",
                             "stop_lon": f"{n['lon']:.7f}", "zone_id": self.st_zone.get(st, "") if zones else sid,
                             "location_type": "0", "parent_station": "", "_group": st or g, "_gname": name})
        return rows

    def write_report(self):
        out = [f"# {os.path.basename(os.path.abspath(self.feed))} – zastávky z OSM\n",
               "Generuje build (`osm_platforms.py`) z `osm/osm_dump.json`. Ruční párování: `osm_match.json`.\n"]
        if self.notes:
            out.append("## Chyby v OSM\n")
            out += self.notes
        out.append("\n## Párování zastávek jízdního řádu na relace\n")
        out.append("| linka | jízdní řád | OSM (ref bez přípony) | zastávky navíc (časy dopočítané) |\n|---|---|---|---|")
        for line in sorted(self.match, key=line_sort):
            m = self.match[line]
            fuzzy = ", ".join(f"{s} → `{g}`" for s, g in m.items() if g != s.upper())
            out.append(f"| {line} | {len(m)} spárováno | {fuzzy or '–'} | "
                       f"{', '.join(sorted(self.extras_used.get(line, []))) or '–'} |")
        miss = []
        for line, m in self.match.items():
            if not self.rel.get(self.rk(line)):
                miss.append(f"- linka {line}: v OSM není relace")
        if miss:
            out.append("\n## Chybějící relace\n")
            out += miss
        nir = {l: v for l, v in self.not_in_rel.items() if v}
        if nir:
            out.append("\n## Zastávky jízdního řádu, které chybí v relaci linky\n")
            out.append("Feed je bere podle ref z ostatních relací / sítě, ale do relace patří.\n")
            for line in sorted(nir, key=line_sort):
                out.append(f"- linka {line}: {', '.join(nir[line])}")
        if self.skipped:
            out.append("\n## Zastávky navíc, které spoj přeskočil (vynechal i spárovanou zastávku mezi nimi)\n")
            for line, items in sorted(self.skipped.items()):
                for a, b, ex in sorted(items):
                    out.append(f"- linka {line}: {a} → {b}, nevložené: {', '.join(ex)}")
        if self.unsure:
            out.append("\n## Označník vybraný bez silnice\n")
            out.append("Označník pro směr se vybírá podle strany silnice, na které stojí (nejbližší silnice do 40 m). "
                       "U těchto zastávek to nešlo (silnice chybí, oba označníky na stejné straně, křižovatka), "
                       "takže rozhodla přípona _TAM/_ZPET podle ostatních zastávek linky nebo poloha dvojice.\n")
            for line, gs in sorted(self.unsure.items(), key=lambda x: line_sort(x[0])):
                out.append(f"- linka {line}: {', '.join(sorted(gs))}")
        os.makedirs(os.path.join(self.feed, "osm"), exist_ok=True)
        with open(os.path.join(self.feed, "osm", "platforms.md"), "w", encoding="utf-8") as f:
            f.write("\n".join(out) + "\n")
