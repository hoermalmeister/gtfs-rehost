#!/usr/bin/env python3
"""Lika Line (Ličko-senjska županija) – GTFS from https://likaline.hr/

The operator publishes only PDF timetables (made in Canva, each one laid out
differently, service rules often given by colours and footnotes).  So the feed
is built in two steps:

1. update – downloads index.html, finds the timetable PDF of every line, the
   price list and the route map, and compares their SHA-256 with sources.json.
   A changed PDF of a line marked "auto" in lines.json is re-read with
   likaline_pdf.py and turned into likaline/timetables/<line>.txt using the
   line's rules; if anything is unclear (unknown colour, unknown stop, stop
   times going backwards ...) the old timetable is kept and an alert is raised.
   Changes of "manual" lines, new/removed lines and a new price list only raise
   an alert (with the draft extracted from the new PDF attached).

2. build – timetables/*.txt + stops.txt + calendar.json + fares.json -> GTFS.
   The timetables are year-independent (periods like 03.07.-30.08.), so the
   feed is simply rebuilt for the next months on every run.

Hand-maintained in the feed folder:
  stops.txt         stop_id, stop_name, stop_lat, stop_lon, zone_id (coordinates by hand)
  stops_map.json    stop name as printed in the PDFs -> stop_id ("LINE|NAME" keys win)
  lines.json        per line: name, source PDF, auto rules
  timetables/*.txt  timetables (see format below)
  calendar.json     school calendar (Croatia)
  fixes.json        corrections of the PDFs: "swap" = stops printed in the wrong order
  fares.json        zones and prices (cjenik)
  agency.txt, LICENSE.txt

Timetable format (one file per line, '|' separated, '#' comments):
  [Otočac - Gospić]                 table title (free text), optional "dir=0/1" at the end
  period | | 03.07.-30.08. |        optional, empty = whole year; dd.mm.-dd.mm. joined by '/'
  days   | R | R | S | N            service, see below
  OTOČAC | 5:55 | 6:45 | ...        stops; '-' or empty = does not stop; "11:50/12:20" = arr/dep

Day codes: R workdays (Mon–Fri except holidays), S Saturday, N Sunday and holidays,
digits 1–7 = weekdays (holidays excluded except Sunday), letters + digits = digits
narrow the letters.  Flags: Š school term (nastava, without school breaks),
P outside school term, L summer holidays (ljetni odmor učenika), G school year
(not summer).  '+' joins alternatives: "R+SL" = workdays, and Saturdays in summer.

Usage:
  build_likaline.py update <feed>          download + refresh timetables, then build
  build_likaline.py build <feed>           build only
  build_likaline.py draft <feed> file.pdf  print the draft of a PDF (with the line's rules)
"""
import csv
import hashlib
import io
import json
import os
import re
import sys
import zipfile
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

BASE = "https://likaline.hr/"
INDEX = BASE + "index.html"
UA = {"User-Agent": "Mozilla/5.0 (gtfs-rehost; +https://github.com/hoermalmeister/gtfs-rehost)"}
TZ = "Europe/Zagreb"
report, alerts = [], []


def log(*a):
    print(*a, flush=True)
    report.append(" ".join(str(x) for x in a))


# ------------------------------------------------------------------ io

def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def write_csv(feed, name, fields, rows):
    b = io.StringIO()
    w = csv.DictWriter(b, fieldnames=fields, lineterminator="\n", extrasaction="ignore")
    w.writeheader()
    w.writerows(rows)
    with open(os.path.join(feed, name), "w", encoding="utf-8", newline="") as f:
        f.write(b.getvalue())


def load_json(feed, name, default=None):
    p = os.path.join(feed, name)
    if not os.path.exists(p):
        return default
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def save_json(feed, name, data):
    with open(os.path.join(feed, name), "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
        f.write("\n")


# ------------------------------------------------------------- timetables

def norm_name(s):
    s = re.sub(r'\s+', ' ', s.strip())
    s = re.sub(r'\(\s+', '(', s)
    s = re.sub(r'\s+\)', ')', s)
    s = re.sub(r'\s*/\s*', '/', s)
    s = re.sub(r'\.\s+(?=[a-zčćšžđ])', '.', s)  # "želj. st." -> "želj.st."
    return s.upper()


def parse_timetable(text):
    """-> list of tables {title, dir, period[], days[], stops[(name, [cells])]}"""
    tables, cur = [], None
    for raw in text.splitlines():
        line = raw.split("#", 1)[0].rstrip() if not raw.lstrip().startswith("#") else ""
        if not line.strip():
            continue
        m = re.match(r'^\s*\[(.*)\]\s*$', line)
        if m:
            title = m.group(1).strip()
            d = re.search(r'\bdir=([01])\s*$', title)
            cur = {"title": re.sub(r'\s*\bdir=[01]\s*$', '', title), "dir": int(d.group(1)) if d else None,
                   "period": None, "days": None, "stops": []}
            tables.append(cur)
            continue
        if cur is None:
            continue  # header lines (line:, name:) are informative only
        parts = [p.strip() for p in line.split("|")]
        key, vals = parts[0], parts[1:]
        if key.lower() == "period":
            cur["period"] = vals
        elif key.lower() == "days":
            cur["days"] = vals
        elif key.lower() in ("header", "color", "note"):
            cur[key.lower()] = vals
        else:
            cur["stops"].append((key, vals))
    for t in tables:
        n = len(t["days"] or [])
        if not n:
            raise ValueError(f"table {t['title']!r}: no 'days' row")
        t["period"] = (t["period"] or []) + [""] * n
        t["period"] = t["period"][:n]
        for i, (name, vals) in enumerate(t["stops"]):
            if len(vals) > n:
                raise ValueError(f"table {t['title']!r}, {name}: {len(vals)} cells, {n} columns")
            t["stops"][i] = (name, vals + [""] * (n - len(vals)))
    return tables


def format_timetable(line, info, tables):
    out = [f"# Linija {line} – {info.get('name', '')}",
           f"# zdroj: {info.get('pdf', '')} (likaline.hr)",
           "# formát: viz .github/scripts/build_likaline.py", ""]
    for t in tables:
        stops = t["stops"]
        width = max([len(s) for s, _ in stops] + [6])
        n = len(t["days"])
        cw = [max([len(t["days"][k]), len(t["period"][k]) if any(t["period"]) else 0, 5] +
                  [len(v[k]) for _, v in stops]) for k in range(n)]

        def row(label, vals):
            return (label.ljust(width) + " | " + " | ".join(v.ljust(cw[k]) for k, v in enumerate(vals))).rstrip()
        title = t["title"] + (f" dir={t['dir']}" if t.get("dir") is not None else "")
        out.append(f"[{title}]")
        if any(t["period"]):
            out.append(row("period", t["period"]))
        out.append(row("days", t["days"]))
        for s, v in stops:
            out.append(row(s, [x or "-" for x in v]))
        out.append("")
    return "\n".join(out)


def apply_swaps(tables, rules, line=""):
    """fixes.json "swap": stops printed in the wrong order in the PDF; the stop names are reordered,
    the times stay in their rows.
      ["X", "Y"]                      where row X is directly followed by row Y -> Y, X
      [["A", "X", "Y"], ["A", "Y", "X"]]  consecutive rows A, X, Y -> A, Y, X (neighbours make it specific)"""
    for rule in rules:
        if all(isinstance(r, str) for r in rule):
            old, new = [rule[0], rule[1]], [rule[1], rule[0]]
        else:
            old, new = rule
        old, new = [norm_name(x) for x in old], [norm_name(x) for x in new]
        if sorted(old) != sorted(new):
            raise ValueError(f"fixes.json, linka {line}: {old} a {new} nemají stejné zastávky")
        hit, n = 0, len(old)
        for t in tables:
            st = t["stops"]
            for i in range(len(st) - n + 1):
                if [norm_name(x[0]) for x in st[i:i + n]] == old:
                    names = {norm_name(x[0]): x[0] for x in st[i:i + n]}
                    st[i:i + n] = [(names[nm], cells) for nm, (_, cells) in zip(new, st[i:i + n])]
                    hit += 1
        if not hit:
            alerts.append(f"Linka {line}: oprava pořadí {' - '.join(old)} z fixes.json už v jízdním řádu nesedí "
                          f"(změnilo se PDF?) – zkontroluj fixes.json.")


# --------------------------------------------------- draft -> timetable

def header_code(h):
    """RADNI DAN -> R, SUBOTA -> S, NEDJELJA I BLAGDAN -> N, PONEDJELJAK, SRIJEDA I PETAK -> 135 ..."""
    u = h.upper()
    if not u.strip():
        return None
    if "SVAKODNEV" in u:
        return "RSN"
    wd = [(r'PONEDJELJ', "1"), (r'UTOR', "2"), (r'SRIJED', "3"), (r'ČETVRT|CETVRT', "4"), (r'PETAK|PETK', "5")]
    digits = "".join(d for rx, d in wd if re.search(rx, u))
    letters = ""
    if re.search(r'RADN', u):
        letters += "R"
    if re.search(r'SUBOT', u):
        letters += "S"
    if re.search(r'(?<!PO)NEDJELJ|BLAGDAN', u):
        letters += "N"
    if digits:
        if "N" in letters:
            digits += "7"
        return "".join(sorted(set(digits)))
    return letters or None


def draft_to_tables(draft, rules):
    """Apply a line's rules to extractor output. Returns (tables, problems)."""
    problems = []
    tables = []
    keep = rules.get("tables")  # optional list of "panel.block" to use
    for tb in draft:
        key = f"{tb['panel']}.{tb['block']}"
        if keep and key not in keep:
            continue
        days, period = [], []
        for k, col in enumerate(tb["columns"]):
            base = header_code(col.get("header", ""))
            colr = col["color"].lower()
            crules = rules.get("colors", {})
            rule = crules.get(f"{colr}|{base}", crules.get(colr))
            if rule is None and colr != "000000":
                problems.append(f"neznámá barva #{colr} (sloupec {k + 1}, tabulka {key})")
                rule = ""
            # rule: "=CODE" replaces the heading's code, otherwise flags are appended;
            # "@dd.mm.-dd.mm." sets the period
            rule, _, rper = (rule or "").partition("@")
            if rule.startswith("="):
                code = rule[1:]
            else:
                code = (base or "") + rule
                if base is None:
                    problems.append(f"neznámé záhlaví {col.get('header')!r} (sloupec {k + 1}, tabulka {key})")
            days.append(code)
            period.append(rper or col.get("period") or "")
        stops = [(s, [c["times"][i] or "-" for c in tb["columns"]]) for i, s in enumerate(tb["stops"])]
        tables.append({"title": f"{stops[0][0].title()} - {stops[-1][0].title()}", "dir": None,
                       "period": period, "days": days, "stops": stops})
    # directions: first table 0, a table going the other way 1
    if tables:
        first = tables[0]["stops"]
        for t in tables:
            same = norm_name(t["stops"][0][0]) == norm_name(first[0][0])
            t["dir"] = 0 if same else 1
    return tables, problems


# ----------------------------------------------------------- calendar

def easter(y):
    a, b, c = y % 19, y // 100, y % 100
    d, e = b // 4, b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    mo = (h + l - 7 * m + 114) // 31
    return date(y, mo, (h + l - 7 * m + 114) % 31 + 1)


def holidays(y):
    """Croatian public holidays (Zakon o blagdanima, 2020)."""
    e = easter(y)
    fixed = [(1, 1), (1, 6), (5, 1), (5, 30), (6, 22), (8, 5), (8, 15), (11, 1), (11, 18), (12, 25), (12, 26)]
    return {date(y, mo, d) for mo, d in fixed} | {e, e + timedelta(1), e + timedelta(60)}


def iso(s):
    return date.fromisoformat(s)


class Cal:
    def __init__(self, cfg, years):
        self.hol = set().union(*(holidays(y) for y in years))
        self.years = sorted((iso(a), iso(b)) for a, b in cfg["school_years"])
        self.breaks = [(iso(a), iso(b)) for a, b in cfg["breaks"]]

    def term(self, d):  # Š – nastava
        return (any(a <= d <= b for a, b in self.years) and not any(a <= d <= b for a, b in self.breaks))

    def summer(self, d):  # L – between the end of one school year and the start of the next
        for k, (a, b) in enumerate(self.years):
            if a <= d <= b:
                return False
        prev = [b for a, b in self.years if b < d]
        if not prev:
            return False
        nxt = [a for a, b in self.years if a > d]
        if nxt:
            return d < min(nxt)
        # next school year not configured yet: assume it starts on the first Monday of September
        y = max(prev).year
        sept = date(y, 9, 1)
        start = sept + timedelta((7 - sept.weekday()) % 7)
        return d < start

    def term_runs(self, term, d):
        letters = re.sub(r'[\d]', '', term)
        digits = {int(x) - 1 for x in re.findall(r'[1-7]', term)}
        wd, hol = d.weekday(), d in self.hol
        base = {"R": wd < 5 and not hol, "S": wd == 5 and not hol, "N": wd == 6 or hol}
        main = [x for x in letters if x in base]
        unknown = [x for x in letters if x not in base and x not in "ŠPLG"]
        if unknown:
            raise ValueError(f"unknown day code {term!r}")
        if main:
            ok = any(base[x] for x in main)
            if digits:
                ok = ok and wd in digits
        elif digits:
            ok = wd in digits and (not hol or wd == 6)
        else:
            ok = True
        if "Š" in letters:
            ok = ok and self.term(d)
        if "P" in letters:
            ok = ok and not self.term(d)
        if "L" in letters:
            ok = ok and self.summer(d)
        if "G" in letters:
            ok = ok and not self.summer(d)
        return ok

    def runs(self, code, d):
        return any(self.term_runs(t.strip(), d) for t in code.replace(" ", "").split("+") if t.strip())


def parse_period(p):
    """'01.01.-02.07./31.08.-31.12.' -> [((1,1),(7,2)), ((8,31),(12,31))]"""
    out = []
    for part in re.split(r'[/,;]', p or ""):
        m = re.match(r'^\s*(\d{1,2})\.(\d{1,2})\.?\s*[-–]\s*(\d{1,2})\.(\d{1,2})\.?\s*$', part)
        if m:
            a, b, c, d = map(int, m.groups())
            out.append(((b, a), (d, c)))
        elif part.strip():
            raise ValueError(f"bad period {p!r}")
    return out


def in_period(ranges, d):
    if not ranges:
        return True
    md = (d.month, d.day)
    for a, b in ranges:
        if a <= b and a <= md <= b:
            return True
        if a > b and (md >= a or md <= b):  # over new year (05.11.-09.04.)
            return True
    return False


# --------------------------------------------------------------- times

def secs(t):
    h, m = t.split(":")
    return int(h) * 3600 + int(m) * 60


def gtime(s):
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:00"


def cell_times(c):
    c = c.strip()
    if not c or re.fullmatch(r'[-–—]+', c):
        return None
    m = re.fullmatch(r'(\d{1,2}[:.]\d{2})(?:\s*/\s*(\d{1,2}[:.]\d{2}))?', c)
    if not m:
        raise ValueError(f"bad time {c!r}")
    a = m.group(1).replace(".", ":")
    b = (m.group(2) or m.group(1)).replace(".", ":")
    return secs(a), secs(b)


def service_id(code, period):
    s = re.sub(r'[^0-9A-Za-zŠ+]', '', code).replace("Š", "SK").replace("+", "_")
    if period:
        s += "_" + "_".join(f"{a[1]:02d}{a[0]:02d}{b[1]:02d}{b[0]:02d}" for a, b in parse_period(period))
    return s


# ---------------------------------------------------------------- build

def build(feed):
    lines = load_json(feed, "lines.json")
    stops = read_csv(os.path.join(feed, "stops.txt"))
    sname = {s["stop_id"]: s["stop_name"] for s in stops}
    smap = load_json(feed, "stops_map.json", {})
    cfg = load_json(feed, "calendar.json")
    fares = load_json(feed, "fares.json")
    fixes = load_json(feed, "fixes.json", {})

    def stop_id(line, name):
        n = norm_name(name)
        return smap.get(f"{line}|{n}") or smap.get(n)

    routes, trips, st, codes = [], [], [], {}
    missing, bad = set(), set()
    for line, info in lines.items():
        path = os.path.join(feed, "timetables", f"{line}.txt")
        if not os.path.exists(path):
            alerts.append(f"Linka {line}: chybí timetables/{line}.txt")
            continue
        with open(path, encoding="utf-8") as f:
            tables = parse_timetable(f.read())
        apply_swaps(tables, fixes.get("swap", {}).get(line, []), line)
        rid = line
        routes.append({"route_id": rid, "agency_id": "LIKALINE", "route_short_name": line,
                       "route_long_name": info.get("name", ""), "route_type": "3",
                       "route_color": info.get("color", "1E8FCE"), "route_text_color": info.get("text_color", "FFFFFF"),
                       "route_url": BASE})
        first = None
        tcount = 0
        for ti, t in enumerate(tables):
            ids = []
            for name, _ in t["stops"]:
                sid = stop_id(line, name)
                if not sid:
                    missing.add(norm_name(name))
                elif sid not in sname:
                    bad.add(sid)
                ids.append(sid)
            if first is None:
                first = ids
            d = t["dir"] if t["dir"] is not None else (0 if ids[0] == first[0] else 1)
            for k in range(len(t["days"])):
                seq, split = [], False
                for (name, cells), sid in zip(t["stops"], ids):
                    v = cell_times(cells[k])
                    if v and v[1] - v[0] > 5 * 60:
                        # "11:50/12:20" with a long stop: the bus makes a detour in between
                        # (line 20: Novalja 11:50 -> Stara Novalja 12:04 -> Novalja 12:20)
                        seq += [(v[0], v[0], sid, name), (v[1], v[1], sid, name)]
                        split = True
                    elif v:
                        seq.append((v[0], v[1], sid, name))
                if split:
                    seq.sort(key=lambda x: x[0])
                    merged = []
                    for x in seq:  # the two visits stay together if nothing lies between them
                        if merged and merged[-1][2] == x[2]:
                            merged[-1] = (merged[-1][0], x[1], x[2], x[3])
                        else:
                            merged.append(x)
                    seq = merged
                if len(seq) < 2:
                    continue
                # times over midnight and sanity check
                fixed, last = [], -1
                for a, b, sid, name in seq:
                    while a < last - 6 * 3600:
                        a += 86400
                    while b < a:
                        b += 86400
                    if a < last:
                        raise ValueError(f"linka {line}, {t['title']!r}, sloupec {k + 1}: čas {gtime(a)} "
                                         f"({name}) je dřív než předchozí")
                    fixed.append((a, b, sid))
                    last = b
                code, period = t["days"][k], t["period"][k]
                parse_period(period)
                svc = service_id(code, period)
                codes[svc] = (code, period)
                tcount += 1
                tid = f"{line}-{d}-{tcount}"
                trips.append({"route_id": rid, "service_id": svc, "trip_id": tid, "direction_id": str(d),
                              "trip_headsign": sname.get(fixed[-1][2], ""), "_dep": fixed[0][0]})
                for n, (a, b, sid) in enumerate(fixed, 1):
                    st.append({"trip_id": tid, "arrival_time": gtime(a), "departure_time": gtime(b),
                               "stop_id": sid or "", "stop_sequence": str(n), "timepoint": "1"})
    if missing or bad:
        if missing:
            alerts.append("Neznámé zastávky – doplň do likaline/stops_map.json (a stops.txt):\n" +
                          "\n".join(f"- `{n}`" for n in sorted(missing)))
        if bad:
            alerts.append("stop_id ze stops_map.json chybí ve stops.txt: " + ", ".join(sorted(bad)))
        raise SystemExit("unmapped stops")

    # nicer trip ids: line-direction-departure
    seen = {}
    rename = {}
    for t in sorted(trips, key=lambda t: (t["route_id"], t["direction_id"], t["_dep"], t["service_id"])):
        base = f"{t['route_id']}-{t['direction_id']}-{gtime(t['_dep'])[:5].replace(':', '')}"
        seen[base] = seen.get(base, 0) + 1
        new = base if seen[base] == 1 else f"{base}-{seen[base]}"
        rename[t["trip_id"]] = new
    for t in trips:
        t["trip_id"] = rename[t["trip_id"]]
    for r in st:
        r["trip_id"] = rename[r["trip_id"]]
    trips.sort(key=lambda t: (t["route_id"], t["trip_id"]))

    # ---- calendar
    today = date.today()
    start = today - timedelta(days=1)
    years = sorted(iso(b) for a, b in cfg["school_years"])
    end = date(years[-1].year, 8, 31)
    if end - start < timedelta(days=60):
        alerts.append("Školní kalendář v likaline/calendar.json končí "
                      f"{years[-1]} – doplň další školní rok (feed je zatím jen do {end}).")
    if end <= start:
        end = start + timedelta(days=60)
    cal = Cal(cfg, range(start.year, end.year + 2))
    days = [start + timedelta(k) for k in range((end - start).days + 1)]
    calendar, cdates = [], []
    for svc, (code, period) in sorted(codes.items()):
        rng = parse_period(period)
        on = {d for d in days if in_period(rng, d) and cal.runs(code, d)}
        if not on:
            log(f"service {svc}: no days in {start}..{end}")
        mask = []
        for wd in range(7):
            ds = [d for d in days if d.weekday() == wd]
            mask.append("1" if sum(d in on for d in ds) * 2 > len(ds) else "0")
        calendar.append(dict(zip(["service_id", "monday", "tuesday", "wednesday", "thursday", "friday",
                                  "saturday", "sunday", "start_date", "end_date"],
                                 [svc, *mask, start.strftime("%Y%m%d"), end.strftime("%Y%m%d")])))
        for d in days:
            if (mask[d.weekday()] == "1") != (d in on):
                cdates.append({"service_id": svc, "date": d.strftime("%Y%m%d"),
                               "exception_type": "1" if d in on else "2"})

    # ---- fares (v2 areas + v1 zones, both from stops.txt zone_id)
    zones = fares["zones"]
    used = {r["stop_id"] for r in st}
    nozone = sorted(s["stop_id"] for s in stops if s["stop_id"] in used and s.get("zone_id") not in zones)
    if nozone:
        alerts.append("Zastávky bez platné zóny (zone_id ve stops.txt): " + ", ".join(nozone))
    prods = fares["single_ticket"]
    def nzones(a, b):
        if a == b:
            return 1
        return fares["zones_between"].get(f"{a}-{b}") or fares["zones_between"].get(f"{b}-{a}") or len(zones)
    def product(n):
        return "jednokratna_sve" if n >= fares.get("all_zones_from", 3) else f"jednokratna_{n}z"
    write_csv(feed, "areas.txt", ["area_id", "area_name"],
              [{"area_id": z, "area_name": v} for z, v in zones.items()])
    write_csv(feed, "stop_areas.txt", ["area_id", "stop_id"],
              [{"area_id": s["zone_id"], "stop_id": s["stop_id"]} for s in stops if s.get("zone_id") in zones])
    write_csv(feed, "fare_media.txt", ["fare_media_id", "fare_media_name", "fare_media_type"],
              [{"fare_media_id": "papirna", "fare_media_name": "Papirnata karta (kod vozača)", "fare_media_type": "1"}])
    write_csv(feed, "fare_products.txt", ["fare_product_id", "fare_product_name", "fare_media_id", "amount", "currency"],
              [{"fare_product_id": pid, "fare_product_name": p["name"], "fare_media_id": "papirna",
                "amount": f"{p['price']:.2f}", "currency": "EUR"} for pid, p in prods.items()])
    flr, fa, fr = [], [], []
    for a in zones:
        for b in zones:
            flr.append({"leg_group_id": f"{a}-{b}", "from_area_id": a, "to_area_id": b,
                        "fare_product_id": product(nzones(a, b))})
            fr.append({"fare_id": product(nzones(a, b)), "origin_id": a, "destination_id": b})
    write_csv(feed, "fare_leg_rules.txt", ["leg_group_id", "from_area_id", "to_area_id", "fare_product_id"], flr)
    for pid, p in prods.items():
        fa.append({"fare_id": pid, "price": f"{p['price']:.2f}", "currency_type": "EUR", "payment_method": "0",
                   "transfers": "0", "agency_id": "LIKALINE"})
    write_csv(feed, "fare_attributes.txt", ["fare_id", "price", "currency_type", "payment_method", "transfers",
                                            "agency_id"], fa)
    write_csv(feed, "fare_rules.txt", ["fare_id", "origin_id", "destination_id"], fr)

    # ---- write
    write_csv(feed, "routes.txt", list(routes[0]), sorted(routes, key=lambda r: (
        int(re.match(r'\d+', r["route_id"]).group()), r["route_id"])))
    write_csv(feed, "trips.txt", ["route_id", "service_id", "trip_id", "trip_headsign", "direction_id"], trips)
    write_csv(feed, "stop_times.txt", list(st[0]), st)
    write_csv(feed, "calendar.txt", list(calendar[0]), calendar)
    write_csv(feed, "calendar_dates.txt", ["service_id", "date", "exception_type"], cdates)
    write_csv(feed, "feed_info.txt", ["feed_publisher_name", "feed_publisher_url", "feed_lang", "feed_version",
                                      "feed_start_date", "feed_end_date", "feed_contact_email"],
              [{"feed_publisher_name": "Petr Novak", "feed_publisher_url": "https://github.com/hoermalmeister/gtfs-rehost",
                "feed_lang": "hr", "feed_version": today.isoformat(), "feed_start_date": start.strftime("%Y%m%d"),
                "feed_end_date": end.strftime("%Y%m%d"), "feed_contact_email": "novakp@wo.cz"}])
    files = ["agency.txt", "stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt",
             "calendar_dates.txt", "feed_info.txt", "areas.txt", "stop_areas.txt", "fare_media.txt",
             "fare_products.txt", "fare_leg_rules.txt", "fare_attributes.txt", "fare_rules.txt", "LICENSE.txt"]
    with zipfile.ZipFile(os.path.join(feed, "likaline.zip"), "w", zipfile.ZIP_DEFLATED) as z:
        for n in files:
            p = os.path.join(feed, n)
            if os.path.exists(p):
                zi = zipfile.ZipInfo(n, date_time=(2020, 1, 1, 0, 0, 0))  # stable zip -> no empty commits
                zi.compress_type = zipfile.ZIP_DEFLATED
                with open(p, "rb") as f:
                    z.writestr(zi, f.read())
    nocoord = [s["stop_id"] for s in stops if s["stop_id"] in used and not s.get("stop_lat")]
    log(f"{len(routes)} routes, {len(trips)} trips, {len(st)} stop_times, {len(used)} stops, {start}..{end}")
    if nocoord:
        log(f"{len(nocoord)} stops without coordinates")
    unused = sorted(set(sname) - used)
    if unused:
        log("stops without service:", ", ".join(unused))


# --------------------------------------------------------------- update

def sha(b):
    return hashlib.sha256(b).hexdigest()


def fetch_index(session):
    """-> (html, [(line, name, pdf_url)], other_urls{kind: url})"""
    r = session.get(INDEX, timeout=60)
    r.raise_for_status()
    html = r.text
    secs_ = []
    for m in re.finditer(r'class="toggle-title">\s*Linija\s+([0-9]+[A-Za-z]?)\s*:\s*([^<]*)</a>(.*?)</section>',
                         html, re.S):
        pdf = re.search(r'href="([^"]+?\.pdf)(?:\?[^"]*)?"', m.group(3))
        if pdf:
            secs_.append((m.group(1).upper(), re.sub(r'\s*-\s*', ' - ', m.group(2).strip()), pdf.group(1)))
    other = {}
    for kind, rx in (("cjenik", r'content/price_list/pdf/[^"?]+\.pdf'), ("mapa", r'content/route_map/pdf/[^"?]+\.pdf')):
        m = re.search(rx, html)
        if m:
            other[kind] = BASE + m.group(0)
    return html, secs_, other


def update(feed):
    import requests
    import likaline_pdf
    s = requests.Session()
    s.headers.update(UA)
    lines = load_json(feed, "lines.json")
    sources = load_json(feed, "sources.json", {"pdf": {}, "other": {}})
    html, secs_, other = fetch_index(s)
    if not secs_:
        raise SystemExit("no timetables found on " + INDEX)
    log(f"index: {len(secs_)} lines")
    import tempfile
    tmp = tempfile.mkdtemp(prefix="likaline-")

    online = {line for line, _, _ in secs_}
    for line in sorted(set(lines) - online):
        alerts.append(f"Linka {line} už na likaline.hr není – zvaž odstranění z lines.json a timetables/.")
    pdf_lines = {}
    for line, name, url in secs_:
        pdf_lines.setdefault(url, []).append((line, name))

    changed_any = False
    for url, lns in pdf_lines.items():
        fname = url.rsplit("/", 1)[-1]
        r = s.get(url, timeout=120)
        r.raise_for_status()
        h = sha(r.content)
        path = os.path.join(tmp, fname)
        with open(path, "wb") as f:
            f.write(r.content)
        key = ",".join(l for l, _ in lns)
        old = sources["pdf"].get(key, {})
        new_lines = [l for l, _ in lns if l not in lines]
        for l, name in lns:
            if l in lines and lines[l].get("pdf") != fname:
                log(f"line {l}: pdf renamed {lines[l].get('pdf')} -> {fname}")
                lines[l]["pdf"] = fname
            if l in lines and name and lines[l].get("name") != name:
                log(f"line {l}: name {lines[l].get('name')!r} -> {name!r}")
                lines[l]["name"] = name
        if old.get("sha256") == h and not new_lines:
            continue
        changed_any = True
        log(f"{fname} ({key}): changed")
        try:
            draft = likaline_pdf.extract(path)
        except Exception as e:  # noqa: BLE001
            draft = []
            log(f"{fname}: extraction failed: {e}")
        draft_txt = likaline_pdf.to_text(draft, fname)
        sources["pdf"][key] = {"file": fname, "sha256": h, "status": "manual"}
        if new_lines:
            alerts.append(f"Nová linka {', '.join(new_lines)} ({fname}) – doplň do lines.json a timetables/. "
                          f"Návrh z PDF:\n```\n{draft_txt}```")
            continue
        auto = [l for l, _ in lns if lines[l].get("auto")]
        if len(lns) == 1 and auto:
            l = lns[0][0]
            tables, problems = draft_to_tables(draft, lines[l])
            problems += check_tables(feed, l, tables)
            if problems:
                alerts.append(f"Linka {l}: nový jízdní řád ({fname}) se nepodařilo převzít automaticky – "
                              f"ponechán starý.\n" + "\n".join(f"- {p}" for p in problems) +
                              f"\n\nNávrh z PDF:\n```\n{draft_txt}```")
                sources["pdf"][key]["status"] = "auto-failed"
                continue
            tpath = os.path.join(feed, "timetables", f"{l}.txt")
            new_txt = format_timetable(l, lines[l], tables)
            old_txt = open(tpath, encoding="utf-8").read() if os.path.exists(tpath) else ""
            if new_txt.strip() == old_txt.strip():
                log(f"line {l}: new PDF, same timetable")
            else:
                with open(tpath, "w", encoding="utf-8") as f:
                    f.write(new_txt)
                log(f"line {l}: timetable updated automatically")
                alerts.append(f"Linka {l}: jízdní řád aktualizován automaticky z {fname} – zkontroluj diff v commitu.")
            sources["pdf"][key]["status"] = "auto"
        else:
            alerts.append(f"Linka {key}: změněný jízdní řád ({fname}) – linka se udržuje ručně "
                          f"(timetables/{lns[0][0]}.txt). Návrh z PDF:\n```\n{draft_txt}```")
    for kind, url in other.items():
        r = s.get(url, timeout=120)
        r.raise_for_status()
        h = sha(r.content)
        if sources["other"].get(kind, {}).get("sha256") != h:
            sources["other"][kind] = {"file": url.rsplit("/", 1)[-1], "sha256": h}
            if kind == "cjenik":
                alerts.append(f"Nový ceník na likaline.hr ({url}) – zkontroluj likaline/fares.json.")
            else:
                alerts.append(f"Nová mapa linek ({url}) – zkontroluj zóny/zastávky.")
    save_json(feed, "lines.json", lines)
    save_json(feed, "sources.json", sources)
    if not changed_any:
        log("no timetable changes")


def check_tables(feed, line, tables):
    smap = load_json(feed, "stops_map.json", {})
    probs = []
    for t in tables:
        for name, _ in t["stops"]:
            n = norm_name(name)
            if not (smap.get(f"{line}|{n}") or smap.get(n)):
                probs.append(f"neznámá zastávka `{n}`")
        for k in range(len(t["days"])):
            last = -1
            for name, cells in t["stops"]:
                try:
                    v = cell_times(cells[k])
                except ValueError as e:
                    probs.append(str(e))
                    continue
                if v:
                    a = v[0] if v[0] >= last - 6 * 3600 else v[0] + 86400
                    if a < last:
                        probs.append(f"{t['title']}, sloupec {k + 1}: čas u {name} jde zpět")
                    last = max(a, v[1])
            try:
                Cal({"school_years": [], "breaks": []}, [2026]).runs(t["days"][k], date(2026, 1, 5))
            except ValueError as e:
                probs.append(str(e))
    return sorted(set(probs))


# ----------------------------------------------------------------- main

def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "build"
    feed = sys.argv[2] if len(sys.argv) > 2 else "likaline"
    try:
        if cmd == "draft":
            import likaline_pdf
            lines = load_json(feed, "lines.json", {})
            pdf = sys.argv[3]
            line = next((l for l, v in lines.items() if v.get("pdf") == os.path.basename(pdf)), None)
            draft = likaline_pdf.extract(pdf)
            if line and lines[line].get("auto"):
                tables, problems = draft_to_tables(draft, lines[line])
                print(format_timetable(line, lines[line], tables))
                for p in problems + check_tables(feed, line, tables):
                    print("PROBLEM:", p)
            else:
                print(likaline_pdf.to_text(draft, pdf))
            return
        if cmd == "update":
            update(feed)
        build(feed)
    finally:
        if cmd != "draft":
            with open("likaline_report.txt", "w", encoding="utf-8") as f:
                f.write("\n".join(report[-60:]))
            if alerts:
                with open("likaline_alert.txt", "w", encoding="utf-8") as f:
                    f.write("\n\n".join(alerts))


if __name__ == "__main__":
    main()
