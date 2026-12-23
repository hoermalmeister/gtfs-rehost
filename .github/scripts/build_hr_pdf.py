#!/usr/bin/env python3
"""GTFS from the PDF timetables of Croatian county bus operators on the Arriva web
platform: Lika Line (likaline.hr, Ličko-senjska županija), AureaBus (aureabus.hr,
Požeško-slavonska županija).  Everything feed-specific is in <feed>/feed.json.

The operators publish only PDF timetables (each one laid out a bit differently,
service rules given by colours, asterisks and footnotes).  So the feed is built in
two steps:

1. update – downloads the index page, finds the timetable PDF of every line, the
   price list and the route map, and compares their SHA-256 with sources.json.
   A changed PDF of a line marked "auto" in lines.json is re-read with
   hr_pdf_timetable.py and turned into <feed>/timetables/<line>.txt using the
   line's rules; if anything is unclear (unknown colour or footnote, unknown stop,
   times going backwards ...) the old timetable is kept and an alert is raised.
   Changes of "manual" lines, new/removed lines and a new price list only raise
   an alert (with the draft extracted from the new PDF attached).
   With distance fares, missing road distances between stops are computed (OSRM).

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
  feed.json         operator: web, agency, zip name, colours
  fares.json        prices: "type": "zones" (zones + zone counts) or "distance" (km brackets)
  distances.json    distance fares: road km between neighbouring stops ("src": "ručně" = keep)
  agency.txt, LICENSE.txt

Timetable format (one file per line, '|' separated, '#' comments):
  [Otočac - Gospić]                 table title (free text), optional "dir=0/1" at the end
  period | | 03.07.-30.08. |        optional, empty = whole year; dd.mm.-dd.mm. joined by '/'
  days   | R | R | S | N            service, see below
  OTOČAC | 5:55 | 6:45 | ...        stops; '-' or empty = does not stop; "11:50/12:20" = arr/dep,
                                    "~12:34" = approximate time (timepoint 0)
                                    name ending in '*' = stops on request (pickup/drop_off_type 3),
                                    '@' = only when booked by phone (type 2)

Day codes: R workdays (Mon–Fri except holidays), S Saturday, N Sunday and holidays,
digits 1–7 = weekdays (holidays excluded except Sunday), letters + digits = digits
narrow the letters.  Flags: Š school term (nastava, without school breaks),
P outside school term, L summer holidays (ljetni odmor učenika), G school year
(not summer).  '+' joins alternatives: "R+SL" = workdays, and Saturdays in summer.

Usage:
  build_hr_pdf.py update <feed>          download + refresh timetables, then build
  build_hr_pdf.py build <feed>           build only
  build_hr_pdf.py draft <feed> file.pdf  print the draft of a PDF (with the line's rules)
  build_hr_pdf.py distances <feed>       only compute missing road distances
"""
import csv
import hashlib
import io
import json
import math
import os
import re
import sys
import zipfile
from urllib.parse import urljoin
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

CFG = {}  # <feed>/feed.json


def site():
    return CFG["base"]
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
           f"# zdroj: {info.get('pdf', '')} ({CFG.get('base', '')})",
           "# formát: viz .github/scripts/build_hr_pdf.py", ""]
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
    split = rules.get("split", {})  # "panel.block": row – two tables printed without a gap
    parts = []
    for tb in draft:
        key = f"{tb['panel']}.{tb['block']}"
        if key in split:
            n = split[key]
            for rows in (slice(0, n), slice(n, None)):
                parts.append(dict(tb, stops=tb["stops"][rows],
                                  columns=[dict(c, times=c["times"][rows]) for c in tb["columns"]]))
        else:
            parts.append(tb)
    for tb in parts:
        key = f"{tb['panel']}.{tb['block']}"
        if keep and key not in keep:
            continue
        days, period = [], []
        use_marks = "marks" in rules or CFG.get("marks")
        for k, col in enumerate(tb["columns"]):
            base = header_code(col.get("header", ""))
            if base == "N" and rules.get("sunday"):
                base = rules["sunday"]  # "7": the line does not run on public holidays
            if use_marks:
                # footnote asterisks (AureaBus); colours only repeat them
                mark = col.get("mark", "")
                mrules = {"*": "Š", **rules.get("marks", {})}
                rule = mrules.get(f"{mark}|{base}", mrules.get(mark))
                if mark.endswith("?"):
                    problems.append(f"sloupec {k + 1}, tabulka {key}: časy mají různé hvězdičky")
                    rule = ""
                elif mark and rule is None:
                    problems.append(f"neznámá poznámka {mark} (sloupec {k + 1}, tabulka {key})")
                    rule = ""
            else:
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
        # operator's exceptions: "no_service": days without any bus; "as_day": {"2026-12-24": "S"} – the day
        # runs as a Saturday ("S"), Sunday/holiday ("N") or workday ("R") whatever it is in the calendar
        self.none = {iso(x) for x in cfg.get("no_service", [])}
        self.as_day = {iso(k): v for k, v in cfg.get("as_day", {}).items() if not k.startswith("_")}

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
        if d in self.none:
            return False
        wd, hol = d.weekday(), d in self.hol
        if d in self.as_day:
            wd, hol = {"R": (0, False), "S": (5, False), "N": (6, True)}[self.as_day[d]]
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


def apply_detours(tables, detours, line):
    """detours.json – výluky (temporary diversions), e.g.
    {"dc38": {"from": "2026-10-26", "to": "2027-05-15", "lines": ["23", "24"],
              "windows": [["8:00", "12:30"], ["13:30", "17:00"]],
              "replace": [{"old": ["KUZMICA II", "SREDNJE SELO", "VIŠKOVCI", "BLACKO"],
                           "new": [["KUZMICA II", 0], ["JAKŠIĆ I", 6], ["BLACKO", 17]]}]}}
    A column that serves the "old" stops one after another (or in reverse order), with any of their times
    inside one of the windows, gets a copy for the dates from..to that serves the "new" stops instead
    (minutes after the first one); the times after the section move by the extra minutes and are marked
    approximate.  The original column no longer runs on those dates."""
    def fmt(x, approx=True):
        x %= 86400
        return f"{'~' if approx else ''}{x // 3600}:{x % 3600 // 60:02d}"

    def shift(c, dt):
        v = cell_times(c)
        if v is None or v == "a" or not dt:
            return c
        a, b = v
        return fmt(a + dt) if a == b else f"~{fmt(a + dt, False)}/{fmt(b + dt, False)}"

    for name, dv in detours.items():
        if name.startswith("_") or line not in dv.get("lines", []):
            continue
        a, b = iso(dv["from"]), iso(dv["to"])
        rng = f"{a:%d.%m.%Y}-{b:%d.%m.%Y}"
        wins = [(secs(x), secs(y)) for x, y in dv.get("windows", [["0:00", "23:59"]])]
        for t in tables:
            for rep in dv["replace"]:
                for rev in (False, True):
                    old = [norm_name(x) for x in rep["old"]]
                    new = [(norm_name(x), int(m)) for x, m in rep["new"]]
                    if rev:
                        old = old[::-1]
                        tot = new[-1][1]
                        new = [(x, tot - m) for x, m in new[::-1]]
                    rows = [norm_name(n) for n, _ in t["stops"]]
                    n0 = len(t["days"])
                    for k in range(n0):
                        served = [i for i, (_, cells) in enumerate(t["stops"]) if cell_times(cells[k]) is not None]
                        names = [rows[i] for i in served]
                        pos = next((j for j in range(len(names) - len(old) + 1)
                                    if names[j:j + len(old)] == old), None)
                        if pos is None:
                            continue
                        idx = served[pos:pos + len(old)]
                        tv = [cell_times(t["stops"][i][1][k]) for i in idx]
                        if any(v == "a" for v in (tv[0], tv[-1])):
                            raise ValueError(f"výluka {name}, linka {line}: první a poslední zastávka úseku musí mít čas")
                        if not any(w0 <= v[0] % 86400 <= w1 for v in tv if v != "a" for w0, w1 in wins):
                            continue
                        # rows for the new stops (inserted after the previous stop of the diversion)
                        prev = idx[0]
                        for nm, _ in new[1:-1]:
                            cand = [i for i in range(idx[0] + 1, idx[-1]) if norm_name(t["stops"][i][0]) == nm]
                            if cand:
                                if cand[0] <= prev:
                                    raise ValueError(f"výluka {name}, linka {line}: {nm} je v řádcích na špatném místě")
                                prev = cand[0]
                                continue
                            disp = next((n for n, _ in t["stops"] if norm_name(n) == nm), None) or nm
                            t["stops"].insert(prev + 1, (disp, [""] * len(t["days"])))
                            idx = [i + 1 if i > prev else i for i in idx]
                            prev += 1
                        rows = [norm_name(n) for n, _ in t["stops"]]
                        start, end = tv[0][1], tv[-1][0]
                        if end < start:
                            end += 86400
                        dt = start + new[-1][1] * 60 - end
                        col = []
                        for i, (nm, cells) in enumerate(t["stops"]):
                            c = cells[k]
                            if i < idx[0]:
                                col.append(c)
                            elif i == idx[0]:
                                col.append(c)
                            elif i < idx[-1]:
                                m = dict(new[1:-1]).get(rows[i])
                                col.append(fmt(start + m * 60) if m is not None else "-")
                            else:
                                col.append(shift(c, dt))
                        for i, (nm, cells) in enumerate(t["stops"]):
                            cells.append(col[i])
                        t["days"].append(t["days"][k])
                        per = t["period"][k]
                        t["period"].append("/".join(x for x in (per, "&" + rng) if x))
                        t["period"][k] = "/".join(x for x in (per, "!" + rng) if x)
                        log(f"výluka {name}: linka {line} {t['title']!r} sloupec {k + 1} "
                            f"({fmt(tv[0][1], False)}) objížďkou, {dt // 60:+d} min")


def parse_period(p):
    """'01.01.-02.07./31.08.-31.12.' -> [((1,1),(7,2)), ((8,31),(12,31))]
    Parts may carry the year ('26.10.2026-15.05.2027' -> (date, date)), and a part starting with '!'
    excludes the range ('!26.10.2026-15.05.2027' -> ("!", date, date)), '&' requires it (AND)."""
    out = []
    for part in re.split(r'[/,;]', p or ""):
        part = part.strip()
        neg = part[:1] if part[:1] in "!&" and part else ""
        part = part.lstrip("!&").strip()
        m = re.match(r'^(\d{1,2})\.(\d{1,2})\.(\d{4})\.?\s*[-–]\s*(\d{1,2})\.(\d{1,2})\.(\d{4})\.?$', part)
        if m:
            a, b, c, d, e, f = map(int, m.groups())
            rng = (date(c, b, a), date(f, e, d))
            out.append((neg,) + rng if neg else rng)
            continue
        m = re.match(r'^(\d{1,2})\.(\d{1,2})\.?\s*[-–]\s*(\d{1,2})\.(\d{1,2})\.?$', part)
        if m and not neg:
            a, b, c, d = map(int, m.groups())
            out.append(((b, a), (d, c)))
        elif part:
            raise ValueError(f"bad period {p!r}")
    return out


def in_period(ranges, d):
    if any(r[0] == "!" and r[1] <= d <= r[2] for r in ranges):
        return False
    if any(r[0] == "&" and not r[1] <= d <= r[2] for r in ranges):
        return False
    inc = [r for r in ranges if r[0] not in ("!", "&")]
    if not inc:
        return True
    md = (d.month, d.day)
    for a, b in inc:
        if isinstance(a, date):
            if a <= d <= b:
                return True
            continue
        if a <= b and a <= md <= b:
            return True
        if a > b and (md >= a or md <= b):  # over new year (05.11.-09.04.)
            return True
    return False


def period_key(r):
    if r[0] in ("!", "&"):
        return f"{'X' if r[0] == '!' else 'V'}{r[1]:%Y%m%d}{r[2]:%Y%m%d}"
    a, b = r
    if isinstance(a, date):
        return f"{a:%Y%m%d}{b:%Y%m%d}"
    return f"{a[1]:02d}{a[0]:02d}{b[1]:02d}{b[0]:02d}"


# --------------------------------------------------------------- times

def secs(t):
    h, m = t.split(":")
    return int(h) * 3600 + int(m) * 60


def gtime(s):
    return f"{s // 3600:02d}:{s % 3600 // 60:02d}:00"


def cell_times(c):
    """None (does not stop), "a" (stops, time not printed – interpolated), or (arrival, departure)"""
    c = c.strip().lstrip("~")  # "~12:34": approximate time (timepoint=0)
    if not c or re.fullmatch(r'[-–—]+', c):
        return None
    if c.lower() == "a":
        return "a"
    m = re.fullmatch(r'(\d{1,2}[:.]\d{2})(?:\s*/\s*(\d{1,2}[:.]\d{2}))?', c)
    if not m:
        raise ValueError(f"bad time {c!r}")
    a = m.group(1).replace(".", ":")
    b = (m.group(2) or m.group(1)).replace(".", ":")
    return secs(a), secs(b)


def service_id(code, period):
    s = re.sub(r'[^0-9A-Za-zŠ+]', '', code).replace("Š", "SK").replace("+", "_")
    if period:
        s += "_" + "_".join(period_key(r) for r in parse_period(period))
    return s


# ---------------------------------------------------------------- build

def build(feed, compute=False):
    lines = load_json(feed, "lines.json")
    # with "osm_platforms" the timetable stops are in stations.txt and stops.txt is generated
    # from the platforms mapped in OpenStreetMap (osm_platforms.py)
    stops = read_csv(os.path.join(feed, "stations.txt" if CFG.get("osm_platforms") else "stops.txt"))
    sname = {s["stop_id"]: s["stop_name"] for s in stops}
    smap = load_json(feed, "stops_map.json", {})
    cfg = load_json(feed, "calendar.json")
    fares = load_json(feed, "fares.json") if os.path.exists(os.path.join(feed, "fares.json")) else None
    fixes = load_json(feed, "fixes.json", {})
    detours = load_json(feed, "detours.json", {})

    def stop_id(line, name):
        for n in (norm_name(name), norm_name(name.rstrip("*@ "))):
            for k in (f"{line}|{n}", n):
                if k in smap and smap[k] is None:  # null: stop not mapped yet (not in OSM) – left out
                    skipped.add(n)
                    return SKIP
            sid = smap.get(f"{line}|{n}") or smap.get(n)
            if sid:
                return sid

    def pickup_of(name):  # "Verovići*" on request, "Zelići@" booked by phone
        name = name.rstrip()
        return "2" if name.endswith("@") else "3" if name.endswith("*") else ""

    PICKUP.clear()

    routes, trips, st, codes = [], [], [], {}
    missing, bad, skipped = set(), set(), set()
    for line, info in lines.items():
        if info.get("disabled"):  # e.g. its stops are not in OSM yet
            log(f"linka {line} vynechána: {info['disabled']}")
            continue
        path = os.path.join(feed, "timetables", f"{line}.txt")
        if not os.path.exists(path):
            alerts.append(f"Linka {line}: chybí timetables/{line}.txt")
            continue
        with open(path, encoding="utf-8") as f:
            tables = parse_timetable(f.read())
        apply_swaps(tables, fixes.get("swap", {}).get(line, []), line)
        apply_detours(tables, detours, line)
        rid = line
        routes.append({"route_id": rid, "agency_id": CFG["agency_id"], "route_short_name": line,
                       "route_long_name": info.get("name", ""), "route_type": "3",
                       "route_color": info.get("color", CFG.get("route_color", "")),
                       "route_text_color": info.get("text_color", CFG.get("route_text_color", "")),
                       "route_url": site()})
        first = None
        tcount = 0
        for ti, t in enumerate(tables):
            ids, occ = [], {}
            for name, _ in t["stops"]:
                # fixes.json "repeat": a name printed on several rows that are different stops,
                # e.g. {"29|ANTUNOVAC R": {"0": ["ANTUNOVAC_II", "ANTUNOVAC_III"], "1": [...]}}
                rep = fixes.get("repeat", {}).get(f"{line}|{norm_name(name)}")
                if rep:
                    lst = rep.get(str(t["dir"] if t["dir"] is not None else ti), []) if isinstance(rep, dict) else rep
                    i = occ[name] = occ.get(name, -1) + 1
                    sid = lst[min(i, len(lst) - 1)] if lst else stop_id(line, name)
                else:
                    sid = stop_id(line, name)
                if not sid:
                    missing.add(norm_name(name))
                elif sid is SKIP:
                    pass
                elif sid not in sname:
                    bad.add(sid)
                ids.append(sid)
            if first is None:
                first = ids
            d = t["dir"] if t["dir"] is not None else (0 if ids[0] == first[0] else 1)
            for k in range(len(t["days"])):
                seq, split, approx = [], False, set()
                for (name, cells), sid in zip(t["stops"], ids):
                    if sid is SKIP:
                        continue
                    v = cell_times(cells[k])
                    if v and v != "a" and cells[k].strip().startswith("~"):
                        approx.add((sid, v[0]))
                    if v == "a":
                        seq.append((None, None, sid, name))
                    elif v and v[1] - v[0] > 5 * 60:
                        # "11:50/12:20" with a long stop: the bus makes a detour in between
                        # (line 20: Novalja 11:50 -> Stara Novalja 12:04 -> Novalja 12:20)
                        seq += [(v[0], v[0], sid, name), (v[1], v[1], sid, name)]
                        split = True
                    elif v:
                        seq.append((v[0], v[1], sid, name))
                if split or any(x[2] == y[2] for x, y in zip(seq, seq[1:])):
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
                # "a": stops without a printed time – linear between the neighbours for now
                # (osm_platforms() redoes it by distance), timepoint=0
                # "~": an approximate printed time – an anchor for interpolation, written as timepoint 0
                tps = ["0" if x[0] is None else "~" if (x[2], x[0]) in approx else "1" for x in seq]
                if any(x[0] is None for x in seq):
                    known = [i for i, x in enumerate(seq) if x[0] is not None]
                    if not known or known[0] != 0 or known[-1] != len(seq) - 1:
                        raise ValueError(f"linka {line}, {t['title']!r}, sloupec {k + 1}: "
                                         f"první a poslední zastávka musí mít čas")
                    for i0, i1 in zip(known, known[1:]):
                        t0, t1 = seq[i0][1], seq[i1][0]
                        if t1 < t0:
                            t1 += 86400
                        for i in range(i0 + 1, i1):
                            x = t0 + (t1 - t0) * (i - i0) / (i1 - i0)
                            x = int(round(x / 60.0)) * 60
                            seq[i] = (x, x, seq[i][2], seq[i][3])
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
                    fixed.append((a, b, sid, pickup_of(name)))
                    last = b
                code, period = t["days"][k], t["period"][k]
                parse_period(period)
                svc = service_id(code, period)
                codes[svc] = (code, period)
                tcount += 1
                tid = f"{line}-{d}-{tcount}"
                trips.append({"route_id": rid, "service_id": svc, "trip_id": tid, "direction_id": str(d),
                              "trip_headsign": sname.get(fixed[-1][2], ""), "_dep": fixed[0][0]})
                for n, ((a, b, sid, pk), tp) in enumerate(zip(fixed, tps), 1):
                    st.append({"trip_id": tid, "arrival_time": gtime(a), "departure_time": gtime(b),
                               "stop_id": sid or "", "stop_sequence": str(n), "timepoint": tp})  # "~" -> "0" below
                    if pk:
                        PICKUP[(tid, sid)] = pk
    if skipped:
        log("vynechané zastávky (ve stops_map.json null, chybí v OSM): " + ", ".join(sorted(skipped)))
    if missing or bad:
        if missing:
            alerts.append(f"Neznámé zastávky – doplň do {feed}/stops_map.json (a stops.txt):\n" +
                          "\n".join(f"- `{n}`" for n in sorted(missing)))
        if bad:
            alerts.append("stop_id ze stops_map.json chybí ve stops.txt: " + ", ".join(sorted(bad)))
        raise SystemExit("unmapped stops")

    if CFG.get("osm_platforms"):
        stops = osm_platforms(feed, stops, trips, st)
        sname.update({x["stop_id"]: x["stop_name"] for x in stops})
    mhd = None
    if CFG.get("mhd"):  # city buses of Požega (hr_mhd.py)
        import hr_mhd
        mhd = hr_mhd.add(feed, PLATFORMS, stops, routes, trips, st, codes, compute, log, alerts)
        sname.update({x["stop_id"]: x["stop_name"] for x in stops})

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
    for (tid, sid), pk in list(PICKUP.items()):
        del PICKUP[(tid, sid)]
        PICKUP[(rename.get(tid, tid), sid)] = pk
    trips.sort(key=lambda t: (t["route_id"], t["trip_id"]))

    # ---- calendar
    today = date.today()
    start = today - timedelta(days=1)
    years = sorted(iso(b) for a, b in cfg["school_years"])
    end = date(years[-1].year, 8, 31)
    if end - start < timedelta(days=60):
        alerts.append(f"Školní kalendář v {feed}/calendar.json končí "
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

    # ---- fares
    used = {r["stop_id"] for r in st}
    if CFG.get("osm_platforms"):
        stops = add_parent_stations(stops)
        write_csv(feed, "stops.txt", list(stops[0]), stops)
    if fares is None:  # no fare data for this feed
        fare_files = []
    elif fares.get("type", "zones") == "distance":
        if compute:
            compute_distances(feed, stops, st)
        fare_files = fares_distance(feed, fares, stops, routes, trips, st,
                                    flat=hr_mhd.fare(mhd) if mhd else None)
    elif fares.get("type") == "zone_path":
        fare_files = fares_zone_path(feed, fares, stops, routes, trips, st)
    elif fares.get("type") == "free":
        fare_files = fares_free(feed, fares, routes)
    else:
        fare_files = fares_zones(feed, fares, stops, st)

    # ---- write
    write_csv(feed, "routes.txt", list(routes[0]), sorted(routes, key=lambda r: route_sort(r["route_id"])))
    write_csv(feed, "trips.txt", ["route_id", "service_id", "trip_id", "trip_headsign", "direction_id"], trips)
    for r in st:
        if r["timepoint"] == "~":
            r["timepoint"] = "0"
    if PICKUP:
        for r in st:
            pk = PICKUP.get((r["trip_id"], r.pop("_station", r["stop_id"])), "")
            r["pickup_type"] = r["drop_off_type"] = pk
    else:
        for r in st:
            r.pop("_station", None)
    write_csv(feed, "stop_times.txt", list(st[0]), st)
    write_csv(feed, "calendar.txt", list(calendar[0]), calendar)
    write_csv(feed, "calendar_dates.txt", ["service_id", "date", "exception_type"], cdates)
    write_csv(feed, "feed_info.txt", ["feed_publisher_name", "feed_publisher_url", "feed_lang", "feed_version",
                                      "feed_start_date", "feed_end_date", "feed_contact_email"],
              [{"feed_publisher_name": "Petr Novák", "feed_publisher_url": "https://github.com/hoermalmeister/gtfs-rehost",
                "feed_lang": CFG.get("lang", "hr"), "feed_version": today.isoformat(), "feed_start_date": start.strftime("%Y%m%d"),
                "feed_end_date": end.strftime("%Y%m%d"), "feed_contact_email": "novakp@wo.cz"}])
    files = ["agency.txt", "stops.txt", "routes.txt", "trips.txt", "stop_times.txt", "calendar.txt",
             "calendar_dates.txt", "feed_info.txt"] + fare_files + ["LICENSE.txt"]
    with zipfile.ZipFile(os.path.join(feed, CFG["zip"]), "w", zipfile.ZIP_DEFLATED) as z:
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
    unused = [] if CFG.get("osm_platforms") else sorted(set(sname) - used)
    if unused:
        log("stops without service:", ", ".join(unused))


PLATFORMS = None
PICKUP = {}  # (trip_id, timetable stop id) -> pickup/drop_off_type
SKIP = object()  # stops_map.json null: a stop that is left out


def route_sort(rid):
    m = re.match(r'(\d+)', rid)
    return (0, int(m.group(1)), rid) if m else (1, 0, rid)


def osm_platforms(feed, stations, trips, st):
    """timetable stops -> OSM platforms (+ stops between them from the route relations)"""
    import osm_platforms as OP
    P = OP.Platforms(feed, stations, CFG.get("osm_network") or "hr:" + CFG["name"])
    by_trip = {}
    for r in st:
        by_trip.setdefault(r["trip_id"], []).append(r)
    tinfo = {t["trip_id"]: (t["route_id"], t["direction_id"]) for t in trips}
    line_sids = {}
    for tid, rows in by_trip.items():
        lst = line_sids.setdefault(tinfo[tid][0], [])
        for r in rows:
            if r["stop_id"] not in lst:
                lst.append(r["stop_id"])
    for line, sids in line_sids.items():
        P.match_line(line, sids)
    seqs = {}
    for tid, rows in by_trip.items():
        line, d = tinfo[tid]
        seqs[tid] = [(secs(r["arrival_time"][:5]), secs(r["departure_time"][:5]), r["stop_id"], r.get("timepoint", "1"))
                     for r in rows]
        P.collect(line, d, [P.group_of(line, x[2]) or "?" + x[2] for x in seqs[tid]])
        for x in seqs[tid]:  # pickup flags: timetable stop -> OSM stop group
            g = P.group_of(line, x[2])
            if g and (tid, x[2]) in PICKUP:
                PICKUP[(tid, g)] = PICKUP[(tid, x[2])]
    st.clear()
    for tid, seq in seqs.items():
        line, d = tinfo[tid]
        for n, (a, b, sid, tp) in enumerate(P.resolve(line, d, seq, alerts), 1):
            st.append({"trip_id": tid, "arrival_time": gtime(a), "departure_time": gtime(b),
                       "stop_id": sid, "stop_sequence": str(n), "timepoint": tp,
                       "_station": P.used[sid][1] if sid in P.used else sid})
    P.write_report()
    log(f"osm: {len(P.used)} platforms used, {sum(len(v) for v in P.extras_used.values())} extra stops "
        f"from relations, see {feed}/osm/platforms.md")
    global PLATFORMS
    PLATFORMS = P
    return P.gtfs_stops(zones=load_json(feed, "fares.json", {}).get("type", "zones") in ("zones", "zone_path"))


def merge_near_groups(groups, limit):
    """feed.json "parent_merge_m": stops (groups of platforms) closer than limit metres share one
    parent station even with different names – e.g. "Kolodvorska 63" and "Kolodvorska 76" on the
    two sides of a street, or the numbered platforms of a terminal.  A cluster never gets wider
    than 1.5 × limit.  Name: the words the names have in common at the start, else the name of
    the group with the most platforms."""
    def xy(p):
        return (float(p["stop_lon"]) * 111320 * math.cos(math.radians(float(p["stop_lat"]))),
                float(p["stop_lat"]) * 110540)
    pts = {g: [xy(p) for p in ps] for g, ps in groups.items()}

    def d(a, b):
        return min(math.dist(p, q) for p in pts[a] for q in pts[b])
    keys = sorted(groups)
    cl = {g: {g} for g in keys}
    pairs = sorted((d(a, b), a, b) for i, a in enumerate(keys) for b in keys[i + 1:]
                   if math.dist(pts[a][0], pts[b][0]) < 3 * limit)
    for dd, a, b in pairs:
        if dd > limit or cl[a] is cl[b]:
            continue
        u = cl[a] | cl[b]
        if max(math.dist(p, q) for x in u for y in u for p in pts[x] for q in pts[y]) > 1.5 * limit:
            continue
        for g in u:
            cl[g] = u
    merged, names, seen = {}, {}, set()
    for g in keys:
        c = cl[g]
        if id(c) in seen:
            continue
        seen.add(id(c))
        members = sorted(c)
        key = members[0]
        merged[key] = [p for m in members for p in groups[m]]
        if len(members) > 1:
            nm = [(groups[m][0].get("_gname") or groups[m][0]["stop_name"]) for m in members]
            words = [re.split(r"\s+", n) for n in nm]
            common = []
            for ws in zip(*words):
                if len({w.lower() for w in ws}) > 1:
                    break
                common.append(ws[0])
            name = " ".join(common).rstrip(" -,–")
            rest = [" ".join(w[len(common):]) for w in words]
            if len(name) >= 4 and all(re.fullmatch(r"\d+\w*(/\d+)?", r) for r in rest):
                name += " " + " / ".join(sorted(set(rest), key=lambda r: (len(r), r)))  # Kolodvorska 63 / 76
            if len(name) < 4:
                name = max(members, key=lambda m: (len(groups[m]), -len(m)))
                name = groups[name][0].get("_gname") or groups[name][0]["stop_name"]
            names[key] = name
    return merged, names


def add_parent_stations(stops):
    """every platform gets a parent station (location_type=1) in the centre of the platforms of
    its stop – also a stop with one platform for all directions.  Groups come from "_group"."""
    groups = {}
    for s in stops:
        if s.get("location_type", "0") in ("", "0") and s.get("_group"):
            groups.setdefault(s["_group"], []).append(s)
    names = {}
    merge_m = CFG.get("parent_merge_m")
    if merge_m:
        groups, names = merge_near_groups(groups, merge_m)
    names.update(CFG.get("parent_names", {}))
    ids = {s["stop_id"] for s in stops}
    out = []
    for g, ps in sorted(groups.items()):
        pid = f"S:{g}"
        while pid in ids:
            pid += "_"
        lat = sum(float(p["stop_lat"]) for p in ps) / len(ps)
        lon = sum(float(p["stop_lon"]) for p in ps) / len(ps)
        row = {k: "" for k in ps[0]}
        row.update({"stop_id": pid, "stop_name": names.get(g) or ps[0].get("_gname") or ps[0]["stop_name"],
                    "stop_lat": f"{lat:.7f}", "stop_lon": f"{lon:.7f}", "location_type": "1"})
        out.append(row)
        for p in ps:
            p["parent_station"] = pid
    rows = []
    for s in out + stops:
        rows.append({k: v for k, v in s.items() if not k.startswith("_")})
    rows.sort(key=lambda r: (r.get("parent_station") or r["stop_id"], r.get("location_type") != "1", r["stop_id"]))
    return rows


def fares_zones(feed, fares, stops, st):
    """Zone fares (Lika Line): price by number of zones; fares v2 areas + v1 zones from stops.txt zone_id."""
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
                   "transfers": "0", "agency_id": CFG["agency_id"]})
    write_csv(feed, "fare_attributes.txt", ["fare_id", "price", "currency_type", "payment_method", "transfers",
                                            "agency_id"], fa)
    write_csv(feed, "fare_rules.txt", ["fare_id", "origin_id", "destination_id"], fr)

    return ["areas.txt", "stop_areas.txt", "fare_media.txt", "fare_products.txt", "fare_leg_rules.txt",
            "fare_attributes.txt", "fare_rules.txt"]


def stop_sequences(st):
    seqs = {}
    for r in st:
        seqs.setdefault(r["trip_id"], []).append(r["stop_id"])
    return seqs


def seg_key(a, b):
    return f"{a}|{b}"


def coord_of(stops):
    out = {}
    for s in stops:
        try:
            out[s["stop_id"]] = (float(s["stop_lat"]), float(s["stop_lon"]))
        except (ValueError, KeyError):
            pass
    return out


def compute_distances(feed, stops, st):
    """Road distances between neighbouring stops (OSRM), cached in distances.json.
    Entries with "src": "ručně" are never touched; others are recomputed when a coordinate changes."""
    import time
    import requests
    dist = load_json(feed, "distances.json", {})
    xy = coord_of(stops)
    url = CFG.get("osrm", "https://router.project-osrm.org/route/v1/driving/")

    def cfp(a, b):
        return ";".join(f"{xy[x][0]:.5f},{xy[x][1]:.5f}" for x in (a, b))
    need = []  # patterns (stop sequences) containing a missing / outdated segment
    seen = set()
    for seq in stop_sequences(st).values():
        segs = [(a, b) for a, b in zip(seq, seq[1:]) if a != b]
        bad = False
        for a, b in segs:
            e = dist.get(seg_key(a, b))
            if e and e.get("src") == "ručně":
                continue
            if a not in xy or b not in xy:
                continue
            if not e or e.get("c") != cfp(a, b):
                bad = True
        key = tuple(seq)
        if bad and key not in seen:
            seen.add(key)
            need.append(seq)
    if not need:
        return
    log(f"distances: {len(need)} stop patterns to route")
    s = requests.Session()
    s.headers.update(UA)
    done = 0
    for seq in need:
        # route consecutive runs of stops that have coordinates, max 25 points per request
        runs, cur = [], []
        for x in seq:
            if x in xy:
                if not cur or cur[-1] != x:
                    cur.append(x)
            else:
                if len(cur) > 1:
                    runs.append(cur)
                cur = []
        if len(cur) > 1:
            runs.append(cur)
        for run in runs:
            for i in range(0, len(run) - 1, 24):
                part = run[i:i + 25]
                coords = ";".join(f"{xy[x][1]:.6f},{xy[x][0]:.6f}" for x in part)
                try:
                    r = s.get(url + coords, params={"overview": "false"}, timeout=60)
                    r.raise_for_status()
                    legs = r.json()["routes"][0]["legs"]
                except Exception as e:  # noqa: BLE001
                    log(f"distances: OSRM failed ({e}); missing segments stay without a fare")
                    save_json(feed, "distances.json", dict(sorted(dist.items())))
                    return
                for (a, b), leg in zip(zip(part, part[1:]), legs):
                    e = dist.get(seg_key(a, b))
                    if e and e.get("src") == "ručně":
                        continue
                    dist[seg_key(a, b)] = {"km": round(leg["distance"] / 1000, 2), "s": round(leg["duration"]),
                                           "src": "osrm", "c": cfp(a, b)}
                    done += 1
                time.sleep(1.1)
    log(f"distances: {done} segments from OSRM")
    save_json(feed, "distances.json", dict(sorted(dist.items())))


def fares_distance(feed, fares, stops, routes, trips, st, flat=None):
    """Distance fares (AureaBus): price by km travelled.  Fares v2 has no adopted way to express
    distance brackets yet, so the price table is written per pair of stops: every stop is its own
    area / zone, and each route its own network (the same pair can be further on another route)."""
    dist = load_json(feed, "distances.json", {})
    brackets = fares["brackets"]  # [[from_km, to_km, price], ...]
    rounding = fares.get("km_rounding", "round")
    route_of = {t["trip_id"]: t["route_id"] for t in trips}
    flat_routes = set(flat["routes"]) if flat else set()
    pairs, missing = {}, set()
    for tid, seq in stop_sequences(st).items():
        if route_of[tid] in flat_routes:  # flat fare (MHD), no km price
            continue
        cum, ok = [0.0], True
        for a, b in zip(seq, seq[1:]):
            if a == b:
                cum.append(cum[-1])
                continue
            e = dist.get(seg_key(a, b))
            if not e:
                missing.add((a, b))
                ok = False
                continue
            cum.append(cum[-1] + e["km"])
        if not ok:
            continue
        rid = route_of[tid]
        for i in range(len(seq)):
            for j in range(i + 1, len(seq)):
                if seq[i] == seq[j]:
                    continue
                km = cum[j] - cum[i]
                k = (rid, seq[i], seq[j])
                pairs[k] = min(km, pairs.get(k, km))
    if missing:
        ex = ", ".join(f"{a}–{b}" for a, b in sorted(missing)[:8])
        alerts.append(f"Kilometrické jízdné: chybí vzdálenost pro {len(missing)} úseků mezi zastávkami "
                      f"(doplň souřadnice do {feed}/stops.txt, vzdálenosti dopočítá workflow), např. {ex}.")
    if not pairs and not flat:
        log("fares: no complete distances yet, no fare files")
        return []

    def product(km):
        t = math.ceil(km - 1e-9) if rounding == "ceil" else int(km + 0.5)
        for lo, hi, price in brackets:
            if lo <= t <= hi:
                return f"km_{lo}_{hi}"
        lo, hi, _ = brackets[-1]
        return f"km_{lo}_{hi}"
    used = sorted({x for _, a, b in pairs for x in (a, b)})
    if flat:
        used = sorted(set(used) | {r["stop_id"] for r in st if route_of[r["trip_id"]] in flat_routes})
    name = {s["stop_id"]: s["stop_name"] for s in stops}
    if any(s.get("zone_id") != s["stop_id"] for s in stops if s.get("location_type", "0") in ("", "0")):
        for s in stops:  # fares v1: every stop is its own zone
            if s.get("location_type", "0") in ("", "0"):
                s["zone_id"] = s["stop_id"]
        fields = list(stops[0].keys())
        write_csv(feed, "stops.txt", fields, stops)
    write_csv(feed, "areas.txt", ["area_id", "area_name"], [{"area_id": x, "area_name": name.get(x, x)} for x in used])
    write_csv(feed, "stop_areas.txt", ["area_id", "stop_id"], [{"area_id": x, "stop_id": x} for x in used])
    rids = sorted({r for r, _, _ in pairs}, key=route_sort)
    nets = [{"network_id": f"L{r}", "network_name": f"Linija {r}"} for r in rids]
    rnets = [{"network_id": f"L{r}", "route_id": r} for r in rids]
    if flat:
        nets.append({"network_id": "MHD", "network_name": flat["name"]})
        rnets += [{"network_id": "MHD", "route_id": r} for r in flat["routes"]]
    write_csv(feed, "networks.txt", ["network_id", "network_name"], nets)
    write_csv(feed, "route_networks.txt", ["network_id", "route_id"], rnets)
    write_csv(feed, "fare_media.txt", ["fare_media_id", "fare_media_name", "fare_media_type"],
              [{"fare_media_id": "papirna", "fare_media_name": "Papirnata karta (kod vozača)", "fare_media_type": "1"}])
    write_csv(feed, "fare_products.txt", ["fare_product_id", "fare_product_name", "fare_media_id", "amount", "currency"],
              [{"fare_product_id": f"km_{lo}_{hi}", "fare_product_name": f"Jednosmjerna karta {lo}–{hi} km",
                "fare_media_id": "papirna", "amount": f"{price:.2f}", "currency": "EUR"} for lo, hi, price in brackets] +
              ([{"fare_product_id": "mhd", "fare_product_name": flat["name"], "fare_media_id": "papirna",
                 "amount": f"{flat['price']:.2f}", "currency": "EUR"}] if flat else []))
    flr, fr = [], []
    for (r, a, b), km in sorted(pairs.items()):
        pid = product(km)
        flr.append({"leg_group_id": f"L{r}:{a}>{b}", "network_id": f"L{r}", "from_area_id": a, "to_area_id": b,
                    "fare_product_id": pid})
        fr.append({"fare_id": pid, "route_id": r, "origin_id": a, "destination_id": b})
    if flat:
        flr.append({"leg_group_id": "MHD", "network_id": "MHD", "from_area_id": "", "to_area_id": "",
                    "fare_product_id": "mhd"})
        fr += [{"fare_id": "mhd", "route_id": r, "origin_id": "", "destination_id": ""} for r in flat["routes"]]
    write_csv(feed, "fare_leg_rules.txt", ["leg_group_id", "network_id", "from_area_id", "to_area_id",
                                           "fare_product_id"], flr)
    write_csv(feed, "fare_attributes.txt", ["fare_id", "price", "currency_type", "payment_method", "transfers",
                                            "agency_id"],
              [{"fare_id": f"km_{lo}_{hi}", "price": f"{price:.2f}", "currency_type": "EUR", "payment_method": "0",
                "transfers": "0", "agency_id": CFG["agency_id"]} for lo, hi, price in brackets] +
              ([{"fare_id": "mhd", "price": f"{flat['price']:.2f}", "currency_type": "EUR", "payment_method": "0",
                 "transfers": "0", "agency_id": flat["agency_id"]}] if flat else []))
    write_csv(feed, "fare_rules.txt", ["fare_id", "route_id", "origin_id", "destination_id"], fr)
    log(f"fares: {len(pairs)} stop pairs priced, {len(missing)} segments without distance")
    return ["areas.txt", "stop_areas.txt", "networks.txt", "route_networks.txt", "fare_media.txt",
            "fare_products.txt", "fare_leg_rules.txt", "fare_attributes.txt", "fare_rules.txt"]


def fares_free(feed, fares, routes):
    """Free travel (Velika Gorica: paid by the town): one product for 0.00 on every route."""
    cur = fares.get("currency", "EUR")
    rids = [r["route_id"] for r in routes]
    write_csv(feed, "networks.txt", ["network_id", "network_name"],
              [{"network_id": "sve", "network_name": fares.get("name", CFG.get("name", ""))}])
    write_csv(feed, "route_networks.txt", ["network_id", "route_id"], [{"network_id": "sve", "route_id": r} for r in rids])
    write_csv(feed, "fare_products.txt", ["fare_product_id", "fare_product_name", "amount", "currency"],
              [{"fare_product_id": "besplatno", "fare_product_name": fares.get("product", "Besplatna vožnja"),
                "amount": "0.00", "currency": cur}])
    write_csv(feed, "fare_leg_rules.txt", ["leg_group_id", "network_id", "fare_product_id"],
              [{"leg_group_id": "sve", "network_id": "sve", "fare_product_id": "besplatno"}])
    write_csv(feed, "fare_attributes.txt", ["fare_id", "price", "currency_type", "payment_method", "transfers", "agency_id"],
              [{"fare_id": "besplatno", "price": "0.00", "currency_type": cur, "payment_method": "0", "transfers": "",
                "agency_id": CFG["agency_id"]}])
    write_csv(feed, "fare_rules.txt", ["fare_id", "route_id"], [{"fare_id": "besplatno", "route_id": r} for r in rids])
    return ["networks.txt", "route_networks.txt", "fare_products.txt", "fare_leg_rules.txt", "fare_attributes.txt",
            "fare_rules.txt"]


def fares_zone_path(feed, fares, stops, routes, trips, st):
    """Zone fares counted along the route (ŠIKBus): the price is by the number of zones the bus goes
    through between boarding and alighting, the zones it only passes through included (fares.json
    "via": zones between two neighbouring stops).  As with distance fares, the table is per pair of
    stops and route (every stop its own area / v1 zone, each route its own network)."""
    zone = {s["stop_id"].upper(): s.get("zone_id", "") for s in read_csv(os.path.join(feed, "stations.txt"))}
    via = {}
    for k, v in fares.get("via", {}).items():
        a, b = k.split(">")
        via[(a.upper(), b.upper())] = [str(x) for x in v]
        via[(b.upper(), a.upper())] = [str(x) for x in reversed(v)]
    prices = {int(k): v for k, v in fares["single_ticket"].items()}
    top = max(prices)
    route_of = {t["trip_id"]: t["route_id"] for t in trips}
    rows = {}
    for r in st:
        rows.setdefault(r["trip_id"], []).append(r)
    pairs, nozone = {}, set()
    for tid, rs in rows.items():
        stn = [r.get("_station", r["stop_id"]) for r in rs]
        path, pos = [], []  # zones in travel order; index of each stop's zone in it
        for i, s in enumerate(stn):
            if i:
                path += via.get((stn[i - 1].upper(), s.upper()), [])
            z = zone.get(s.upper(), "")
            if not z:
                nozone.add(s)
            path.append(z)
            pos.append(len(path) - 1)
        rid = route_of[tid]
        for i in range(len(rs)):
            for j in range(i + 1, len(rs)):
                a, b = rs[i]["stop_id"], rs[j]["stop_id"]
                if a == b:
                    continue
                n = len({z for z in path[pos[i]:pos[j] + 1] if z})
                k = (rid, a, b)
                pairs[k] = min(n, pairs.get(k, n))
    if nozone:
        alerts.append(f"Zastávky bez zóny (zone_id v {feed}/stations.txt): " + ", ".join(sorted(nozone)))

    def product(n):
        return f"zona_{min(max(n, 1), top)}"
    used = sorted({x for _, a, b in pairs for x in (a, b)})
    name = {s["stop_id"]: s["stop_name"] for s in stops}
    for s in stops:  # fares v1: every stop is its own zone (tariff zones: stations.txt)
        if s.get("location_type", "0") in ("", "0"):
            s["zone_id"] = s["stop_id"]
    write_csv(feed, "stops.txt", list(stops[0].keys()), stops)
    write_csv(feed, "areas.txt", ["area_id", "area_name"], [{"area_id": x, "area_name": name.get(x, x)} for x in used])
    write_csv(feed, "stop_areas.txt", ["area_id", "stop_id"], [{"area_id": x, "stop_id": x} for x in used])
    rids = sorted({r for r, _, _ in pairs}, key=route_sort)
    write_csv(feed, "networks.txt", ["network_id", "network_name"],
              [{"network_id": f"L{r}", "network_name": f"Linija {r}"} for r in rids])
    write_csv(feed, "route_networks.txt", ["network_id", "route_id"], [{"network_id": f"L{r}", "route_id": r} for r in rids])
    # fares.json "media": [[id, name, type], ...] – every product can be paid with each of them
    media = fares.get("media") or [["papirna", "Papirnata karta (kod vozača)", "1"]]
    write_csv(feed, "fare_media.txt", ["fare_media_id", "fare_media_name", "fare_media_type"],
              [{"fare_media_id": m[0], "fare_media_name": m[1], "fare_media_type": str(m[2])} for m in media])
    label = lambda n: f"{n}+ zona" if n == top else f"{n} zon{'a' if n == 1 else 'e'}"
    write_csv(feed, "fare_products.txt", ["fare_product_id", "fare_product_name", "fare_media_id", "amount", "currency"],
              [{"fare_product_id": product(n), "fare_product_name": f"Pojedinačna karta – {label(n)}",
                "fare_media_id": m[0], "amount": f"{p:.2f}", "currency": "EUR"}
               for n, p in sorted(prices.items()) for m in media])
    flr, fr = [], []
    for (r, a, b), n in sorted(pairs.items()):
        flr.append({"leg_group_id": f"L{r}:{a}>{b}", "network_id": f"L{r}", "from_area_id": a, "to_area_id": b,
                    "fare_product_id": product(n)})
        fr.append({"fare_id": product(n), "route_id": r, "origin_id": a, "destination_id": b})
    write_csv(feed, "fare_leg_rules.txt", ["leg_group_id", "network_id", "from_area_id", "to_area_id",
                                           "fare_product_id"], flr)
    write_csv(feed, "fare_attributes.txt", ["fare_id", "price", "currency_type", "payment_method", "transfers",
                                            "agency_id"],
              [{"fare_id": product(n), "price": f"{p:.2f}", "currency_type": "EUR", "payment_method": "0",
                "transfers": "0", "agency_id": CFG["agency_id"]} for n, p in sorted(prices.items())])
    write_csv(feed, "fare_rules.txt", ["fare_id", "route_id", "origin_id", "destination_id"], fr)
    log(f"fares: {len(pairs)} stop pairs priced by zones on the way")
    return ["areas.txt", "stop_areas.txt", "networks.txt", "route_networks.txt", "fare_media.txt",
            "fare_products.txt", "fare_leg_rules.txt", "fare_attributes.txt", "fare_rules.txt"]


# --------------------------------------------------------------- update

def sha(b):
    return hashlib.sha256(b).hexdigest()


def fetch_index(session):
    """-> (html, [(line, name, pdf_url)], other_urls{kind: url})"""
    r = session.get(urljoin(site(), CFG.get("index", "index.html")), timeout=60)
    r.raise_for_status()
    html = r.content.decode("utf-8", errors="replace")  # the server sends no charset (requests would guess Latin-1)
    secs_ = []
    for m in re.finditer(r'class="toggle-title">\s*Linija\s+([0-9]+[A-Za-z]?)\s*:\s*([^<]*)</a>(.*?)</section>',
                         html, re.S):
        pdf = re.search(r'href="([^"]+?\.pdf(?:\?[^"]*)?)"', m.group(3))  # keep ?v=... (cache busting)
        if pdf:
            secs_.append((m.group(1).upper(), re.sub(r'\s*[-–]\s*', ' - ', m.group(2).strip()), urljoin(site(), pdf.group(1))))
    other = {}
    for kind, rx in (("cjenik", r'content/price_list/pdf/[^"?]+\.pdf'), ("mapa", r'content/route_map/pdf/[^"?]+\.pdf')):
        m = re.search(rx, html)
        if m:
            other[kind] = urljoin(site(), m.group(0))
    return html, secs_, other


def update(feed):
    import requests
    import hr_pdf_timetable
    s = requests.Session()
    s.headers.update(UA)
    lines = load_json(feed, "lines.json")
    sources = load_json(feed, "sources.json", {"pdf": {}, "other": {}})
    html, secs_, other = fetch_index(s)
    if not secs_:
        raise SystemExit("no timetables found on " + site())
    log(f"index: {len(secs_)} lines")
    import tempfile
    tmp = tempfile.mkdtemp(prefix="hrpdf-")

    online = {line for line, _, _ in secs_}
    for line in sorted(set(lines) - online):
        alerts.append(f"Linka {line} už na {site()} není – zvaž odstranění z lines.json a timetables/.")
    pdf_lines = {}
    for line, name, url in secs_:
        pdf_lines.setdefault(url, []).append((line, name))

    changed_any = False
    for url, lns in pdf_lines.items():
        key = ",".join(l for l, _ in lns)
        r = s.get(url, timeout=120)
        if r.status_code != 200:
            # the site links a file that is not there: lines.json "pdf_url", or <line>.pdf next to it
            q = ("?" + url.split("?", 1)[1]) if "?" in url else ""
            alt = [lines.get(l, {}).get("pdf_url") for l, _ in lns]
            alt += [urljoin(url, f"{l}.pdf{q}") for l, _ in lns]
            for a in [x for x in alt if x and x != url]:
                ra = s.get(a, timeout=120)
                if ra.status_code == 200 and ra.content[:4] == b"%PDF":
                    log(f"{url}: HTTP {r.status_code}, using {a}")
                    url, r = a, ra
                    break
        fname = url.split("?")[0].rsplit("/", 1)[-1]
        if r.status_code != 200:
            # broken link on the operator's site: keep the current timetable, alert once
            log(f"{fname} ({key}): HTTP {r.status_code}, keeping the current timetable")
            entry = sources["pdf"].setdefault(key, {"file": fname})
            if entry.get("status") != "unavailable":
                alerts.append(f"Linka {key}: PDF jízdního řádu na webu není dostupné (HTTP {r.status_code}, {url}) – "
                              f"ponechán dosavadní jízdní řád.")
                entry["prev_status"] = entry.get("status")
                entry["status"] = "unavailable"
            continue
        if sources["pdf"].get(key, {}).get("status") == "unavailable":
            sources["pdf"][key]["status"] = sources["pdf"][key].pop("prev_status", None) or "auto"
        h = sha(r.content)
        path = os.path.join(tmp, fname)
        with open(path, "wb") as f:
            f.write(r.content)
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
            draft = hr_pdf_timetable.extract(path)
        except Exception as e:  # noqa: BLE001
            draft = []
            log(f"{fname}: extraction failed: {e}")
        draft_txt = hr_pdf_timetable.to_text(draft, fname)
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
            if "notes" in lines[l]:
                new_notes = hr_pdf_timetable.notes(path)
                if new_notes != lines[l]["notes"]:
                    problems.append("změnily se poznámky pod jízdním řádem: " + " | ".join(new_notes))
            if problems:
                alerts.append(f"Linka {l}: nový jízdní řád ({fname}) se nepodařilo převzít automaticky – "
                              f"ponechán starý.\n" + "\n".join(f"- {p}" for p in problems) +
                              f"\n\nNávrh z PDF:\n```\n{draft_txt}```")
                sources["pdf"][key]["status"] = "auto-failed"
                continue
            tpath = os.path.join(feed, "timetables", f"{l}.txt")
            new_txt = format_timetable(l, lines[l], tables)
            old_txt = open(tpath, encoding="utf-8").read() if os.path.exists(tpath) else ""
            def body(t):  # compare without comments
                return [x for x in t.strip().splitlines() if not x.startswith("#")]
            if body(new_txt) == body(old_txt):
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
        if r.status_code != 200:
            log(f"{kind}: HTTP {r.status_code} ({url})")
            continue
        h = sha(r.content)
        if sources["other"].get(kind, {}).get("sha256") != h:
            sources["other"][kind] = {"file": url.rsplit("/", 1)[-1], "sha256": h}
            if kind == "cjenik":
                alerts.append(f"Nový ceník ({url}) – zkontroluj {feed}/fares.json.")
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
    feed = (sys.argv[2] if len(sys.argv) > 2 else "likaline").rstrip("/")
    CFG.update(load_json(feed, "feed.json"))
    name = os.path.basename(os.path.abspath(feed))
    try:
        if cmd == "draft":
            import hr_pdf_timetable
            lines = load_json(feed, "lines.json", {})
            pdf = sys.argv[3]
            line = next((l for l, v in lines.items() if v.get("pdf") == os.path.basename(pdf)), None)
            draft = hr_pdf_timetable.extract(pdf)
            if line and lines[line].get("auto"):
                tables, problems = draft_to_tables(draft, lines[line])
                print(format_timetable(line, lines[line], tables))
                for p in problems + check_tables(feed, line, tables):
                    print("PROBLEM:", p)
            else:
                print(hr_pdf_timetable.to_text(draft, pdf))
            return
        if cmd == "update":
            if CFG.get("base"):  # timetables from the operator's web (feeds without it: OSM + calendar only)
                update(feed)
            if CFG.get("osm_network"):  # stop positions are maintained in OpenStreetMap
                import osm_stops
                try:
                    if CFG.get("osm_platforms"):
                        osm_stops.dump(feed)
                    else:
                        osm_stops.sync(feed, log=log)
                    if CFG.get("mhd"):
                        osm_stops.busstops(feed)
                except (Exception, SystemExit) as e:  # noqa: BLE001
                    log(f"osm sync failed: {e}")
            if CFG.get("mhd"):
                import hr_mhd
                hr_mhd.check_source(feed, log, alerts)
            if CFG.get("generate"):  # timetables generated from data in the feed folder (Velika Gorica)
                import subprocess
                r = subprocess.run([sys.executable, os.path.join(feed, CFG["generate"])], capture_output=True, text=True)
                if r.stdout.strip():
                    alerts.append(f"{CFG['generate']}: {r.stdout.strip()}")
                if r.returncode:
                    raise SystemExit(f"{CFG['generate']} failed: {r.stderr[-2000:]}")
        build(feed, compute=cmd in ("update", "distances"))
    finally:
        if cmd != "draft":
            with open(f"{name}_report.txt", "w", encoding="utf-8") as f:
                f.write("\n".join(report[-60:]))
            if alerts:
                with open(f"{name}_alert.txt", "w", encoding="utf-8") as f:
                    f.write("\n\n".join(alerts))


if __name__ == "__main__":
    main()
