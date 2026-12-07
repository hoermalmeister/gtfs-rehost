#!/usr/bin/env python3
"""Lika Line – generic extractor for the timetable PDFs from likaline.hr (made in Canva).

Reads the words of one PDF page with their position and colour and rebuilds the
tables: stop-name column ("panel") + time columns to its right, split vertically
into blocks (one block = one direction).  For every time column it also returns
the heading above it (RADNI DAN, SUBOTA, ...), the period line (PERIOD
PROMETOVANJA 01.01.-02.07. ...) and the colour of the times (legends use colours).

The result is a draft in the same text format as likaline/timetables/*.txt
(without the service row, which needs interpretation – see build_likaline.py).

Usage: likaline_pdf.py file.pdf [...]        prints the draft
"""
import re
import sys
from collections import Counter

# a time, optionally with footnote asterisks (AureaBus: *14:50, **19:00); "*1452" = typo for *14:52
TIME = re.compile(r'^(\*{0,4})(\d{1,2})[:.](\d{2})$|^(\*{1,4})(\d{1,2})(\d{2})$')
DASH = re.compile(r'^[-–—]+$')
DAYWORDS = re.compile(r'RADNI|SUBOT|NEDJELJ|BLAGDAN|SVAKODNEV|PETK|PONEDJ|UTOR|SRIJED|ČETVRT|DANOM|DNEVNO', re.I)
PERIOD = re.compile(r'\d{1,2}\.\s?\d{1,2}\.?\s*[-–]\s*\d{1,2}\.\s?\d{1,2}\.')
FOOTER = re.compile(r'likaline\.hr|reklamacije@|\+385', re.I)


def hexcol(c):
    if not c:
        return "000000"
    if isinstance(c, (int, float)):
        c = (c,)
    c = tuple(float(x) for x in c)
    if len(c) == 1:
        c = (c[0],) * 3
    elif len(c) == 4:  # CMYK
        k = c[3]
        c = tuple((1 - x) * (1 - k) for x in c[:3])
    return "".join(f"{max(0, min(255, round(x * 255))):02x}" for x in c[:3])


def is_dark(h):
    r, g, b = (int(h[i:i + 2], 16) for i in (0, 2, 4))
    return max(r, g, b) < 70


def time_mark(t):
    m = TIME.match(t)
    return (m.group(1) or m.group(4) or "") if m else ""


def norm_time(t):
    m = TIME.match(t)
    if m.group(5):
        return f"{int(m.group(5))}:{m.group(6)}"
    return f"{int(m.group(2))}:{m.group(3)}"


class Cell:
    __slots__ = ("x0", "x1", "top", "bottom", "text", "color", "kind", "size")

    def __init__(self, w):
        self.x0, self.x1, self.top, self.bottom = w["x0"], w["x1"], w["top"], w["bottom"]
        self.text, self.size = w["text"], w.get("size", 8)
        self.color = hexcol(w.get("non_stroking_color"))
        self.kind = "time" if TIME.match(self.text) else "dash" if DASH.match(self.text) else "text"

    @property
    def xc(self):
        return (self.x0 + self.x1) / 2

    @property
    def yc(self):
        return (self.top + self.bottom) / 2

    def __repr__(self):
        return f"<{self.kind} {self.text!r} {self.x0:.0f},{self.top:.0f}>"


def cells_of(page):
    words = page.extract_words(extra_attrs=["non_stroking_color", "size"], keep_blank_chars=False,
                               x_tolerance=1.5, y_tolerance=2)
    raw = [Cell(w) for w in words]
    # merge neighbouring text words into phrases
    raw.sort(key=lambda c: (round(c.top), c.x0))
    out = []
    for i, c in enumerate(raw):
        p = out[-1] if out else None
        close = p and abs(p.top - c.top) < 1.5 and 0 <= c.x0 - p.x1 < max(p.size, c.size) * 0.9
        if close and p.kind == "text" and c.kind == "dash":
            # a dash inside a stop name ("Orešković - Budačka cesta") – keep it if text follows
            n = raw[i + 1] if i + 1 < len(raw) else None
            if n and n.kind == "text" and abs(n.top - c.top) < 1.5 and 0 <= n.x0 - c.x1 < c.size * 0.9:
                c.kind = "text"
        if close and p.kind == "text" and c.kind == "text":
            p.text += " " + c.text
            p.x1 = c.x1
        else:
            out.append(c)
    return out


def stopish(c):
    if c.kind != "text" or FOOTER.search(c.text) or DAYWORDS.search(c.text) or PERIOD.search(c.text):
        return False
    letters = [ch for ch in re.sub(r'\(.*?\)|\(.*$', '', c.text) if ch.isalpha()]
    if len(letters) < 2:
        return False
    up = sum(ch.isupper() for ch in letters) / len(letters)
    return up > 0.6 and not c.text.upper().startswith(("LINIJ", "PERIOD", "PROMET", "NE PROMET"))


def cluster(vals, tol):
    """1-D clustering of (value, item) pairs, returns list of lists of items."""
    groups = []
    for v, it in sorted(vals, key=lambda x: x[0]):
        if groups and v - groups[-1][-1][0] <= tol:
            groups[-1].append((v, it))
        else:
            groups.append([(v, it)])
    return [[it for _, it in g] for g in groups]


def extract(path):
    import pdfplumber
    tables = []
    with pdfplumber.open(path) as pdf:
        for page in pdf.pages:
            tables += extract_page(page)
    return tables


def notes(path):
    """Footnote lines under the timetable (they define what the asterisks / colours mean)."""
    import pdfplumber
    out = []
    with pdfplumber.open(path) as pdf:
        for page in pdf.pages:
            text = page.extract_text() or ""
            for ln in text.splitlines():
                m = re.search(r'(\*{0,4}\s*(?:Prometuje|Ne prometuje|Linija \S+ ne prometuje|Blagdanom)[^\n]*)', ln, re.I)
                if m:
                    out.append(re.sub(r'\s+', ' ', m.group(1)).strip())
    return out


def extract_page(page):
    cells = cells_of(page)
    prose = [c for c in cells if c.kind == "text" and any(ch.islower() for ch in c.text)]

    def in_prose(t):  # "... osim na polascima 08:00, 08:45, 14:45 i 18:30 sati"
        return any(abs(p.top - t.top) < 1.5 and (0 <= p.x0 - t.x1 < t.size * 1.2 or 0 <= t.x0 - p.x1 < t.size * 1.2)
                   for p in prose)
    times = [c for c in cells if c.kind in ("time", "dash") and not in_prose(c)]
    if not times:
        return []
    # candidate stop names: upper-case text with a time/dash somewhere to the right on the same line
    cand = [c for c in cells if stopish(c)
            and any(t.x0 > c.x1 and abs(t.yc - c.yc) < c.size * 0.9 for t in times)]
    if not cand:
        return []
    size = Counter(round(c.size, 1) for c in cand).most_common(1)[0][0]
    # panels = clusters of name centres
    panels = cluster([(c.xc, c) for c in cand], size * 6)
    panels = [p for p in panels if len(p) >= 2]
    panels.sort(key=lambda p: min(c.x0 for c in p))
    result = []
    used = set()
    for pi, panel in enumerate(panels):
        px1 = max(c.x1 for c in panel)
        nxt = min((min(c.x0 for c in q) for q in panels[pi + 1:]), default=page.width)
        panel.sort(key=lambda c: c.top)
        # stop names printed on two lines ("NOVI" / "MIHALJEVCI") -> one row
        merged = []
        for c in panel:
            p = merged[-1] if merged else None
            if p and 0 <= c.top - p.bottom < size * 0.35 and abs(c.xc - p.xc) < size * 4:
                p.text += " " + c.text
                p.bottom = c.bottom
                p.x0, p.x1 = min(p.x0, c.x0), max(p.x1, c.x1)
            else:
                merged.append(c)
        panel[:] = merged
        gaps = [b.top - a.top for a, b in zip(panel, panel[1:])]
        pitch = sorted(gaps)[len(gaps) // 2] if gaps else size * 2
        blocks, cur = [], [panel[0]]
        for a, b in zip(panel, panel[1:]):
            if b.top - a.top > pitch * 1.6:
                blocks.append(cur)
                cur = []
            cur.append(b)
        blocks.append(cur)
        for bi, rows in enumerate(blocks):
            y0, y1 = rows[0].top - pitch * 0.5, rows[-1].bottom + pitch * 0.5
            mine = [t for t in times if px1 < t.x0 < nxt and y0 < t.yc < y1 and id(t) not in used]
            if not mine:
                continue
            for t in mine:
                used.add(id(t))
            cols = cluster([(t.xc, t) for t in mine], size * 2.2)
            cols.sort(key=lambda col: sum(t.xc for t in col) / len(col))
            grid = []
            for col in cols:
                cell = [None] * len(rows)
                for t in col:
                    r = min(range(len(rows)), key=lambda i: abs(rows[i].yc - t.yc))
                    if abs(rows[r].yc - t.yc) > pitch * 0.75:
                        continue
                    val = norm_time(t.text) if t.kind == "time" else "-"
                    if cell[r] is None or cell[r] == "-":
                        cell[r] = val
                xs = [t.xc for t in col]
                colors = Counter(t.color for t in col if t.kind == "time")
                color = next((c for c, _ in colors.most_common() if not is_dark(c)), "000000")
                marks = Counter(time_mark(t.text) for t in col if t.kind == "time")
                mark = marks.most_common(1)[0][0] if marks else ""
                mixed = bool(marks) and marks[mark] < sum(marks.values()) * 0.8  # a single typo is fine
                grid.append({"x": sum(xs) / len(xs), "times": cell, "color": color,
                             "mark": mark + ("?" if mixed else "")})
            result.append({"panel": pi, "block": bi, "top": rows[0].top, "x0": min(c.x0 for c in panel),
                           "x1": max(g["x"] for g in grid) if grid else px1,
                           "stops": [r.text for r in rows], "columns": grid})
    # headings and periods
    texts = [c for c in cells if c.kind == "text" and not stopish(c)]
    frames = table_frames(page)
    for tb in result:
        prev = [p for p in result if p["panel"] == tb["panel"] and p["block"] < tb["block"]]
        if prev:  # later blocks inherit from the block above (same column order)
            src = prev[-1]["columns"]
            for k, col in enumerate(tb["columns"]):
                near = src[k] if len(src) == len(tb["columns"]) else min(src, key=lambda c: abs(c["x"] - col["x"]))
                col["header"], col["period"] = near["header"], near["period"]
            continue
        above = [c for c in texts if c.top < tb["top"] - 1 and c.top > tb["top"] - 120]
        # columns of one heading share a table frame (horizontal rules of the table)
        groups = {}
        for col in tb["columns"]:
            fr = next((f for f in frames if f[0] - 2 <= col["x"] <= f[1] + 2), None)
            groups.setdefault(fr or ("col", col["x"]), []).append(col)
        for fr, grp in groups.items():
            x = sum(c["x"] for c in grp) / len(grp)
            inside = [c for c in above if DAYWORDS.search(c.text) and fr[0] != "col" and fr[0] <= c.xc <= fr[1]]
            for col in grp:
                col["header"] = heading(inside or above, x, tb, DAYWORDS)
                col["period"] = heading(above, col["x"], tb, PERIOD, wide=True)
    return result


def table_frames(page):
    """x-ranges of the bordered tables (merged horizontal rules), without page-wide lines."""
    segs = sorted((e["x0"], e["x1"]) for e in page.edges
                  if e["orientation"] == "h" and 20 < e["x1"] - e["x0"] < page.width * 0.8)
    out = []
    for a, b in segs:
        if out and a <= out[-1][1] + 3:
            out[-1] = (out[-1][0], max(out[-1][1], b))
        else:
            out.append((a, b))
    return out


def heading(above, x, tb, rx, wide=False):
    """Nearest matching text above the table: horizontally closest, then vertically closest."""
    best, bk = None, None
    for c in above:
        if not rx.search(c.text):
            continue
        dx = max(c.x0 - x, x - c.x1, 0)
        if wide and tb["x0"] - 30 <= c.x0 <= tb["x1"]:
            dx = 0
        k = (round(dx / 15), tb["top"] - c.bottom)
        if dx > 150:
            continue
        if bk is None or k < bk:
            best, bk = c, k
    if best is None:
        return ""
    if wide:
        m = PERIOD.search(best.text)
        return re.sub(r'\s+', '', best.text[m.start():]) if m else ""
    return re.sub(r'\s+', ' ', best.text).strip()


def to_text(tables, title=""):
    out = []
    if title:
        out.append(f"# {title}")
    for tb in tables:
        out.append("")
        out.append(f"[table panel={tb['panel']} block={tb['block']}]")
        width = max([len(s) for s in tb["stops"]] + [7])
        def row(label, vals):
            return label.ljust(width) + " | " + " | ".join(v.ljust(5) for v in vals)
        cols = tb["columns"]
        if any(c.get("period") for c in cols):
            out.append(row("period", [c.get("period") or "" for c in cols]))
        out.append(row("header", [c.get("header") or "" for c in cols]))
        out.append(row("color", [c["color"] for c in cols]))
        if any(c.get("mark") for c in cols):
            out.append(row("mark", [c.get("mark", "") for c in cols]))
        for i, s in enumerate(tb["stops"]):
            out.append(row(s, [c["times"][i] or "" for c in cols]))
    return "\n".join(out).rstrip() + "\n"


if __name__ == "__main__":
    for p in sys.argv[1:]:
        print(to_text(extract(p), p))
