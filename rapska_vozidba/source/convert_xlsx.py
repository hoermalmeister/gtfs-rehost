#!/usr/bin/env python3
"""261212.xlsx (one sheet per line, a column = a trip, row 1 = days) -> timetables/*.txt.

Cells: time, "a" = the bus stops but the time is not printed (interpolated by the build),
"-" = does not stop.  A sheet holds the trip there and back in one column; it is cut at the
turnaround row(s) below.  Run again after the xlsx changes:  python convert_xlsx.py
"""
import datetime
import json
import os

import openpyxl

HERE = os.path.dirname(os.path.abspath(__file__))
FEED = os.path.dirname(HERE)

# day codes of the xlsx -> build_hr_pdf.py codes; G = school year (not summer holidays):
# the winter timetable does not run in the summer holidays
DAYS = {"wd": "RG", "sat": "SG", "sun": "NG", "fri": "5G", "sch": "RŠ"}

LINES = {  # sheet: (line id, name, [(title, dir, first row, last row)])  rows 1-based, incl.
    "Rab - Lopar": ("Lopar", "Rab – Supetarska Draga – Lopar",
                    [("Rab - Lopar", 0, 2, 15), ("Lopar - Rab", 1, 16, 30)]),
    "Rab - Kampor": ("Kampor", "Rab – Kampor",
                     [("Rab - Kampor", 0, 2, 6), ("Kampor - Rab", 1, 6, 12)]),
    "Rab - Barbat": ("Barbat", "Rab – Banjol – Barbat",
                     [("Rab - Barbat", 0, 2, 8), ("Barbat - Rab", 1, 9, 15)]),
    "Rab - Rijeka - Zagreb": ("Rijeka", "Rab – Senj – Rijeka – Zagreb",
                              [("Rab - Rijeka - Zagreb", 0, 2, 32), ("Zagreb - Rijeka - Rab", 1, 33, 64)]),
}


def code(s):
    parts = [p.strip().lower() for p in str(s).split("+")]
    return "+".join(DAYS[p] for p in parts)


def cell(v):
    if v is None:
        return "-"
    if isinstance(v, datetime.time):
        return f"{v.hour}:{v.minute:02d}"  # seconds (19:43:30) dropped
    return str(v).strip()


def main():
    wb = openpyxl.load_workbook(os.path.join(HERE, "261212.xlsx"), data_only=True)
    lines = {}
    os.makedirs(os.path.join(FEED, "timetables"), exist_ok=True)
    for sheet, (lid, name, parts) in LINES.items():
        ws = wb[sheet]
        ncol = max(c.column for c in ws[1] if c.value is not None)
        out = [f"# Linija {lid} – {name}", "# zdroj: source/261212.xlsx (list " + sheet + "), převod: source/convert_xlsx.py",
               "# a = staje, čas není uveden (dopočítá se); - = nestaje", ""]
        for title, d, r0, r1 in parts:
            cols = []
            for c in range(2, ncol + 1):
                vals = [cell(ws.cell(r, c).value) for r in range(r0, r1 + 1)]
                if sum(1 for v in vals if v not in ("-", "a")) >= 2:  # the trip runs in this part
                    cols.append(c)
            if not cols:
                continue
            rows = [("days", [code(ws.cell(1, c).value) for c in cols])]
            for r in range(r0, r1 + 1):
                rows.append((str(ws.cell(r, 1).value).strip(), [cell(ws.cell(r, c).value) for c in cols]))
            w = max(len(n) for n, _ in rows)
            cw = [max(len(v[i]) for _, v in rows) for i in range(len(cols))]
            out.append(f"[{title} dir={d}]")
            for n, vals in rows:
                out.append(f"{n:<{w}} | " + " | ".join(f"{v:<{cw[i]}}" for i, v in enumerate(vals)).rstrip())
            out.append("")
        with open(os.path.join(FEED, "timetables", f"{lid}.txt"), "w", encoding="utf-8") as f:
            f.write("\n".join(out))
        lines[lid] = {"name": name, "manual": True, "source": f"source/261212.xlsx: {sheet}"}
    with open(os.path.join(FEED, "lines.json"), "w", encoding="utf-8") as f:
        json.dump(lines, f, ensure_ascii=False, indent=1)
        f.write("\n")


if __name__ == "__main__":
    main()
