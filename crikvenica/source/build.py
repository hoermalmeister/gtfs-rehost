#!/usr/bin/env python3
"""City Bus Crikvenica (Arriva) – GTFS from the timetables in this folder.

  old_2026/                          the winter 2026 feed (valid until 31.12.2026, trips + shapes kept as they were)
  city-bus-crikvenica-zima-2027-web.pdf   winter 1.1.–15.6.2027 and 6.9.–29.11.2027
  city-bus-crikvenica-ljeto-2027-web.pdf  summer 16.6.–5.9.2027

Winter: Mon–Sat except public holidays; "*" not on Saturdays; "**" school days only.
Summer: every day.  School calendar: aureabus/calendar.json (national), the school year 2027/28
is assumed to start on 6.9.2027 (no breaks known yet).

Run from the repository root:  python crikvenica/source/build.py
"""
import csv
import io
import json
import os
import sys
import zipfile
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, ".github", "scripts"))
import build_hr_pdf as B  # noqa: E402  (holidays)

FEED = os.path.join(ROOT, "crikvenica")
SRC = os.path.join(FEED, "source")
OLD = os.path.join(SRC, "old_2026")

START, OLD_END = date(2026, 12, 23), date(2026, 12, 31)
WINTER = [(date(2027, 1, 1), date(2027, 6, 15)), (date(2027, 9, 6), date(2027, 11, 29))]
SUMMER = [(date(2027, 6, 16), date(2027, 9, 5))]
END = date(2027, 11, 29)

# new stops of 2027 – positions estimated from OSM street geometry (no named stops in OSM yet)
NEW_STOPS = {
    "VINODOLSKA_20B": ("Vinodolska 20B", 45.17680, 14.69390),
    "PAVLA_RADICA": ("Pavla Radića", 45.17770, 14.68790),
    "BRACE_CAR_URACIC": ("Braće Car Uračić", 45.17630, 14.69040),
    "BASARICEKOVA_NADVOZNJAK": ("Basaričekova (nadvožnjak)", 45.17830, 14.69140),
    "BASARICEKOVA_TRAFOSTANICA": ("Basaričekova (trafostanica)", 45.18120, 14.69190),
    "PUT_SOPALJSKE": ("Put Sopaljske", 45.18340, 14.68700),
    "SETALISTE_BRACE_DOMIJAN": ("Šetalište braće Domijan", 45.19680, 14.66060),
    "KACJAK": ("Kačjak", 45.202665, 14.651749),
    "MILOVANA_MUZEVICA": ("Milovana Muževića", 45.19886, 14.66162),
    "MILOVANA_MUZEVICA_GROBLJE": ("Milovana Muževića (groblje)", 45.19400, 14.66960),
    "DRAMALJ_SKOLA": ("Dramalj (škola)", 45.19521, 14.67070),
    "DC8": ("DC8", 45.194374, 14.673754),
    "KRALJA_TOMISLAVA": ("Kralja Tomislava", 45.18225, 14.68497),
}

# (stop, minutes after the first departure)
PATTERNS = {
    "1": [("AUTOBUSNI_KOLODVOR", 0), ("GLAGOLJASA", 1), ("BENICI", 4), ("ZIDINE_1", 5), ("ZIDINE_2", 7),
          ("LADVIC", 9), ("ZORICICI", 12), ("LADVIC", 15), ("GORANSKA_1", 17), ("GORANSKA_2", 18),
          ("BENICI", 19), ("PODSUPERA_1", 20), ("PODSUPERA_2", 21), ("HRUSTA", 22), ("SREDNJA_SKOLA", 23),
          ("DOM_ZDRAVLJA", 26), ("VINODOLSKA_20B", 29), ("AUTOBUSNI_KOLODVOR", 34)],
    "2": [("AUTOBUSNI_KOLODVOR", 0), ("SREDNJA_SKOLA", 1), ("BAZENI", 4), ("CENTAR", 6), ("MATKINO", 8),
          ("HRUSTA", 11), ("SREDNJA_SKOLA", 12), ("DOM_ZDRAVLJA", 15), ("VINODOLSKA_20B", 18),
          ("AUTOBUSNI_KOLODVOR", 23)],
    "3": [("AUTOBUSNI_KOLODVOR", 0), ("ROTOR", 6), ("AD_TURRES", 7), ("VRBA", 10), ("POSTA", 11),
          ("MANESTRI", 13), ("KLANFARI", 16), ("KALAC", 19), ("SILJEVICA", 22), ("RIBARNICA", 23),
          ("BANJA", 25), ("OMLADINSKA", 27), ("KLOSTAR", 28), ("OMLADINSKA", 29), ("BANJA", 31),
          ("NIKOLE_TESLE", 33), ("KALAC", 34), ("KLANFARI", 36), ("MANESTRI", 38), ("POSTA", 39),
          ("VRBA", 40), ("AD_TURRES", 42), ("LIDL", 43), ("POLICIJA", 45), ("AUTOBUSNI_KOLODVOR", 48)],
    "4": [("AUTOBUSNI_KOLODVOR", 0), ("MIRAMARE", 2), ("BRACE_BUCHOFFER", 3), ("PAVLA_RADICA", 4),
          ("BRACE_CAR_URACIC", 6), ("BASARICEKOVA_NADVOZNJAK", 7), ("BASARICEKOVA_TRAFOSTANICA", 9),
          ("SOPALJSKA", 11), ("PUT_SOPALJSKE", 13), ("ROTOR", 15), ("DUGA", 16), ("THALASSOTHERAPIA", 18),
          ("RIVIERA", 19), ("KONZUM", 20), ("SETALISTE_BRACE_DOMIJAN", 22), ("KACJAK", 25),
          ("MILOVANA_MUZEVICA", 28), ("MILOVANA_MUZEVICA_GROBLJE", 30), ("DRAMALJ_SKOLA", 31), ("DC8", 32),
          ("AD_TURRES", 33), ("LIDL", 34), ("KRALJA_TOMISLAVA", 36), ("AUTOBUSNI_KOLODVOR", 39)],
}
# line 3, first trip: from Šiljevica (the stops before it are "–")
PATTERNS["3s"] = [(s, m - 22) for s, m in PATTERNS["3"][8:]]

LONG = {"1": "Crikvenica - Gornji Kraj - Crikvenica", "2": "Crikvenica - Selce - Crikvenica",
        "3": "Crikvenica - Jadranovo - Crikvenica",
        "4": "Crikvenica - Sopaljska - Dramalj - Kačjak - Crikvenica"}

# departures; suffix "*" = not on Saturdays, "**" = school days; "3s:" = line 3 from Šiljevica
WINTER_TT = {
    "1": "06:30* 07:25 09:20 10:00* 11:40 12:25** 13:15* 14:15 15:10* 16:25 17:10** 19:00*",
    "2": "07:05 09:00 10:55 13:45 16:00 19:25*",
    "3": "3s:06:20 07:00 10:00 12:25 15:15 18:10*",
    "4": "06:30 07:10 10:00 12:00 15:10 19:00*",
}
SUMMER_TT = {
    "1": "06:30 07:25 09:20 10:00 11:40 13:15 14:15 15:10 16:30 19:00 20:40 21:30",
    "2": "07:05 09:00 10:55 13:45 16:00 19:25 20:15 21:10",
    "3": "3s:06:25 07:00 10:00 12:25 15:15 16:30 18:10 20:00 21:30",
    "4": "06:30 07:25 09:20 10:00 11:40 13:15 14:15 15:10 16:30 19:00 20:40 21:30",
}


def read(path):
    with open(path, encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def days(a, b):
    while a <= b:
        yield a
        a += timedelta(1)


def school_cal():
    cfg = json.load(open(os.path.join(ROOT, "aureabus", "calendar.json"), encoding="utf-8"))
    years = [(date.fromisoformat(a), date.fromisoformat(b)) for a, b in cfg["school_years"]]
    years.append((date(2027, 9, 6), date(2028, 6, 15)))  # assumed: 2027/28 not published yet
    breaks = [(date.fromisoformat(a), date.fromisoformat(b)) for a, b in cfg["breaks"]]
    return lambda d: any(a <= d <= b for a, b in years) and not any(a <= d <= b for a, b in breaks)


def main():
    hol = set().union(*(B.holidays(y) for y in (2026, 2027)))
    school = school_cal()

    def workday(d, sat=True):
        return d not in hol and d.weekday() < (6 if sat else 5)

    old_days = list(days(START, OLD_END))
    win_days = [d for a, b in WINTER for d in days(a, b)]
    sum_days = [d for a, b in SUMMER for d in days(a, b)]
    services = {
        # the winter 2026 feed: ALLYEAR Mon–Sat, NOSATURDAY Mon–Fri, SCHOOL school days,
        # HOLIDAYS workdays in the school breaks
        "Z26_ALLYEAR": [d for d in old_days if workday(d)],
        "Z26_NOSATURDAY": [d for d in old_days if workday(d, False)],
        "Z26_SCHOOL": [d for d in old_days if workday(d, False) and school(d)],
        "Z26_HOLIDAYS": [d for d in old_days if workday(d, False) and not school(d)],
        "Z27": [d for d in win_days if workday(d)],
        "Z27_NOSATURDAY": [d for d in win_days if workday(d, False)],
        "Z27_SCHOOL": [d for d in win_days if workday(d, False) and school(d)],
        "L27": sum_days,
    }

    old_stops = read(os.path.join(OLD, "stops.txt"))
    stops = old_stops + [{"stop_id": k, "stop_name": n, "stop_lat": f"{la:.7f}", "stop_lon": f"{lo:.7f}"}
                         for k, (n, la, lo) in NEW_STOPS.items()]
    known = {s["stop_id"] for s in stops}

    routes = read(os.path.join(OLD, "routes.txt"))
    for r in routes:
        r["route_long_name"] = LONG[r["route_id"]]

    trips, st = [], []
    for t in read(os.path.join(OLD, "trips.txt")):
        t = dict(t, service_id="Z26_" + t["service_id"], trip_id="z26_" + t["trip_id"])
        trips.append(t)
    for r in read(os.path.join(OLD, "stop_times.txt")):
        st.append(dict(r, trip_id="z26_" + r["trip_id"]))

    def add(season, tt, base_svc):
        for line, deps in tt.items():
            for dep in deps.split():
                pat = "3s" if dep.startswith("3s:") else line
                dep = dep.split(":", 1)[1] if dep.startswith("3s:") else dep
                stars = len(dep) - len(dep.rstrip("*"))
                hhmm = dep.rstrip("*")
                svc = base_svc + {0: "", 1: "_NOSATURDAY", 2: "_SCHOOL"}[stars]
                h, m = map(int, hhmm.split(":"))
                t0 = h * 60 + m
                tid = f"{season}_{line}_{hhmm.replace(':', '')}"
                headsign = LONG[line] if pat != "3s" else "Jadranovo - Crikvenica"
                trips.append({"route_id": line, "service_id": svc, "trip_id": tid, "direction_id": "0",
                              "shape_id": "", "trip_headsign": headsign, "block_id": ""})
                for n, (sid, off) in enumerate(PATTERNS[pat], 1):
                    assert sid in known, sid
                    x = t0 + off
                    tm = f"{x // 60:02d}:{x % 60:02d}:00"
                    st.append({"trip_id": tid, "arrival_time": tm, "departure_time": tm, "stop_id": sid,
                               "stop_sequence": str(n)})

    add("z27", WINTER_TT, "Z27")
    add("l27", SUMMER_TT, "L27")

    used = {t["shape_id"] for t in trips if t["shape_id"]}
    shapes = [r for r in read(os.path.join(OLD, "shapes.txt")) if r["shape_id"] in used]
    used_stops = {r["stop_id"] for r in st}
    stops = [s for s in stops if s["stop_id"] in used_stops]

    out = {}

    def write(name, rows, fields=None):
        fields = fields or list(rows[0].keys())
        buf = io.StringIO()
        w = csv.DictWriter(buf, fieldnames=fields, lineterminator="\n", extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
        out[name] = buf.getvalue()

    write("agency.txt", read(os.path.join(FEED, "agency.txt")))
    write("routes.txt", routes)
    write("stops.txt", stops)
    write("trips.txt", trips, ["route_id", "service_id", "trip_id", "direction_id", "shape_id", "trip_headsign",
                               "block_id"])
    write("stop_times.txt", st, ["trip_id", "arrival_time", "departure_time", "stop_id", "stop_sequence"])
    write("shapes.txt", shapes)
    write("calendar_dates.txt", [{"service_id": s, "date": d.strftime("%Y%m%d"), "exception_type": "1"}
                                 for s, ds in services.items() for d in ds])
    write("feed_info.txt", [{"feed_publisher_name": "Petr Novák",
                             "feed_publisher_url": "https://www.arriva.com.hr/hr-hr/city-buses/city-bus-crikvenica",
                             "feed_lang": "hr", "feed_version": "2027.1",
                             "feed_start_date": START.strftime("%Y%m%d"), "feed_end_date": END.strftime("%Y%m%d"),
                             "feed_contact_email": "novakp@wo.cz"}])
    if os.path.exists(os.path.join(FEED, "calendar.txt")):
        os.remove(os.path.join(FEED, "calendar.txt"))
    for name, text in out.items():
        with open(os.path.join(FEED, name), "w", encoding="utf-8") as f:
            f.write(text)
    with zipfile.ZipFile(os.path.join(FEED, "crikvenica.zip"), "w", zipfile.ZIP_DEFLATED) as z:
        for name, text in out.items():
            z.writestr(name, text)
        z.write(os.path.join(FEED, "LICENSE.txt"), "LICENSE.txt")
    for s, ds in services.items():
        print(f"{s}: {len(ds)} days")
    print(f"{len(routes)} routes, {len(trips)} trips, {len(st)} stop_times, {len(stops)} stops, "
          f"{START}..{END}")


if __name__ == "__main__":
    main()
