"""Invented files in the four publishers' real layouts.

Nothing here is a real company, filing or rate. The files exist so the
platform can be run and tested with nothing licensed or downloaded, and so
each awkward case is known to be present:

sec_company_tickers (three daily snapshots)
    ZZAB   renamed in the second snapshot
    ZZAC   missing from the second snapshot, back in the third
    ZZNEW  first appears in the third snapshot
    ZZBAD  its company number is not a number, in the first snapshot only

edgar_daily_index (two days)
    several lines of description and a header before the data, as EDGAR sends them
    one filing with an impossible date, and one line with a field missing

treasury_yield_curve (two months and a correction)
    November's file has no "1.5 Month" column; December's has it, in the middle
    one day restated by a later file; one rate of 250 percent; one "N/A"

edgar_filing_events (a stream, in four small files)
    one event delivered twice, one sent again later with a corrected form type,
    one that arrives two hours late, and one with no accession number
"""
from __future__ import annotations

import csv
import datetime as dt
import io
import json
import os
import pathlib
import random

COMPANIES = 40
SNAPSHOTS = ["2026-12-28", "2026-12-29", "2026-12-30"]
INDEX_DAYS = ["20261229", "20261230"]
FORMS = ["8-K", "10-Q", "10-K", "4", "424B2", "S-1", "13F-HR", "SC 13G", "6-K", "D"]
TENORS = ["1 Mo", "2 Mo", "3 Mo", "4 Mo", "6 Mo", "1 Yr", "2 Yr", "3 Yr", "5 Yr", "7 Yr", "10 Yr", "20 Yr", "30 Yr"]
RESTATED_DAY = "12/08/2026"
BAD_RATE_DAY = "11/17/2026"
LATE_EVENT = "0009990099-26-999999"


def _ticker(n: int) -> str:
    return "ZZ" + chr(65 + n // 26) + chr(65 + n % 26)


def company_snapshots() -> dict[str, dict]:
    files = {}
    for number, day in enumerate(SNAPSHOTS):
        records = []
        for n in range(COMPANIES):
            ticker, name, cik = _ticker(n), f"Sample Company {n + 1:02d} Inc.", 9990001 + n
            if ticker == "ZZAB" and number >= 1:
                name = "Sample Company 02 Holdings Inc."
            if ticker == "ZZAC" and number == 1:
                continue
            records.append({"cik_str": cik, "ticker": ticker, "title": name})
        if number == 0:
            records.append({"cik_str": "not-a-number", "ticker": "ZZBAD", "title": "Sample Company With A Bad Number"})
        if number == 2:
            records.append({"cik_str": 9990900, "ticker": "ZZNEW", "title": "Sample Newly Listed Corp."})
        files[f"company_tickers_{day}.json"] = {str(i): r for i, r in enumerate(records)}
    return files


def index_files(seed: int = 11) -> dict[str, str]:
    rng = random.Random(seed)
    files = {}
    for day in INDEX_DAYS:
        lines = [
            "Description:           Daily Index of EDGAR Dockets (sample, invented)",
            f"Last Data Received:    {day[4:6]}/{day[6:]}/{day[:4]}",
            "Comments:              sample@example.com",
            "Anonymous FTP:         none",
            "",
            "CIK|Company Name|Form Type|Date Filed|File Name",
            "--------------------------------------------------------------------------------",
        ]
        for i in range(150):
            cik = 9990001 + rng.randrange(COMPANIES)
            form = rng.choice(FORMS)
            accession = f"{cik:010d}-26-{rng.randrange(1, 999999):06d}"
            lines.append(f"{cik}|Sample Company {cik - 9990000:02d} Inc.|{form}|{day}|edgar/data/{cik}/{accession}.txt")
        if day == INDEX_DAYS[0]:
            lines.append("9990003|Sample Company 03 Inc.|8-K|2026123|edgar/data/9990003/0009990003-26-000001.txt")  # impossible date
            lines.append("9990004|Sample Company 04 Inc.|10-Q|edgar/data/9990004/0009990004-26-000002.txt")       # a field missing
        files[f"master.{day}.idx"] = "\n".join(lines) + "\n"
    return files


def _business_days(year: int, month: int) -> list[dt.date]:
    day, days = dt.date(year, month, 1), []
    while day.month == month:
        if day.weekday() < 5:
            days.append(day)
        day += dt.timedelta(days=1)
    return days


def yield_files(seed: int = 5) -> dict[str, str]:
    rng = random.Random(seed)
    level = {t: 3.6 + 0.08 * i for i, t in enumerate(TENORS)}

    def month(year, m, tenors):
        out = io.StringIO()
        writer = csv.writer(out, quoting=csv.QUOTE_NONNUMERIC)
        writer.writerow(["Date"] + tenors)
        for day in reversed(_business_days(year, m)):  # the publisher lists the newest day first
            row = []
            for t in tenors:
                base = level.get(t, level["1 Mo"] + 0.02)
                level[t] = base + rng.gauss(0, 0.015) if t in level else base
                row.append(round(level.get(t, base), 2))
            stamp = day.strftime("%m/%d/%Y")
            if stamp == BAD_RATE_DAY:
                row[tenors.index("5 Yr")] = 250.0
            if stamp == "11/25/2026":
                row[tenors.index("4 Mo")] = "N/A"
            writer.writerow([stamp] + row)
        return out.getvalue()

    with_six_week = TENORS[:1] + ["1.5 Month"] + TENORS[1:]
    files = {
        "yield_curve_2026-11.csv": month(2026, 11, TENORS),
        "yield_curve_2026-12.csv": month(2026, 12, with_six_week),
    }
    original = next(line for line in files["yield_curve_2026-12.csv"].splitlines() if line.startswith(f'"{RESTATED_DAY}"'))
    cells = next(csv.reader([original]))
    cells[with_six_week.index("10 Yr") + 1] = str(round(float(cells[with_six_week.index("10 Yr") + 1]) + 0.05, 2))
    out = io.StringIO()
    writer = csv.writer(out, quoting=csv.QUOTE_NONNUMERIC)
    writer.writerow(["Date"] + with_six_week)
    writer.writerow([cells[0]] + [float(c) for c in cells[1:]])
    files["yield_curve_2026-12_restated.csv"] = out.getvalue()
    return files


def event_files(seed: int = 3) -> dict[str, str]:
    rng = random.Random(seed)
    start = dt.datetime(2026, 12, 30, 14, 0, 0)
    events = []
    for i in range(200):
        cik = 9990001 + rng.randrange(COMPANIES)
        accession = f"{cik:010d}-26-{100000 + i:06d}"
        events.append({
            "accession_number": accession, "cik": str(cik), "company_name": f"Sample Company {cik - 9990000:02d} Inc.",
            "form_type": rng.choice(FORMS), "filed_at": (start + dt.timedelta(seconds=45 * i)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "url": f"https://example.com/sample/{accession}.txt",
        })
    batches = [events[0:50], events[50:100], events[100:150], events[150:200]]
    batches[1].append(dict(events[40]))                                   # the same event delivered twice
    batches[3].append(dict(events[5], form_type="CORRECTED"))             # sent again later with a corrected form type
    batches[3].append({**events[10], "accession_number": LATE_EVENT})     # filed in the first minutes, arrives in the last file
    batches[2].append({**events[120], "accession_number": None})          # no identifier
    return {f"events_{n + 1:04d}.json": "\n".join(json.dumps(e) for e in batch) + "\n" for n, batch in enumerate(batches)}


def write_landing(root: str) -> dict:
    """Write every sample file under `root`. Returns {dataset: {file name: content}}."""
    data = {
        "sec_company_tickers": {name: json.dumps(doc) for name, doc in company_snapshots().items()},
        "edgar_daily_index": index_files(),
        "treasury_yield_curve": yield_files(),
        "edgar_filing_events": event_files(),
    }
    base = dt.datetime(2026, 12, 30, 12, 0, 0).timestamp()
    for dataset, files in data.items():
        folder = pathlib.Path(root) / dataset
        folder.mkdir(parents=True, exist_ok=True)
        for order, (name, content) in enumerate(files.items()):
            path = folder / name
            path.write_text(content)
            try:  # files are stamped in the order written, a minute apart, so "newest file wins" is deterministic
                os.utime(path, (base + 60 * order, base + 60 * order))
            except OSError:
                pass
    return data
