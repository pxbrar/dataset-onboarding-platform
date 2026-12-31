"""Download real files for the three batch datasets, ready to upload to the landing volume.

    export SEC_USER_AGENT="Your Name you@example.com"   # the SEC asks every caller to say who they are
    python scripts/download.py --start 2026-12-01 --end 2026-12-31

Writes, each exactly as the publisher returned it:

    landing/sec_company_tickers/company_tickers_<today>.json     SEC, every ticker and company number
    landing/edgar_daily_index/master.<yyyymmdd>.idx              SEC EDGAR, one index of filings per business day
    landing/treasury_yield_curve/yield_curve_<year>.csv          U.S. Treasury, daily par yield curve rates

All three are U.S. government publications. Uses only the standard library.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import pathlib
import sys
import time
import urllib.error
import urllib.request

TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
INDEX_URL = "https://www.sec.gov/Archives/edgar/daily-index/{year}/QTR{quarter}/master.{day:%Y%m%d}.idx"
YIELDS_URL = (
    "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/"
    "{year}/all?type=daily_treasury_yield_curve&field_tdr_date_value={year}&page&_format=csv"
)
ROOT = pathlib.Path(__file__).resolve().parents[1]


def fetch(url: str, headers: dict) -> bytes:
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=60) as response:
        return response.read()


def weekdays(start: dt.date, end: dt.date) -> list[dt.date]:
    return [start + dt.timedelta(days=i) for i in range((end - start).days + 1) if (start + dt.timedelta(days=i)).weekday() < 5]


def download(start: dt.date, end: dt.date, user_agent: str, out, today: dt.date | None = None, fetch=fetch, pause=0.3) -> dict:
    """Returns {file path relative to `out`: bytes written, or the reason it was skipped}."""
    out, today = pathlib.Path(out), today or dt.date.today()
    sec = {"User-Agent": user_agent}
    wanted = [(f"sec_company_tickers/company_tickers_{today.isoformat()}.json", TICKERS_URL, sec)]
    for day in weekdays(start, end):
        url = INDEX_URL.format(year=day.year, quarter=(day.month - 1) // 3 + 1, day=day)
        wanted.append((f"edgar_daily_index/master.{day:%Y%m%d}.idx", url, sec))
    for year in range(start.year, end.year + 1):
        wanted.append((f"treasury_yield_curve/yield_curve_{year}.csv", YIELDS_URL.format(year=year), {"User-Agent": user_agent}))

    done = {}
    for relative, url, headers in wanted:
        try:
            body = fetch(url, headers)
            if not body.strip():
                raise ValueError("empty reply")
            path = out / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body)
            done[relative] = len(body)
        except urllib.error.HTTPError as error:
            # the SEC publishes no index on market holidays
            done[relative] = f"skipped: HTTP {error.code}"
        except (urllib.error.URLError, ValueError) as error:
            done[relative] = f"failed: {error}"
        time.sleep(pause)
    return done


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True, type=dt.date.fromisoformat)
    parser.add_argument("--end", required=True, type=dt.date.fromisoformat)
    parser.add_argument("--out", default=str(ROOT / "landing"))
    args = parser.parse_args(argv)
    user_agent = os.environ.get("SEC_USER_AGENT")
    if not user_agent:
        sys.exit('Set SEC_USER_AGENT first, for example: export SEC_USER_AGENT="Your Name you@example.com"')
    done = download(args.start, args.end, user_agent, args.out)
    for relative, result in done.items():
        print(f"{relative:<60} {result}")
    failed = sum(1 for r in done.values() if isinstance(r, str) and r.startswith("failed"))
    print(f"\n{sum(1 for r in done.values() if isinstance(r, int))} files written, "
          f"{sum(1 for r in done.values() if isinstance(r, str) and r.startswith('skipped'))} skipped, {failed} failed. Files are under {args.out}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
