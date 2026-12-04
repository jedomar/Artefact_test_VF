"""Télécharge une tranche de Chicago Taxi Trips via l'API SODA (pagination)."""
import argparse
import os
import time
import urllib.parse
import urllib.request

URL = "https://data.cityofchicago.org/resource/wrvz-psew.csv"
PAGE_SIZE = 50_000


def fetch_page(params, retries=5):
    req = urllib.request.Request(f"{URL}?{urllib.parse.urlencode(params)}")
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                return resp.read()
        except Exception as exc:
            if attempt == retries:
                raise
            print(f"erreur ({exc}), retry dans {2 ** attempt}s")
            time.sleep(2 ** attempt)


p = argparse.ArgumentParser()
p.add_argument("--start", required=True)      # incluse, YYYY-MM-DD
p.add_argument("--end", required=True)        # exclue
p.add_argument("--out", required=True)
p.add_argument("--max-rows", type=int, default=200000)
args = p.parse_args()

os.makedirs(os.path.dirname(args.out), exist_ok=True)
where = (f"trip_start_timestamp >= '{args.start}T00:00:00' "
         f"AND trip_start_timestamp < '{args.end}T00:00:00'")

offset, total = 0, 0
with open(args.out, "wb") as f:
    while total < args.max_rows:
        limit = min(PAGE_SIZE, args.max_rows - total)
        data = fetch_page({"$where": where,
                           "$order": "trip_start_timestamp, trip_id",
                           "$limit": limit, "$offset": offset})
        header, _, body = data.partition(b"\n")
        if not body.strip():
            break
        if offset == 0:
            f.write(header + b"\n")
        if not body.endswith(b"\n"):
            body += b"\n"
        f.write(body)
        n = body.count(b"\n")
        total += n
        offset += limit
        print(f"{total} lignes téléchargées")
        if n < limit:
            break

print(f"OK : {total} lignes -> {args.out}")
