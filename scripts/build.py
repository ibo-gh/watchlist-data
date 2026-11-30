"""
Watchlist data pipeline (Portugal).
1. TMDB: titles on Netflix / HBO Max / Prime Video / Apple TV+ in PT (subscription only),
   with IMDb ID, PT title and creator/director.
2. IMDb official datasets: exact rating, votes, year, genres.
3. Apply the rules and write data/catalogue.json (+ a small CSV for humans).

Env: TMDB_TOKEN = TMDB "API Read Access Token" (v4, long string starting with eyJ...).
"""
import csv, gzip, io, json, os, sys, time, datetime
import urllib.request, urllib.parse, urllib.error

TOKEN = os.environ.get("TMDB_TOKEN", "").strip()
if not TOKEN:
    sys.exit("TMDB_TOKEN missing")

REGION = "PT"
SERVICES = {  # our name -> how TMDB names the provider in PT (matched case-insensitively)
    "Netflix": ["netflix"],
    "HBO Max": ["hbo max", "max"],
    "Prime Video": ["amazon prime video", "prime video"],
    "Apple TV+": ["apple tv+", "apple tv plus", "apple tv"],
}
PAGES_PER_LIST = int(os.environ.get("PAGES_PER_LIST", "40"))  # 20 titles/page -> up to 800 per service x type
MIN = {"Film": (6.0, 25000), "Series": (7.0, 25000)}
CACHE_FILE = "data/tmdb_cache.json"
OUT_JSON = "data/catalogue.json"
OUT_CSV = "data/catalogue.csv"


def tmdb(path, **params):
    url = "https://api.themoviedb.org/3" + path + ("?" + urllib.parse.urlencode(params) if params else "")
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {TOKEN}", "accept": "application/json"})
    for attempt in range(5):
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500:
                time.sleep(2 * (attempt + 1)); continue
            if e.code == 404:
                return None
            raise
        except Exception:
            time.sleep(2 * (attempt + 1))
    return None


def provider_ids():
    found = {}
    for kind in ("movie", "tv"):
        res = tmdb(f"/watch/providers/{kind}", watch_region=REGION) or {}
        for p in res.get("results", []):
            name = p["provider_name"].lower().strip()
            for ours, aliases in SERVICES.items():
                if name in aliases and ours not in found:
                    found[ours] = p["provider_id"]
    missing = [s for s in SERVICES if s not in found]
    if missing:
        print("WARNING providers not found in PT:", missing)
    print("Providers:", found)
    return found


def discover(kind, provider_id):
    ids = []
    for page in range(1, PAGES_PER_LIST + 1):
        res = tmdb(f"/discover/{kind}", watch_region=REGION, with_watch_providers=provider_id,
                   with_watch_monetization_types="flatrate", sort_by="vote_count.desc",
                   include_adult="false", page=page)
        if not res or not res.get("results"):
            break
        ids += [r["id"] for r in res["results"]]
        if page >= res.get("total_pages", 0):
            break
    return ids


def details(kind, tmdb_id, cache):
    key = f"{kind}:{tmdb_id}"
    if key in cache:
        return cache[key]
    extra = "external_ids,credits" if kind == "movie" else "external_ids"
    d = tmdb(f"/{kind}/{tmdb_id}", language="pt-PT", append_to_response=extra)
    if not d:
        cache[key] = None; return None
    if kind == "movie":
        creator = ", ".join(c["name"] for c in (d.get("credits") or {}).get("crew", []) if c.get("job") == "Director")
        pt_title = d.get("title")
    else:
        creator = ", ".join(c["name"] for c in d.get("created_by", []))
        pt_title = d.get("name")
    info = {"imdb_id": (d.get("external_ids") or {}).get("imdb_id") or d.get("imdb_id"),
            "pt_title": pt_title, "creator": creator}
    cache[key] = info
    return info


def stream_tsv(url, wanted, cols):
    """Stream a gzipped IMDb TSV and keep only rows whose tconst is in `wanted`."""
    out = {}
    with urllib.request.urlopen(url, timeout=120) as r:
        with gzip.open(r, "rt", encoding="utf-8") as f:
            header = f.readline().rstrip("\n").split("\t")
            idx = {c: header.index(c) for c in cols}
            for line in f:
                parts = line.rstrip("\n").split("\t")
                if parts[0] in wanted:
                    out[parts[0]] = {c: parts[idx[c]] for c in cols}
    return out


def main():
    os.makedirs("data", exist_ok=True)
    cache = json.load(open(CACHE_FILE)) if os.path.exists(CACHE_FILE) else {}
    providers = provider_ids()

    titles = {}  # imdb_id -> record
    for service, pid in providers.items():
        for kind, fmt in (("tv", "Series"), ("movie", "Film")):
            ids = discover(kind, pid)
            print(f"{service} {fmt}: {len(ids)} TMDB titles")
            for tid in ids:
                info = details(kind, tid, cache)
                if not info or not info.get("imdb_id"):
                    continue
                rec = titles.setdefault(info["imdb_id"], {"imdb_id": info["imdb_id"], "format": fmt,
                                                          "tmdb_id": tid, "pt_title": info["pt_title"],
                                                          "creator": info["creator"], "streaming": []})
                if service not in rec["streaming"]:
                    rec["streaming"].append(service)
    json.dump(cache, open(CACHE_FILE, "w"))

    wanted = set(titles)
    ratings = stream_tsv("https://datasets.imdbws.com/title.ratings.tsv.gz", wanted, ["averageRating", "numVotes"])
    basics = stream_tsv("https://datasets.imdbws.com/title.basics.tsv.gz", wanted,
                        ["titleType", "primaryTitle", "startYear", "genres"])

    rows = []
    for tt, rec in titles.items():
        r, b = ratings.get(tt), basics.get(tt)
        if not r or not b:
            continue
        rating, votes = float(r["averageRating"]), int(r["numVotes"])
        min_rating, min_votes = MIN[rec["format"]]
        if rating < min_rating or votes < min_votes:
            continue
        genres = [] if b["genres"] == "\\N" else b["genres"].split(",")
        rows.append({**rec,
                     "title": b["primaryTitle"],
                     "year": int(b["startYear"]) if b["startYear"].isdigit() else None,
                     "imdb_type": b["titleType"],
                     "genres": genres,
                     "doc": "Documentary" in genres,
                     "rating": rating, "votes": votes,
                     "imdb_url": f"https://www.imdb.com/title/{tt}/"})
    rows.sort(key=lambda x: -x["votes"])

    out = {"generated_at": datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%MZ"),
           "region": REGION, "rules": MIN, "count": len(rows), "titles": rows}
    json.dump(out, open(OUT_JSON, "w"), ensure_ascii=False, indent=1)
    with open(OUT_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["imdb_id", "title", "pt_title", "format", "year", "rating", "votes", "streaming", "genres", "creator"])
        for x in rows:
            w.writerow([x["imdb_id"], x["title"], x["pt_title"], x["format"], x["year"], x["rating"], x["votes"],
                        "|".join(x["streaming"]), "|".join(x["genres"]), x["creator"]])
    for s in SERVICES:
        for fmt in ("Series", "Film"):
            n = sum(1 for x in rows if s in x["streaming"] and x["format"] == fmt)
            print(f"{s} {fmt}: {n} eligible")


if __name__ == "__main__":
    main()
