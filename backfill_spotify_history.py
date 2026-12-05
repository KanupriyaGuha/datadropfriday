"""
Backfill Spotify track chart histories from the Kworb song pages linked in chart rows.

The history pages contain long-run weekly Global and US chart positions. IDs are
captured from the Kworb links by pipeline.py; this script refreshes IDs in the
latest snapshot and preserves previously collected track histories.
"""
import csv
import glob
import os
import re
import time
from datetime import datetime

import requests
from bs4 import BeautifulSoup

DATA_DIR = "data"
HISTORY_PATH = os.path.join(DATA_DIR, "spotify_track_history.csv")
USER_AGENT = (
    "DataDropFriday/1.0 "
    "(https://github.com/KanupriyaGuha/datadropfriday)"
)
HEADERS = {"User-Agent": USER_AGENT}


def read_csv(path):
    if not os.path.exists(path):
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def latest_snapshot():
    paths = sorted(glob.glob(os.path.join(DATA_DIR, "raw_*.csv")))
    return paths[-1] if paths else ""


def rank_value(value):
    match = re.match(r"^\s*(\d+)", str(value or ""))
    return str(int(match.group(1))) if match else ""


def parse_chart_date(value):
    value = str(value or "").strip()
    for fmt in ("%Y/%m/%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, fmt).date().isoformat()
        except ValueError:
            pass
    return ""


def parse_history_page(html, track_id, title, artist, metadata):
    soup = BeautifulSoup(html, "html.parser")
    for table in soup.find_all("table"):
        rows = table.find_all("tr")
        header_index = None
        columns = {}
        for index, row in enumerate(rows):
            cells = row.find_all(["th", "td"])
            labels = [cell.get_text(" ", strip=True).lower() for cell in cells]
            if "date" in labels and "global" in labels and "us" in labels:
                header_index = index
                columns = {label: labels.index(label) for label in ("date", "global", "us")}
                break
        if header_index is None:
            continue

        parsed = []
        for row in rows[header_index + 1:]:
            cells = row.find_all(["th", "td"])
            if len(cells) <= max(columns.values()):
                continue
            values = [cell.get_text(" ", strip=True) for cell in cells]
            chart_date = parse_chart_date(values[columns["date"]])
            if not chart_date:
                continue
            parsed.append({
                "spotify_track_id": track_id,
                "title": title,
                "artist": artist,
                "chart_date": chart_date,
                "spotify_global_rank": rank_value(values[columns["global"]]),
                "spotify_us_rank": rank_value(values[columns["us"]]),
                "musicbrainz_recording_id": metadata.get("musicbrainz_recording_id", ""),
                "release_date": metadata.get("release_date", ""),
                "release_date_source": metadata.get("release_date_source", ""),
                "history_url": f"https://kworb.net/spotify/track/{track_id}.html",
            })
        if parsed:
            return parsed
    return []


def main():
    os.makedirs(DATA_DIR, exist_ok=True)
    latest_path = latest_snapshot()
    if not latest_path:
        print("No raw weekly snapshots found.")
        return

    all_tracks = {}
    all_paths = sorted(glob.glob(os.path.join(DATA_DIR, "raw_*.csv")))
    for path in all_paths:
        for row in read_csv(path):
            if not str(row.get("source", "")).startswith("spotify_"):
                continue
            track_id = str(row.get("source_track_id", "") or "").strip()
            if track_id:
                all_tracks[track_id] = {
                    "title": row.get("title", ""),
                    "artist": row.get("artist", ""),
                    "musicbrainz_recording_id": row.get("musicbrainz_recording_id", ""),
                    "release_date": row.get("release_date", ""),
                    "release_date_source": row.get("release_date_source", ""),
                }

    latest_rows = read_csv(latest_path)
    latest_ids = {
        str(row.get("source_track_id", "") or "").strip()
        for row in latest_rows
        if str(row.get("source", "")).startswith("spotify_")
        and str(row.get("source_track_id", "") or "").strip()
    }

    existing = read_csv(HISTORY_PATH)
    existing_ids = {row.get("spotify_track_id", "") for row in existing}
    new_ids = set(all_tracks) - existing_ids
    target_ids = sorted(latest_ids | new_ids)

    if not target_ids:
        print("No Spotify track IDs found yet; history backfill will start after an ID-bearing snapshot.")
        return

    refreshed = {}
    last_request = 0.0
    total = len(target_ids)
    for number, track_id in enumerate(target_ids, start=1):
        old_rows = [row for row in existing if row.get("spotify_track_id") == track_id]
        metadata = all_tracks.get(track_id, {})
        title = metadata.get("title") or (old_rows[0].get("title", "") if old_rows else "")
        artist = metadata.get("artist") or (old_rows[0].get("artist", "") if old_rows else "")
        wait = 0.4 - (time.monotonic() - last_request)
        if last_request and wait > 0:
            time.sleep(wait)
        url = f"https://kworb.net/spotify/track/{track_id}.html"
        try:
            response = requests.get(url, headers=HEADERS, timeout=20)
            response.raise_for_status()
            rows = parse_history_page(response.text, track_id, title, artist, metadata)
            last_request = time.monotonic()
            if rows:
                refreshed[track_id] = rows
            else:
                print(f"   ⚠️ No chart-history table found for {track_id}; keeping prior rows.")
        except requests.RequestException as e:
            last_request = time.monotonic()
            print(f"   ⚠️ History fetch failed for {track_id}: {e}; keeping prior rows.")
        if number % 25 == 0 or number == total:
            print(f"   Fetched {number}/{total} Spotify track histories")

    replaced_ids = set(refreshed)
    output_rows = [row for row in existing if row.get("spotify_track_id") not in replaced_ids]
    for rows in refreshed.values():
        output_rows.extend(rows)
    output_rows.sort(key=lambda row: (row.get("spotify_track_id", ""), row.get("chart_date", "")))

    columns = [
        "spotify_track_id", "title", "artist", "chart_date",
        "spotify_global_rank", "spotify_us_rank",
        "musicbrainz_recording_id", "release_date", "release_date_source",
        "history_url",
    ]
    with open(HISTORY_PATH, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        writer.writerows(output_rows)

    print(
        f"✅ Spotify chart history saved: {len(refreshed)} refreshed IDs, "
        f"{len(output_rows)} weekly rows ({len(existing_ids - replaced_ids)} prior IDs retained)"
    )


if __name__ == "__main__":
    main()
