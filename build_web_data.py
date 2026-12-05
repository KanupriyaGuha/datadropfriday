#!/usr/bin/env python3
"""Build the static website dataset from the archived weekly chart snapshots."""
import csv
import glob
import json
import os
import re
import unicodedata
from datetime import datetime, timezone
from urllib.parse import quote

DATA_DIR = "data"
SITE_DIR = "site"
SOURCES = ("spotify_global", "spotify_us", "apple_music", "billboard")


def normalized(value):
    value = unicodedata.normalize("NFKD", str(value or ""))
    value = "".join(ch for ch in value if not unicodedata.combining(ch)).lower()
    return re.sub(r"[^a-z0-9]+", " ", value).strip()


def track_key(row):
    source = row.get("source", "")
    track_id = str(row.get("source_track_id", "") or "").strip()
    if track_id:
        provider = "spotify" if source.startswith("spotify_") else source
        return provider + ":" + track_id
    return "name:" + normalized(row.get("title")) + "|" + normalized(row.get("artist"))


def listen_url(source, track_id, title, artist):
    query = quote((title + " " + artist).strip())
    if source.startswith("spotify_"):
        return "https://open.spotify.com/track/" + quote(track_id) if track_id else "https://open.spotify.com/search/" + query
    if source == "apple_music":
        return "https://music.apple.com/us/song/" + quote(track_id) if track_id else "https://music.apple.com/us/search?term=" + query
    return "https://open.spotify.com/search/" + query


def main():
    snapshots = []
    for path in sorted(glob.glob(os.path.join(DATA_DIR, "raw_*.csv"))):
        match = re.search(r"raw_(\d{4}-\d{2}-\d{2})\.csv$", path)
        if not match:
            continue
        charts = {}
        with open(path, newline="", encoding="utf-8") as source_file:
            for row in csv.DictReader(source_file):
                source = row.get("source", "")
                if source not in SOURCES:
                    continue
                title = row.get("title", "")
                artist = row.get("artist", "")
                track_id = str(row.get("source_track_id", "") or "").strip()
                try:
                    rank = int(float(row.get("rank", "")))
                except (TypeError, ValueError):
                    continue
                charts.setdefault(source, []).append({
                    "key": track_key(row),
                    "title": title,
                    "artist": artist,
                    "album": row.get("album", "") or "",
                    "rank": rank,
                    "trackId": track_id,
                    "recordingId": row.get("musicbrainz_recording_id", "") or "",
                    "releaseDate": row.get("release_date", "") or "",
                    "releaseDateSource": row.get("release_date_source", "") or "",
                    "source": source,
                    "listenUrl": listen_url(source, track_id, title, artist),
                })
        snapshots.append({"date": match.group(1), "charts": charts})

    os.makedirs(SITE_DIR, exist_ok=True)
    dataset = {
        "generatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "updatedAt": snapshots[-1]["date"] if snapshots else "",
        "snapshotCount": len(snapshots),
        "sources": list(SOURCES),
        "snapshots": snapshots,
    }
    destination = os.path.join(SITE_DIR, "data.json")
    with open(destination, "w", encoding="utf-8") as output_file:
        json.dump(dataset, output_file, ensure_ascii=False, separators=(",", ":"))
    print("Website data written to " + destination + " (" + str(len(snapshots)) + " snapshots)")


if __name__ == "__main__":
    main()
