"""
Re-run the US-to-global Spotify crossover cohort from weekly raw snapshots.

Stable Spotify track IDs are used when present. Older snapshots without IDs use the
pipeline's title/artist key, bridged to a unique Spotify ID when the same exact key
appears in any newer snapshot. Multi-track artist/week clusters are flagged for
separate review; they are not assumed to be albums without album metadata.
"""
import csv
import glob
import json
import os
import re
import unicodedata
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta

DATA_DIR = "data"
OUTPUT_DIR = "outputs"
TODAY = datetime.now().strftime("%Y-%m-%d")
FOLLOW_UP_SNAPSHOTS = 4
WARMUP_SNAPSHOTS = 4

STATEMENT = (
    "Songs that sustain a US top-50 presence were more likely to enter the Global "
    "top 50 in this archive, but the cohort is too small and title matching too "
    "limited to claim predictive power."
)


def legacy_key(row):
    return (
        str(row.get("title", "")).lower().strip()
        + " — "
        + str(row.get("artist", "")).lower().strip()
    )


def stable_id(row):
    value = str(row.get("source_track_id", "") or "").strip()
    if value and str(row.get("source", "")).startswith("spotify_"):
        return "spotify:" + value
    return ""


def artist_key(value):
    value = unicodedata.normalize("NFKD", str(value or ""))
    value = "".join(ch for ch in value if not unicodedata.combining(ch)).lower()
    return re.sub(r"[^a-z0-9]+", " ", value).strip()


def load_snapshots():
    paths = sorted(glob.glob(os.path.join(DATA_DIR, "raw_*.csv")))
    snapshots = []
    for path in paths:
        with open(path, newline="", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        spotify_rows = [
            row for row in rows
            if row.get("source") in ("spotify_us", "spotify_global")
        ]
        if spotify_rows:
            filename_date = os.path.basename(path)[4:-4]
            snapshots.append((filename_date, spotify_rows))
    return snapshots


def match_keys(snapshots):
    aliases = defaultdict(set)
    for _, rows in snapshots:
        for row in rows:
            sid = stable_id(row)
            if sid:
                aliases[legacy_key(row)].add(sid)

    unique_aliases = {
        key: next(iter(values))
        for key, values in aliases.items()
        if len(values) == 1
    }

    def key_for(row):
        sid = stable_id(row)
        if sid:
            return sid
        return unique_aliases.get(legacy_key(row), legacy_key(row))

    return key_for


def snapshot_maps(snapshots, key_for):
    result = []
    for snapshot_date, rows in snapshots:
        us = {}
        global_chart = {}
        for row in rows:
            key = key_for(row)
            source = row.get("source")
            try:
                rank = int(float(row.get("rank", "")))
            except (TypeError, ValueError):
                continue
            normalized = {
                "title": row.get("title", ""),
                "artist": row.get("artist", ""),
                "rank": rank,
                "source_track_id": row.get("source_track_id", ""),
                "musicbrainz_recording_id": row.get("musicbrainz_recording_id", ""),
                "release_date": row.get("release_date", ""),
                "release_date_source": row.get("release_date_source", ""),
            }
            if source == "spotify_us":
                us[key] = normalized
            elif source == "spotify_global":
                global_chart[key] = normalized
        result.append((snapshot_date, us, global_chart))
    return result


def discover_candidates(snapshots):
    key_for = match_keys(snapshots)
    charts = snapshot_maps(snapshots, key_for)
    global_seen = set()
    us_seen = set()
    raw_candidates = []

    for i, (snapshot_date, us, global_chart) in enumerate(charts):
        for key, row in us.items():
            if key not in global_chart and key not in global_seen and key not in us_seen:
                raw_candidates.append({
                    "index": i,
                    "key": key,
                    "first_us_date": snapshot_date,
                    **row,
                })
        us_seen.update(us)
        global_seen.update(global_chart)

    candidates = []
    censored = 0
    for candidate in raw_candidates:
        i = candidate["index"]
        if i < WARMUP_SNAPSHOTS:
            continue
        if i + FOLLOW_UP_SNAPSHOTS >= len(charts):
            censored += 1
            continue

        first_global_date = ""
        first_global_rank = ""
        lag = ""
        for offset in range(1, FOLLOW_UP_SNAPSHOTS + 1):
            chart_date, _, global_chart = charts[i + offset]
            if candidate["key"] in global_chart:
                first_global_date = chart_date
                first_global_rank = global_chart[candidate["key"]]["rank"]
                lag = offset
                break

        consecutive_us = 0
        for offset in range(0, FOLLOW_UP_SNAPSHOTS + 1):
            _, us, _ = charts[i + offset]
            if candidate["key"] in us:
                consecutive_us += 1
            else:
                break

        rank = candidate["rank"]
        rank_band = "1-10" if rank <= 10 else "11-25" if rank <= 25 else "26-50"
        candidates.append({
            "first_us_date": candidate["first_us_date"],
            "title": candidate["title"],
            "artist": candidate["artist"],
            "source_track_id": candidate["source_track_id"],
            "musicbrainz_recording_id": candidate["musicbrainz_recording_id"],
            "release_date": candidate["release_date"],
            "release_date_source": candidate["release_date_source"],
            "first_us_rank": rank,
            "rank_band": rank_band,
            "consecutive_us_snapshots_in_first_5": consecutive_us,
            "first_global_date": first_global_date,
            "first_global_rank": first_global_rank,
            "lag_snapshots": lag,
            "crossed_within_4_snapshots": bool(lag),
            "possible_multi_track_artist_week": False,
            "same_artist_week_candidate_count": 1,
        })

    batch_counts = Counter(
        (row["first_us_date"], artist_key(row["artist"]))
        for row in candidates
    )
    for row in candidates:
        count = batch_counts[(row["first_us_date"], artist_key(row["artist"]))]
        row["same_artist_week_candidate_count"] = count
        row["possible_multi_track_artist_week"] = count >= 3

    return candidates, len(charts), censored


def load_extended_history_candidates(as_of_date):
    path = os.path.join(DATA_DIR, "spotify_track_history.csv")
    if not os.path.exists(path):
        return None, 0, 0
    with open(path, newline="", encoding="utf-8") as f:
        history_rows = list(csv.DictReader(f))
    if not history_rows:
        return None, 0, 0

    by_track = defaultdict(list)
    for row in history_rows:
        track_id = str(row.get("spotify_track_id", "") or "").strip()
        if not track_id:
            continue
        try:
            observed = date.fromisoformat(row.get("chart_date", ""))
        except ValueError:
            continue
        row["_date"] = observed
        by_track[track_id].append(row)

    mature = []
    censored = 0
    total_candidates = 0
    for track_id, rows in by_track.items():
        rows.sort(key=lambda row: row["_date"])
        first_us_only = None
        has_prior_us = False
        has_prior_global = False
        for row in rows:
            try:
                us_rank = int(row.get("spotify_us_rank") or "")
            except (TypeError, ValueError):
                us_rank = 10**9
            try:
                global_rank = int(row.get("spotify_global_rank") or "")
            except (TypeError, ValueError):
                global_rank = 10**9
            in_us = us_rank <= 50
            in_global = global_rank <= 50
            if in_us and not in_global and not has_prior_us and not has_prior_global:
                first_us_only = row
                break
            has_prior_us = has_prior_us or in_us
            has_prior_global = has_prior_global or in_global

        if first_us_only is None:
            continue
        total_candidates += 1
        start_date = first_us_only["_date"]
        if as_of_date < start_date + timedelta(days=28):
            censored += 1
            continue

        global_entries = []
        us_by_date = {}
        for row in rows:
            observed = row["_date"]
            if observed < start_date or observed > start_date + timedelta(days=28):
                continue
            try:
                us_rank = int(row.get("spotify_us_rank") or "")
            except (TypeError, ValueError):
                us_rank = 10**9
            try:
                global_rank = int(row.get("spotify_global_rank") or "")
            except (TypeError, ValueError):
                global_rank = 10**9
            us_by_date[observed] = us_rank
            if observed > start_date and global_rank <= 50:
                global_entries.append((observed, global_rank))

        first_global = min(global_entries, default=None, key=lambda item: item[0])
        run = 0
        for offset in range(0, 5):
            expected = start_date + timedelta(days=7 * offset)
            if us_by_date.get(expected, 10**9) <= 50:
                run += 1
            else:
                break

        rank = int(first_us_only.get("spotify_us_rank") or 0)
        rank_band = "1-10" if rank <= 10 else "11-25" if rank <= 25 else "26-50"
        mature.append({
            "first_us_date": start_date.isoformat(),
            "title": first_us_only.get("title", ""),
            "artist": first_us_only.get("artist", ""),
            "source_track_id": track_id,
            "musicbrainz_recording_id": first_us_only.get("musicbrainz_recording_id", ""),
            "release_date": first_us_only.get("release_date", ""),
            "release_date_source": first_us_only.get("release_date_source", ""),
            "first_us_rank": rank,
            "rank_band": rank_band,
            "consecutive_us_snapshots_in_first_5": run,
            "first_global_date": first_global[0].isoformat() if first_global else "",
            "first_global_rank": first_global[1] if first_global else "",
            "lag_snapshots": (
                round((first_global[0] - start_date).days / 7)
                if first_global else ""
            ),
            "crossed_within_4_snapshots": bool(first_global),
            "possible_multi_track_artist_week": False,
            "same_artist_week_candidate_count": 1,
        })

    batch_counts = Counter(
        (row["first_us_date"], artist_key(row["artist"]))
        for row in mature
    )
    for row in mature:
        count = batch_counts[(row["first_us_date"], artist_key(row["artist"]))]
        row["same_artist_week_candidate_count"] = count
        row["possible_multi_track_artist_week"] = count >= 3

    return mature, censored, total_candidates


def write_candidate_csv(path, rows):
    if not rows:
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def summarize(rows):
    crossed = sum(bool(row["crossed_within_4_snapshots"]) for row in rows)
    return {
        "candidates": len(rows),
        "crossovers": crossed,
        "crossover_rate_pct": round(100 * crossed / len(rows), 1) if rows else None,
    }


def band_summary(rows, field, labels):
    out = []
    for label, predicate in labels:
        group = [row for row in rows if predicate(row)]
        out.append({"band": label, **summarize(group)})
    return out


def main():
    snapshots = load_snapshots()
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    candidates, snapshot_count, censored = discover_candidates(snapshots)
    as_of_date = date.fromisoformat(snapshots[-1][0]) if snapshots else date.today()
    extended_candidates, extended_censored, extended_total = load_extended_history_candidates(as_of_date)

    rank_bands = [
        ("1-10", lambda row: row["first_us_rank"] <= 10),
        ("11-25", lambda row: 11 <= row["first_us_rank"] <= 25),
        ("26-50", lambda row: row["first_us_rank"] >= 26),
    ]
    persistence_bands = [
        ("1", lambda row: row["consecutive_us_snapshots_in_first_5"] == 1),
        ("2-3", lambda row: 2 <= row["consecutive_us_snapshots_in_first_5"] <= 3),
        ("4-5", lambda row: row["consecutive_us_snapshots_in_first_5"] >= 4),
    ]

    batch = [row for row in candidates if row["possible_multi_track_artist_week"]]
    non_batch = [row for row in candidates if not row["possible_multi_track_artist_week"]]
    report = {
        "generated_on": TODAY,
        "snapshot_count": snapshot_count,
        "follow_up_snapshots": FOLLOW_UP_SNAPSHOTS,
        "warmup_snapshots": WARMUP_SNAPSHOTS,
        "snapshot_cohort": {
            "mature": summarize(candidates),
            "censored_candidates_after_warmup": censored,
            "by_first_us_rank": band_summary(candidates, "first_us_rank", rank_bands),
            "by_us_chart_persistence": band_summary(
                candidates, "consecutive_us_snapshots_in_first_5", persistence_bands
            ),
            "possible_multi_track_artist_week": summarize(batch),
            "other_candidates": summarize(non_batch),
        },
        "extended_track_id_history_cohort": (
            {
                "status": "available",
                "candidate_tracks": extended_total,
                "mature": summarize(extended_candidates),
                "censored_candidates": extended_censored,
                "possible_multi_track_artist_week": summarize([
                    row for row in extended_candidates
                    if row["possible_multi_track_artist_week"]
                ]),
                "other_candidates": summarize([
                    row for row in extended_candidates
                    if not row["possible_multi_track_artist_week"]
                ]),
                "by_first_us_rank": band_summary(
                    extended_candidates, "first_us_rank", rank_bands
                ),
                "by_us_chart_persistence": band_summary(
                    extended_candidates, "consecutive_us_snapshots_in_first_5",
                    persistence_bands
                ),
            }
            if extended_candidates is not None
            else {
                "status": (
                    "waiting_for_id_bearing_snapshots"
                    if not os.path.exists(os.path.join(DATA_DIR, "spotify_track_history.csv"))
                    else "no_track_history_rows"
                ),
                "candidate_tracks": 0,
                "mature": summarize([]),
            }
        ),
        "statement": STATEMENT,
        "interpretation": (
            "Same-artist, same-week clusters of three or more candidates are flagged "
            "as possible multi-track releases. This is a review flag, not confirmed "
            "album metadata. The extended cohort uses Spotify track IDs and Kworb "
            "track-history pages when available."
        ),
    }

    candidates_path = os.path.join(OUTPUT_DIR, f"crossover_candidates_{TODAY}.csv")
    write_candidate_csv(candidates_path, candidates)
    extended_path = os.path.join(OUTPUT_DIR, f"crossover_track_history_candidates_{TODAY}.csv")
    if extended_candidates:
        write_candidate_csv(extended_path, extended_candidates)

    report_path = os.path.join(OUTPUT_DIR, f"crossover_analysis_{TODAY}.json")
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)

    print(json.dumps(report, indent=2, ensure_ascii=False))
    print(f"Candidate table: {candidates_path}")
    if extended_candidates:
        print(f"Track-history candidate table: {extended_path}")
    print(f"Analysis report: {report_path}")


if __name__ == "__main__":
    main()
