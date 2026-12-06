# DataDropFriday

**Music trends. By numbers.**

A weekly music trend analysis pipeline that tracks top songs, artists, and genres across streaming platforms — publishing findings as clean data visualizations every Friday.

Inspired by [@databutmakeitfashion](https://instagram.com/databutmakeitfashion) (Madé Lapuerta) applied to music.

Follow: [@datadropfriday](https://instagram.com/datadropfriday) on all platforms.

---

## How It Works

Every Thursday night, the pipeline pulls from 4 independent chart sources, cross-references them, and produces 3 post-ready visualizations for Friday.

```
Apple Music Top 50  ──┐
Spotify Global Daily ─┤→ normalize → score → rankings → visualizations
Spotify US Daily    ──┤
Billboard Hot 100   ──┘
                       + Google Trends search interest enrichment
```

**Scoring logic:** Each source ranks songs 1–50. Score = `((max_rank - rank + 1) / max_rank) * 100`. Songs appearing across multiple sources score higher — meaning results reflect genuine cross-platform consensus, not a single chart's bias.

**Crossover analysis:** Songs in Spotify US but not Spotify Global are tracked as candidates. The cohort analysis checks whether they enter the Global Top 50 later; a US-only appearance by itself is not a prediction of a hit.

---

## Weekly Output

Every Friday post covers 5 data points:

| Metric | Description |
|---|---|
| Song of the Week | Highest combined score across all sources |
| Artist of the Week | Biggest cross-platform momentum |
| Genre of the Week | Dominating sound this week |
| One to Watch | US trending before global — about to blow up |
| Search Interest | Google Trends score for top picks (0–100) |

---

## Data Sources

| Source | Method | Auth |
|---|---|---|
| Apple Music Top 50 | RSS JSON feed | None |
| Spotify Global Daily | kworb.net scraper | None |
| Spotify US Daily | kworb.net scraper | None |
| Billboard Hot 100 | billboard.py | None |
| Google Trends | pytrends | None |
| Recording metadata | MusicBrainz high-confidence recording search; Apple Music feed dates where available | None |

No API keys required for any source.

---

## Setup

```bash
git clone https://github.com/YOUR_USERNAME/datadropfriday.git
cd datadropfriday

python3 -m venv venv
source venv/bin/activate

pip install requests pandas matplotlib beautifulsoup4 python-dotenv billboard.py pytrends
```

## Run

```bash
source venv/bin/activate
python pipeline.py
```

Outputs saved to `outputs/`:
- `crossover_analysis_YYYY-MM-DD.json` — weekly cohort, persistence, and multi-track artist-week summaries
- `crossover_candidates_YYYY-MM-DD.csv` — snapshot-based candidate audit
- `crossover_track_history_candidates_YYYY-MM-DD.csv` — longer history candidates when Spotify IDs are available
- `top_songs_YYYY-MM-DD.png` + `top_songs_latest.png`
- `top_artists_YYYY-MM-DD.png` + `top_artists_latest.png`
- `weekly_summary_YYYY-MM-DD.png` + `weekly_summary_latest.png`
- `weekly_report_YYYY-MM-DD.json`

---

## Project Structure

```
datadropfriday/
├── pipeline.py          ← main pipeline (run every Thursday)
├── data/                ← weekly snapshots, metadata cache, Spotify histories
├── outputs/             ← generated charts, reports, and cohort audit files
├── analyze_crossover.py ← reruns the US-to-global cohort
├── backfill_spotify_history.py ← refreshes Kworb history by Spotify track ID
└── venv/                ← Python virtual environment (gitignored)
```


## Interactive website

A branded chart explorer lives in `site/`. It compares Spotify Global, Spotify US, Apple Music US, and Billboard snapshots; explores songs, artists, and albums; filters new entries and climbers; and shows chart paths, cross-chart presence, listening links, and a browser-local watchlist. The hero uses the Data Drop Friday logo with a pointer-responsive 3D tilt. Album and release details appear only when a chart source supplies them. The original logo is preserved in `site/assets/`; cropped versions are used across the website.

Regenerate its dataset locally with:

```bash
python build_web_data.py
```

The weekly pipeline refreshes `site/data.json` with new chart snapshots. The GitHub Pages workflow publishes the site after it is enabled in repository Pages settings.

## Recording IDs and release dates

New raw snapshots retain the provider's stable track ID where it is available, a MusicBrainz recording ID when a high-confidence match is found, and the release date with its source and precision. Ambiguous or missing metadata stays blank. MusicBrainz lookup results are cached in `data/music_metadata_cache.json` and requests are rate-limited.

The scheduled workflow also refreshes per-track Spotify history pages for IDs in the latest charts, then reruns the cohort. This lets the analysis use longer chart histories as ID-bearing snapshots accumulate. The existing archive predates these IDs, so the ID-backed cohort will initially cover only tracks captured in new snapshots; it is not a complete historical chart census. Same-artist, same-week candidate clusters of three or more tracks are flagged for separate review as possible multi-track releases; the data does not treat that flag as confirmed album membership.

---

## Automation

The pipeline is scheduled to run every Thursday at 9pm via cron:

```
0 21 * * 4 cd ~/Desktop/Projects/datadropfriday && source venv/bin/activate && python pipeline.py >> logs/pipeline.log 2>&1
```

---

## Built By

[Kanupriya Guha](https://github.com/YOUR_USERNAME) — ML Engineer (NLP specialist)  
Building in public: [@datadropfriday](https://instagram.com/datadropfriday)

---

*Est. 2026*
