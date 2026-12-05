# US-to-global chart crossover: exploratory analysis

**Question:** Can a song that charts in Spotify US before Spotify Global be treated as an early signal of a global hit?

**Status:** Exploratory. This is a descriptive check of the chart history in the repository, not a validated prediction model.

## Data and cohort

The repository contains 33 weekly snapshots from April 27 through December 4, 2026. Spotify US and Spotify Global are present in all 33. After a four-snapshot warm-up period, 96 first-recorded US-only appearances were found. Of those, 64 have four later weekly snapshots available and form the mature cohort; the later 32 are censored because they do not have a full follow-up window.

“US-only” means the exact case-insensitive title-and-artist key is present in the Spotify US top 50 and absent from the Spotify Global top 50 that week, with no earlier Global appearance in the archived snapshots. “Crossover” means that same key appears in the Global top 50 within the next four snapshots. This archive-based definition cannot establish a song’s chart history before April 27.

## Initial result

Five of the 64 mature candidates appeared in Spotify Global within four snapshots (**7.8%**): three in the next snapshot, one in the second, and one in the third.

| First US rank | Crossed within four snapshots | Rate |
|---|---:|---:|
| 1–10 | 0 / 3 | 0% |
| 11–25 | 2 / 14 | 14.3% |
| 26–50 | 3 / 47 | 6.4% |

The relationship is not monotonic: in this small cohort, the top 10 did not cross over, while the 11–25 band had the highest rate. The sample is too small to treat those differences as a stable ranking effect.

## Persistence signal

Persistence is the number of consecutive Spotify US snapshots containing a candidate, counted from its first US-only snapshot and capped at five snapshots (the first plus four follow-ups).

| Consecutive US snapshots | Crossed within four snapshots | Rate |
|---|---:|---:|
| 1 | 1 / 38 | 2.6% |
| 2–3 | 0 / 14 | 0% |
| 4–5 | 4 / 12 | 33.3% |

This is a more promising descriptive signal than first-week rank: four of the five crossovers stayed on the US chart for at least four of the five observed snapshots. It is still provisional; only five outcomes occurred, and the cases are not fully independent.

To review album-driven effects separately, I flagged same-artist, same-week groups of three or more candidate tracks as **possible multi-track release batches**. There are 19 candidates in four such groups; none crossed over within four snapshots. The other 45 candidates include all five crossovers (**11.1%**). These groups are only a review flag because the archived CSV has no album ID.

## Match and catalog review

A basic title and credit normalization check did not find same-title Global entries with a different artist credit among these candidates’ next four snapshots. That rules out a simple class of formatting mismatches, but it does not establish recording identity: the CSV has no Spotify track IDs, and title variants can still hide matches.

The candidate audit marks **23** recognizable pre-2020 recordings as catalog titles and leaves **41** with release age unverified. This is a manual title-level classification, not release metadata. The raw CSV has no release date or recording ID, so the unverified group must not be described as new releases. Two of the five crossovers are clearly catalog or seasonal titles (Evanescence’s “Bring Me to Life” and Mariah Carey’s holiday song); the other three have unverified release age. Also, a catalog title appearing in this archive is not necessarily a return: it may have charted before collection began.

## Interpretation and limits

- The archive supports a question about **top-50 chart crossover**, not discovery or causation. It cannot show that US popularity caused global growth.
- Four snapshots without a Global appearance means “not observed crossing within this window,” not “will never cross.”
- A weekly top-50 snapshot hides movement between collection dates and misses songs outside the top 50.
- The analysis uses exact title-and-artist keys. A reviewed mapping to stable track IDs is needed before treating the rates as definitive.
- The Spotify pair is available throughout the archive. Other-source coverage is less complete: 22 snapshots contain four chart sources, seven contain three, and four contain two.

## Candidate-level audit

The full 64-row review table, including first US rank, five-snapshot persistence, crossover date/rank, and catalog-age review, is in [`crossover_candidates_2026-12-04.csv`](./crossover_candidates_2026-12-04.csv).

## Current framing

**Songs that sustain a US top-50 presence were more likely to enter the Global top 50 in this archive, but the cohort is too small and title matching too limited to claim predictive power.**

## Next data step

Future snapshots will retain Spotify and Apple Music source IDs, high-confidence MusicBrainz recording IDs, and release dates with their source and precision. The weekly workflow will use Spotify IDs to backfill each tracked song’s longer Kworb chart history and rerun both the snapshot cohort and an ID-backed history cohort. The ID-backed cohort will cover songs whose IDs have been captured; it is not a complete historical chart census. Same-artist, same-week clusters will remain separately flagged until album IDs are available.

## Data source

Archived CSV snapshots on the [`main` branch](https://github.com/KanupriyaGuha/datadropfriday/tree/main/data).
