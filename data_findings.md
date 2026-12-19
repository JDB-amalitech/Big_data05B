# Data findings: Kloud Kart shopper-event feed

**Sample:** cohort `cohort_1`, a 20-minute generator run: **399 files, 31,538 rows**
(`work/01_feed_profiling/evidence/01_profile_20min.txt`), then last month's re-upload replayed onto it:
**598 files, 47,437 rows** (`02_profile_after_replay.txt`). Follow-up checks: `04_profile_checks2.txt`.
Detection used `work/01_feed_profiling/profile_feed.py` and `profile_checks2.py` (read-only, counts only).
Percentages are of the 31,538 rows unless stated. A row can have more than one problem; the pipeline
gives each row one outcome (section 4).

## 1. Problems, ranked by danger to revenue
| # | Problem | Rows | How detected | Effect on Nana's numbers if uncaught | Handling |
|---|---|---|---|---|---|
| 1 | **Prices in pesewas** (`currency = GHp`, price ×100) | 364 (1.15%) | currency values; GHp/GHS median price ratio exactly 100.0 for all 26 products | each such purchase counts 100 times its value: revenue badly inflated | divide by 100, currency → GHS |
| 2 | **Event-type spellings**: purchases as `purchase` 468, `PURCHASE` 153, `Purchase` 141, `checkout` 131; cart adds 2,425 of 4,104 as `add_to_cart`; views 13,081 of 26,463 as `view` | 18,486 non-standard | distinct `event_type` values | counting only the standard spelling misses **425 of 893 purchases (47.6%)** and 1,679 of 4,104 cart adds | map every spelling to view / cart_add / purchase |
| 3 | **Whole-afternoon re-upload** (`--replay`): 199 files copied under new names | 15,899 rows | 15,811 IDs seen again with the same content in another file | the afternoon counted twice; the copies arrive hours late, so time-limited deduplication would miss them | `event_id` primary key: first arrival wins, copies ignored |
| 4 | **Copies inside one file** | 226 (0.72%) | identical rows within a file | double counting | same key rule |
| 5 | **Old ID re-sent with different content** | 102 (0.32%) | ID seen in another file with different values | a different event overwrites or doubles another | first arrival wins; the later row quarantined as a conflict |
| 6 | **Unreadable price**: `GHS 240.00` 49, `1,240.00` 41, empty 41, `null` 35, `N/A` 34 | 200 (0.63%) | non-numeric `unit_price` | revenue missing or wrong for those rows | each product has exactly one GHS price (115 of 115 known products): look up and flag, or quarantine (ADR) |
| 7 | **Quantity 0 or negative** (−1: 63, −2: 61, 0: 51) | 175 (0.55%) | quantity values | negative or zero revenue | quarantine |
| 8 | **Wrong category label**: odd labels (`phones & accessories`, `fashion`, `Groceries `…), 69% of them naming a different category than the product's | 157 (0.50%) | label vs the product's category from correctly labelled rows | scoreboard counts land in the wrong category | category taken from the product ID |
| 9 | **Late events**: 2–30 min 962 (3.05%); 30 min–2 h 1; over 2 h 130 (0.41%) | 1,093 | file time (from the file name) minus event time | events land in the wrong minute or day | stored with their true event time; scoreboard threshold in the late-data ADR |
| 10 | **Unparseable event time**: impossible values 51 (`0000-00-00…`, `2026-13-45…`), unrecognised 38 (empty, `not_a_date`) | 89 (0.28%) | 4 known formats tried in turn | can't be placed in time | quarantine |
| 11 | **Missing or unknown product ID** (blank 125; outside 9000–9999: 96) | 221 (0.70%) | product ID values | no category, no price check | quarantine |
| 12 | **Cut-off rows** (4–11 of 12 fields) | 78 (0.25%) | fields per row | misread values or a crash | quarantine |
| 13 | **Files without a header** | 9 of 399 files (2.3%) | first line is not the header | a standard CSV reader takes the first event as the header and loses it | read as plain text; header lines filtered by value |
| 14 | **Extra column** `ab_variant` | 6 files, 477 rows | 13-column header and rows | misaligned columns if read by position without care | the first 12 columns kept, extra ignored |
| 15 | **Four time formats**: `yyyy-mm-dd hh:mm:ss` 25,062, ISO with `+00:00` 4,073, epoch ms 1,721, `dd/mm/yyyy hh:mm` 515 (all 515 with day > 12, proving day-first) | 31,371 parseable | format patterns | wrong minute, wrong day, or month/day swapped | all four parsed to UTC |
| 16 | **Blank session ID** | 127 (0.40%) | session values | none for counts; session funnels incomplete | kept, flagged |
| 17 | **City with a region suffix** (`Kumasi, Greater Accra`) | 72 (0.23%) | city values | wrong region; no effect on Nana's metrics | suffix removed |

## 2. Decoys: looks wrong, isn't
| Looks wrong | Rows | Why it is fine |
|---|---|---|
| Blank `customer_id` | 13,298 (42.2%) | anonymous shoppers browsing; sessions still identify them |
| City `Lagos` | 3,181 (10.1%) | a steady share like every other city: cross-border customers |
| `dd/mm/yyyy` rows 30 s–2 min "late" | 347 | that format has no seconds, so times round down |
| 60 epoch rows "in the future" | 60 | at most 0.996 s ahead: milliseconds vs a file name rounded to whole seconds |

## 3. Facts about the generator that shape every test
- **Same cohort, same IDs:** a new run repeats the earlier run's event IDs with new times
  (a 3-minute and a 20-minute run share 4,849 IDs with different content, `03_same_seed_overlap.txt`).
  Every independent test starts with an empty landing folder, an empty database and a new checkpoint.
- **About 2% of files are copied instead of renamed** (generator source), so a file can be visible
  before it is complete. Not visible afterwards in the files; the pipeline must cope (see the ingestion ADR).

## 4. Reconciliation through the pipeline
Clean run: 5-minute feed, 100 files, 7,896 rows written (generator summary), then the re-upload of 50 files
(`work/02_pipeline/evidence/01_clean_run_5min_and_replay.txt`). Each line gets exactly one outcome.

| | Feed | After re-upload |
|---|---|---|
| lines read | 7,992 | 11,944 |
| header lines | 96 | 144 |
| loaded (= rows in raw_events) | 7,684 | **7,684 (unchanged)** |
| duplicates | 57 | 3,889 |
| conflicts (same ID, different content) | 22 | 33 |
| quarantined (with reason) | 133 | 194 |
| scoreboard rows differing from a recount of raw_events | 0 | **0** |

Data rows: 7,684 + 57 + 22 + 133 = 7,896, equal to the generator's count. The re-upload added
3,952 lines (3,832 duplicates + 11 conflicts + 61 quarantined + 48 headers) and loaded none of them.
A line copied from a bad line is quarantined for its first problem, so duplicates here (57) are a
little lower than the copies counted in profiling.