# The $8,900 That Never Left the Bank

### A Vertica banking fraud demo over 800,000,000 events, from a disputed transfer to a real-time HOLD + REVIEW decision

Jordan Blake disputed an $8,900 transfer. The device was trusted, authentication
succeeded, the amount was plausible - every individual event looked legitimate,
and conventional fraud controls saw nothing.

This repository contains a complete, self-generating Vertica demonstration that
tells what happened next: how one analytical platform examined the **complete
event history - 800 million physical banking events in a single table** -
explained the fraud behind Jordan's dispute, and then stopped the *next* wave of
the same fraud **before any money moved**.

```
Physical events -> Partitions / LAP -> MATCH -> TIMESERIES -> ML -> Network
                -> Geospatial -> Real-time decision -> HOLD + REVIEW
```

Everything is synthetic and self-contained: the scripts generate their own data
inside Vertica, run the full investigation, verify every result with a built-in
proof table, and report their own timings from Vertica system tables. No external
data, tools, or ML platforms are required.

---

## Headline numbers

All figures below come from the unedited run outputs included in this repository,
captured on a modest environment: a single Vertica 26.2 node inside a UTM virtual
machine (8 cores, 16 GB RAM) on an Apple M5 Pro laptop.

| What | Result |
|---|---|
| Physical events in one table | 800,000,000 (12 monthly partitions) |
| Monthly aggregation of all 800M rows | **5 ms** (Live Aggregate Projection, proven with PROFILE) |
| MATCH fraud-journey reconstruction | **18 ms** - 18 identical 8-step journeys found |
| Coordination analysis | 4 activation waves via CONDITIONAL_TRUE_EVENT |
| Point-in-time features + network degrees | **85 ms** |
| In-database LOGISTIC_REG training | **106 ms** - 96–99% risk where rules saw 6–13% |
| Geospatial impossible-travel check | **11 ms** - every candidate "flew" at 3,000+ km/h |
| PL/vSQL pre-transfer scans | **21 ms** - 6 HOLD + REVIEW alerts, $44,244 protected |
| One-time 800M data build | ~9 minutes |

And from the companion lakehouse benchmark - the same queries, the same 800M
rows, re-executed against a hive-partitioned Parquet copy (the Iceberg data
plane):

| demo step | ROS (native) | Parquet (external) | ratio |
|---|---|---|---|
| Monthly aggregation over 800M | 5 ms | 4,715 ms | 943× |
| MATCH — fraud journeys | 18 ms | 771 ms | 43× |
| Point-in-time features + network | 85 ms | 3,144 ms | 37× |
| Geospatial impossible travel | 11 ms | 914 ms | 83× |

Honesty check included: on a brute-force full scan where no Live Aggregate
Projection can help, **Parquet actually won (6.1 s vs 7.9 s)** - Vertica reads
the open format at full engine speed. The orders of magnitude above come from the
storage architecture, not from the engine favoring its own format.

---

## What's in this repository

| File | What it is |
|---|---|
| `Vertica_Banking_Fraud_Demo_vsql_v19.sql` | The full demo: generates the 800M-event table and runs the entire investigation in one vsql script |
| `Vertica_Banking_Fraud_Demo_vsql_v19_output.txt` | Unedited terminal output of the full 800M run |
| `Vertica_Lakehouse_Benchmark_800M_v4.sql` | ROS vs Parquet benchmark: exports the demo table to partitioned Parquet and re-runs the demo queries on both storages |
| `Vertica_Lakehouse_Benchmark_800M_v4_output.txt` | Unedited output of the benchmark run |
| `Vertica_Banking_Fraud_Demo_v11.ipynb` | **Start here for the story.** A pre-executed, blog-style Jupyter notebook: the complete narrative with charts, SQL excerpts and all real results. Renders directly on GitHub; nothing needs to run |
| `Vertica_Banking_Fraud_Demo_v11.html` / `.pdf` | The same notebook exported for reading outside GitHub |
| `Demo video: ` 'https://www.youtube.com/watch?v=2pYAMfW0sgc' | Full live presentation available on YouTube |

---

## The story in eight steps

1. **One table for everything.** One physical event table, monthly partitions, a
   projection sorted by `(account_id, event_ts)`, and a Live Aggregate Projection
   created *before* loading - maintained continuously as rows arrive.
2. **Milliseconds at full scale.** A monthly aggregation written against the base
   table only; `PROFILE` and the system tables prove the optimizer silently
   answered from the LAP in 5 ms.
3. **MATCH.** Pattern matching over event order and timing finds 18 accounts that
   executed the identical journey: login → balance → profile change → new
   beneficiary → test transfers → large transfer → complaint.
4. **Coordination.** `CONDITIONAL_TRUE_EVENT` collapses the 18 journey start
   times into 4 activation waves across 4 consecutive days.
5. **TIMESERIES.** Jordan's journey normalized to a one-minute behavioral grid —
   28 minutes from login to staged complaint.
6. **Live detection.** Point-in-time features (no future-data leakage) train
   `LOGISTIC_REG` inside the database; six live accounts score 96–99% while
   conventional rules see 6–13%.
7. **Independent evidence.** Relationship SQL exposes shared devices, IPs and
   beneficiaries linking the six to the historical ring; `ST_Distance` shows each
   of them "traveling" Boston → Miami at 3,798 km/h.
8. **The decision.** A PL/vSQL scan fires every five minutes; when behavioral
   stage, model score and network evidence all agree — and no transfer has
   happened yet — six accounts go to **HOLD + REVIEW** with $44,244 of exposure
   protected. The final reveal: Jordan Blake was part of the ring, and his
   complaint was staged.

---

## Running it yourself

**Prerequisites**

- Vertica 26.x or later (the included outputs are from 26.2); a single node is fine
- The geospatial functions (`ST_Distance`, `ST_GeographyFromText`) - included in
  standard Vertica installations
- ~25 GB free disk on the database filesystem for the full 800M run
  (~4 GB ROS + ~13 GB temporary Parquet if you run the benchmark)
- `vsql` access as a user who can create schemas

**1. Pick your scale.** At the top of the demo script:

```sql
-- Full-scale demo:
-- \set TOTAL_ROWS 800000000
-- Debug run:
\set TOTAL_ROWS 10000000
```

The 10M debug run completes in well under a minute and produces the identical
fraud story and proof table; only the background volume changes. Switch the
comment to run the full 800M build (~9 minutes on the reference environment).

**2. Run the demo:**

```bash
vsql -f Vertica_Banking_Fraud_Demo_vsql_v19.sql 2>&1 | tee demo_output.txt
```

The script drops and recreates only the `banking_fraud_demo` schema, generates
all data internally, runs the investigation, prints a PASS/CHECK proof table for
every invariant, and ends with a per-step elapsed-time breakdown taken from
`v_monitor.query_requests`.

**3. (Optional) Run the lakehouse benchmark** - after the demo, in the same
database uptime (it reads the demo run's timings from the monitoring tables):

```bash
vsql -f Vertica_Lakehouse_Benchmark_800M_v4.sql 2>&1 | tee lakehouse_output.txt
```

It exports the demo table to partitioned Parquet (~10 minutes), reruns the demo
queries on both storages, prints the comparison matrices, and **cleans up after
itself** - the Parquet files and its `lakehouse_bench` schema are removed; the
demo table is never modified.

**Expected results.** Whatever the scale, the proof table should show PASS on
every row: 18 MATCH journeys, 4 waves, 24 impossible-travel movements, 6 alerts
at 18:10, and Jordan's $8,900. Timings will vary with hardware; the ratios are
the point.

**4. The Jupyter Notebook.** The notebook is the readable version of the whole
story - and it ships **pre-executed**, so no setup is needed just to read it:

- **Easiest:** open `Vertica_Banking_Fraud_Demo_v11.ipynb` directly on GitHub
  (it renders with all charts and tables), or open the `.html` in any browser /
  the `.pdf` in any reader.
- **Run it locally** (optional): the notebook does **not** connect to Vertica -
  every cell redraws the charts from the recorded run results, so a full
  re-execution takes a few seconds:

  ```bash
  pip install jupyterlab matplotlib
  jupyter lab Vertica_Banking_Fraud_Demo_v11.ipynb
  # then: Run -> Run All Cells
  ```

- **Regenerate the exports** (optional):

  ```bash
  pip install nbconvert
  jupyter nbconvert --to html Vertica_Banking_Fraud_Demo_v11.ipynb
  ```

  For the PDF, open the generated HTML in a browser and print to PDF - this
  keeps the notebook styling and fonts (the included PDF was produced this way).

---

## Notes on the design

- The dataset is **100% synthetic** and generated inside Vertica by the scripts
  themselves (TIMESERIES-based number generation - no external files). Any
  resemblance to real persons or institutions is coincidental; "Jordan Blake" is
  a fictional persona.
- The fraud story is deterministic by construction, so every run reproduces the
  same journeys, scores, and alerts - that is what makes the built-in proof
  table possible.
- Timings are collected from Vertica's own system tables using statement labels,
  not from client-side stopwatches.
- The scripts are deliberately single file and dependency free so they can be
  read top to bottom as part of the demonstration.

---

## Disclaimer

**This is demonstration code, provided for evaluation and learning purposes
only. It is intended to be run in a QA / test environment - not in production.**

The scripts drop and recreate schemas, generate hundreds of millions of rows,
consume significant disk space and CPU, remove directories on the database host
(`rm -rf` of their own working paths), and are in no way hardened, secured, or
supported for production use.

**Everything in this repository is provided "AS IS", without warranty of any
kind**, express or implied, including but not limited to the warranties of
merchantability, fitness for a particular purpose, and non-infringement. In no
event shall the authors be liable for any claim, damages, or other liability
arising from the use of this software. Use at your own risk, on systems and data
you can afford to rebuild.

Vertica is a trademark of its respective owner. This is an independent
demonstration and is not affiliated with or endorsed by the Vertica product team.
