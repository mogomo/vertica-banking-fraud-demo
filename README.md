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

## FAQ

### The story

**Is any of this real data?**
No. Every account, event, device, IP address and amount is synthetic and
generated by the script. "Jordan Blake", the cities and the ring are fictional.
The IP addresses come from ranges reserved for documentation
(`198.51.100.x`, `192.0.2.x`, `203.0.113.x`).

**Was Jordan Blake really a victim?**
No, and that is the twist. Jordan's account is one of 18 fake ("synthetic")
identities run by the same ring. The ring moved $8,900 out to one of its own
money-mule accounts. Then it filed a complaint saying "I didn't do this" to get
the bank to refund the money. The complaint was part of the fraud.

**Why didn't the bank's normal fraud rules catch it?**
Conventional rules look at one event at a time: is this login normal, is this
amount normal? Every single step Jordan took looked normal on its own. The rule
scores for the six live accounts were only 6–13%. The fraud is only visible in
the *order and timing* of the steps and in *who else* is doing the same thing.

**What does the MATCH step actually find?**
It searches the August events for accounts that did these steps in exactly this
order: login → balance check → profile change → new beneficiary → small test
transfer(s) → large transfer → fraud complaint. Eighteen accounts followed that
same eight-step script, each one finishing within 28 minutes.

**What are the "activation waves"?**
The 18 journeys did not start at random times. They started in four tight
bursts on four consecutive days (August 1–4). Accounts that start the same
script in the same bursts are being run on a schedule, not acting
independently. Jordan's journey opened wave 4.

**How can the model score these accounts at 96–99% when rules say 6–13%?**
The model was trained inside Vertica on the 18 known fake claimants (fraud) and
a sample of normal customers (not fraud). It looks at how many logins, profile
changes, new beneficiaries and test transfers an account has done. A profile
change followed by a new beneficiary and a test transfer within minutes is
exactly what the ring did 18 times, so the model recognizes it. Every feature is
calculated only from events that existed at the moment of the scan. The model
never "peeks" at what happens later.

**If the model is that confident, why does the demo need more evidence?**
A model score alone is not a good enough reason to block a customer's money.
Models can be wrong. So the demo requires two independent checks, shared
infrastructure and impossible travel, that do not depend on the model at all.

### Reading the evidence

**What do the numbers in the relationship-network table mean?**
They are not money amounts. Each number is a **count of accounts**. For every
account the query asks: "how many accounts (including this one) have used the
same ___?"

- `device_deg`: how many accounts logged in from the same phone or computer.
- `ip_deg`: how many accounts connected from the same internet address.
- `beneficiary_deg`: how many accounts have the same payee (the person or
  account receiving the money).
- `network signals`: how many of those three look suspicious, out of 3.

A **1** means nobody else uses it, which is normal. A large number means a crowd
of accounts is sharing it. The counts are taken across all 853 accounts in the
August case data.

| account | device | IP | beneficiary | in plain words |
|---|---|---|---|---|
| C-7200001 | 1 (new device) | **17** | **6** | New phone, but same internet connection as 16 other accounts |
| C-7200002 | **15** | 1 (new IP) | **6** | New internet connection, but same phone as 14 other accounts |
| C-7200003 | **12** | **18** | **6** | Shares everything |
| C-7200004 | 1 (new device) | **17** | **6** | Same pattern as C-7200001 |
| C-7200005 | **13** | 1 (new IP) | **6** | Same pattern as C-7200002 |
| C-7200006 | **15** | **18** | **6** | Shares everything |

**What are the "shared devices"? Bank servers, or something the fraudsters use?**
They are **not** bank servers. A device ID is the bank's fingerprint of the
*customer's* phone or laptop, which banking apps record at every login. In this
story the shared devices (`DEV-RING-A`, `-B`, `-C`) are **the fraudsters' own
phones and laptops**. The shared IP addresses are **the fraudsters' internet
connections**. The shared beneficiaries (`BEN-MULE-01`…) are **money-mule
accounts** the ring controls to receive and cash out the money. The 47 accounts
caught in August (18 fake claimants and 29 mules) used this same equipment and
these same mules.

**Do all six accounts send money to the same beneficiary?**
No. Each one added a *different* payee (`BEN-MULE-01` through `BEN-MULE-06`).
But every one of those payees is already a known ring mule, linked to 5 accounts
from the August ring. That is why the beneficiary column shows 6 for everyone:
5 old ring accounts plus the new one.

**Why do some accounts show a 1 for device or IP?**
Fraudsters often swap out *part* of their setup, such as a new phone or a new
internet connection, to look like a new customer. They rarely change everything.
Each of the six still overlaps the old ring in at least two of the three ways.

**What counts as suspicious, and why require 2 of 3?**
A device or IP counts if 4 or more accounts share it. A beneficiary counts if 2
or more accounts share it. One shared item can be innocent. A family shares a
tablet, and an office or campus shares one public IP. Normal customers in the
data do exactly that, and some of them score 1 of 3. Fake accounts run by the
same people tend to overlap in several ways at once, so the alert needs at least
2 of 3.

**What does "impossible travel" mean? Did the fraudsters pretend to be in Boston?**
Every event records where the bank believes it came from, usually worked out
from the IP address or the phone's location. For each of the six accounts:

1. A routine **balance check from Boston**. This is the account's normal "home"
   footprint and looks like an ordinary customer.
2. **32 minutes later** the account logs in from **Miami**, where the ring
   operates, and starts the fraud steps: profile change, new payee, test
   transfers.

Boston to Miami is 2,025 km. Covering that in 32 minutes means travelling at
about 3,800 km/h, more than four times the speed of an airliner. One ordinary
person cannot have done both. Because these are fake identities, the scenario
is that the ring keeps each account looking like a quiet Boston customer and
then works it from its Miami base when it is time to cash in. The demo does not
say *how* the Boston activity was produced (for example, a VPN or a local
helper). The point is only that the two locations, 32 minutes apart, are
physically impossible for one genuine customer. The 18 August claimants show
the same pattern from five different home cities, at 3,072–7,536 km/h.

**How is the speed calculated, and what counts as "impossible"?**
For each account, every event is paired with the one before it (`LAG`). The
distance between the two locations comes from `ST_Distance`, and that distance
is divided by the minutes between them. Anything at or above **900 km/h**,
roughly airliner speed, is flagged as impossible.

**Couldn't a VPN or a mobile network produce a false "impossible travel"?**
Yes, in real life that happens, and that is exactly why travel is only one of
several gates. The demo never acts on location alone. It needs location *plus*
the behavioral stage, the model score and the shared-infrastructure evidence to
all agree.

### The decision

**What does HOLD + REVIEW mean?**
The pending transfer is paused and sent to a human analyst. The account is not
closed and the customer is not accused. Someone simply looks before the money
leaves.

**When exactly does an alert fire?**
A PL/vSQL scan runs every five minutes. It writes an alert only when *all* of
these are true:

- the account has reached step 3 (new beneficiary added) or step 4 (test transfer sent);
- the model probability is 50% or higher;
- at least 2 of the 3 network signals are present;
- **no large transfer or complaint has happened yet**.

**Why does nothing fire at 18:05, but six alerts fire at 18:10?**
At 18:05 the six accounts had only logged in and changed their profiles. That is
not yet enough behavior to act on. By 18:10 every one of them had added a new
payee, and three had sent test transfers. In the August pattern, the large
transfer came 14 minutes after login. So the alerts land at about minute 10,
before any money moves.

**Where does the $44,244 "protected" figure come from?**
It is an estimate: 6 accounts × $7,374. The $7,374 is the average large transfer
made by the 18 August ring accounts. The six live accounts were stopped before
they sent anything, so their own amounts are unknown.

### Running it

**Do I need to generate 800 million rows?**
No. The script defaults to a 10M-row debug run that finishes in well under a
minute and produces the same fraud story and proof table. Only the amount of
background traffic changes. See [Running it yourself](#running-it-yourself).

**Do I need Vertica to read the notebook?**
No. The notebook is pre-executed and does not connect to a database. Open it on
GitHub, or read the `.html` or `.pdf` copy.

**Can I run this on a production database?**
No. See the disclaimer below. The scripts drop and recreate schemas, generate
very large amounts of data, and remove their own working directories on the
database host.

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
