# Stream scoring: a risk score for every session

A model that flags suspicious app sessions, served as a stream: sessions are replayed into Kafka, scored as they arrive (each one compared with the earlier sessions of its own account) and written to a file you can open. A broken record never stops the pipeline.

- **One command** (needs Docker and `make`): `make run`. It scores the 4,430 stream sessions in about 25 seconds and checks that every one got exactly one result.
- Model: a logistic regression on engineered features and on how far each session is from its account's own history, evaluated by holding out whole accounts.

Contents: [How to run it](#how-to-run-it) · [The model](#the-model) · [The pipeline](#the-pipeline) · [Assumptions](#assumptions) · [Repository layout](#repository-layout) · [Appendix: the experiments behind the features](#appendix-the-experiments-behind-the-features)

---

## How to run it

### Prerequisites

| For | You need |
|---|---|
| `make run` (the full pipeline) | **Docker with Compose v2** (the daemon must be running), **`make`**, about 1 GB of disk, internet for the first run, and port 9092 free (or set `KAFKA_HOST_PORT`). No Python needed. On Windows run `make` from **Git Bash** |
| `make run-local` (no Docker, no Kafka) | **Python 3.12** and internet for `pip`. The model is checked against the Python and library versions it was trained with, so another Python minor version is refused with a clear message. If your default `python3` is another version, run `make run-local PYTHON=python3.12`; on Debian and Ubuntu you also need the `python3.12-venv` package |

### Commands, in order

```bash
git clone https://github.com/Dlevinh755/kafka-risk-scoring.git
cd kafka-risk-scoring
make run
```

That is all. `make run` checks Docker, removes any previous run (containers, Kafka data, `output/*.jsonl`), builds one image, starts Kafka, creates the topic, replays `data/stream_sessions.csv` and scores it. Logs stay on the screen; **Ctrl+C stops everything**. The first run also pulls two images: expect about 2 minutes 40 seconds (a clean Ubuntu server took 3 min 46 s with the replay at 50 records per second, the default is now 200); later runs take about a minute.

### What you should see

1. Kafka becomes healthy (about 20 seconds) and the topic `sessions.raw` is created with 3 partitions.
2. The producer announces the replay: `replay_start ... rate=200/s records=4430 eta=22s`.
3. The scorer prints a progress line every 2 seconds and one warning per degraded record (8 in total), for example `degraded  reasons=['sensor_payload: invalid JSON']  session_id=h_003290`. `lag` jumps to a few hundred messages at the start and drains within seconds.
4. About 25 seconds later the scorer prints this summary (latency and throughput depend on your machine; the rest should match):

```
  stream records            4430
  scored, ok                4422
  scored, degraded          8
  dead letter               0
  flagged (is_flagged)      261
  latency per record        p50 28.7 ms, p95 82.8 ms
  throughput                287 records/s
  completeness check        PASS (every stream session_id has exactly one result)
```

5. The scorer keeps running until you press Ctrl+C; it then commits and exits with code 0 (`make` prints `Error 130`, which is just the Ctrl+C).

The 8 degraded records are the malformed rows of the stream file, two of each kind: missing `event_ts`, truncated `sensor_payload` JSON, `N/A` in `handshake_ms`, `-` in `retry_count`. They are still scored (see [failure behaviour](#behaviour-under-failure)). The dead-letter file is empty on this data; `make inject-bad` shows it working.

### Output

`output/scored.jsonl` has one line per scored session, `output/dead_letter.jsonl` one line per record that could not be scored. Both are plain files on your machine.

```json
{"session_id": "h_000458", "risk_score": 2e-05, "is_flagged": false, "status": "ok", "degraded_reasons": [], "model_version": "0.3.0", "scored_at": "2026-12-05T17:41:02.177+00:00", "latency_ms": 31.35, "account_id": "acct_0099", "n_past": 0, "observed": {"sensor_consistency": 0.62, "log_handshake_ms": 4.2139, "retry_count": 2.0, "n_sensors": 7.0, "mean_var": 1.1554, "min_var": 0.725, "n_perms": 4.0}}
{"session_id": "h_001175", "risk_score": 0.9891, "is_flagged": true, "status": "degraded", "degraded_reasons": ["event_ts: missing"], "model_version": "0.3.0", "scored_at": "2026-12-05T17:41:08.787+00:00", "latency_ms": 11.52, "account_id": "acct_0017", "n_past": 17, "observed": {"sensor_consistency": 0.022, "log_handshake_ms": 6.5095, "retry_count": 4.0, "n_sensors": 2.0, "mean_var": 0.978, "min_var": 0.791, "n_perms": 6.0}}
```

| Field | Meaning |
|---|---|
| `risk_score` | Probability-like score between 0 and 1 (higher is riskier). No class re-weighting is used, so the average score on held-out data matches the base rate (0.042 against 0.042) |
| `is_flagged` | `risk_score >= 0.123`, the lowest score that kept precision at 0.80 on held-out accounts. Configurable with `RISK_THRESHOLD` |
| `status`, `degraded_reasons` | `ok`, or `degraded` when a field the model uses was missing or unreadable (the reasons are listed) |
| `latency_ms` | Time the record spent in the scorer (the small batch it was scored in); it does not include waiting in Kafka |
| `account_id`, `n_past`, `observed` | The account, how many earlier sessions of it the scorer had seen (0 for its first session, which is scored without history), and the 7 values the account history keeps (shortened in the example). After a restart the scorer rebuilds its history from these |
| dead letter lines | `session_id` (if readable), `received_at`, `reasons`, and `raw` (the first 1,000 characters of the message) |

### Make targets

| Command | What it does |
|---|---|
| `make run` | The whole pipeline in Docker, from a clean state every time |
| `make summary` | Counts ok, degraded and dead-letter records in `output/` and checks that every stream `session_id` has exactly one result (PASS, or FAIL with exit code 1) |
| `make inject-bad` | While `make run` is going, sends five deliberately broken messages into the topic |
| `make down` | Stops everything and deletes the Kafka data |
| `make run-local` | Same scoring code on the same file, without Kafka or Docker (a few seconds after the first install) |
| `make train` | Retrains the model and rewrites `models/` (about 30 seconds). `python -m src.train --experiments` also runs the comparisons quoted below (a few minutes) |
| `make test` | Unit tests (the one that needs a Kafka broker skips itself when none is running) |
| `make setup` | Creates `.venv` with the pinned dependencies (the other local targets do this when needed) |

### Configuration

Everything is read from environment variables, or from a `.env` file next to the Makefile (copy `.env.example`); every one is optional. For example `REPLAY_RATE=20 make run`.

| Variable | Default | Meaning |
|---|---|---|
| `REPLAY_RATE` | `200` | Records per second the producer sends; `0` = as fast as possible |
| `RISK_THRESHOLD` | from `models/model_meta.json` | Scores at or above this are flagged |
| `KAFKA_HOST_PORT` | `9092` | Port Kafka is published on, on your machine (compose only) |
| `BATCH_SIZE`, `LOG_FORMAT`, `PROGRESS_INTERVAL_S` | `50`, `console`, `2` | Most records per model call; `json` for JSON log lines; seconds between progress lines |
| `RAW_TOPIC`, `CONSUMER_GROUP`, `KAFKA_BOOTSTRAP_SERVERS` | `sessions.raw`, `scorers`, `localhost:9092` (`kafka:19092` in the containers) | Topic, group and broker |
| `MODEL_PATH`, `MODEL_META_PATH`, `STREAM_CSV`, `OUTPUT_DIR` | `models/...`, `data/stream_sessions.csv`, `output` | File locations, relative to the project (matter for `make run-local` only) |

### Try breaking it

Run `make run` in one terminal and these in another. Each is safe to repeat.

```bash
make inject-bad          # five broken messages: 4 go to output/dead_letter.jsonl, 1 is scored as degraded
docker compose kill scorer     # simulate a crash (SIGKILL)
docker compose start scorer    # resumes from the last committed offset and rebuilds the account history from output/scored.jsonl
docker compose stop scorer     # a clean stop (SIGTERM): exit code 0 in about a second
make summary                   # still PASS: every session has exactly one line
```

```bash
# A model that cannot be loaded: the scorer refuses to start and says why (exit code 2).
# (Git Bash on Windows rewrites /app paths unless you put MSYS_NO_PATHCONV=1 in front.)
docker compose run --rm --no-deps -e MODEL_PATH=/app/models/missing.joblib scorer
```

### Verified on

- **Current version, Windows 11 with Docker Desktop (Docker 29.3.1, Compose 5.1.1), Git Bash, in a fresh clone** of the committed repository (a new directory, the commands of this README in order): `make run-local` (pinned dependencies installed from scratch in 145 seconds), `make run` (54 seconds including the build), `make summary`, `make inject-bad` (4 dead letters and 1 degraded line, still PASS), `make down` and `make test` (146 passed, 1 skipped) all behaved as described, with 4,422 ok, 8 degraded, 261 flagged and PASS. Kafka and `make run-local` give identical scores and `n_past` for all 4,430 sessions, and the clone had no untracked files afterwards (`.venv` and `output/` are ignored). Run directly, not through `make`: a clean stop (exit code 0 in 2 seconds), a wrong model path (exit code 2) and a SIGKILL of the scorer at 1,548 of 4,430 lines followed by a restart (4,430 lines, every score identical to an uninterrupted run).
- **Previous version (commit `50a202e`, before the account history), clean Ubuntu 22.04 server** (x86_64, 4 CPUs, Docker 29.3.0, Compose 5.1.1, GNU Make 4.3, fresh clone from GitHub, no images cached): `make run`, `make summary`, `make inject-bad`, kill, stop and restart, a missing model and Ctrl+C all behaved as described; first run 3 min 46 s. There `make run-local` is refused with a clear message, because the default `python3` is 3.10 and `python3.12-venv` is missing. A `python:3.12-slim` container (Python 3.12.16, no Docker inside) installed the pinned dependencies from scratch, passed 108 tests and ran `make run-local`. These two runs were not repeated on the current version.
- Not verified: macOS. If `output/` is not writable, the containers run as the user who ran `make` (`LOCAL_UID`/`LOCAL_GID`); a user who is not in the `docker` group needs `sudo` or to be added to it.

---

## The model

### The data

Synthetic. 15,368 training sessions from 140 accounts, 646 of them labelled suspicious (4.2%). The stream is 4,430 sessions from 40 *other* accounts, without labels, in time order (the train file is not). The column meanings are not documented, so where I describe them I am reading the names.

The decisive fact (see `notebooks/eda.ipynb`): **6 of the 140 accounts hold 90% of the positives.** 89% of their sessions are positive; everywhere else it is 0.43%. That shapes the features, the evaluation, and the idea of comparing each session with its own account's history.

### What I did to the raw columns, and why

The [appendix](#appendix-the-experiments-behind-the-features) has the evidence for each decision.

| Column | What I did | Why |
|---|---|---|
| `event_ts` | Parsed as ISO-8601 UTC. Features: hour of day as sine and cosine, and a weekend flag; missing or unparseable becomes NaN. It also puts each account's training sessions in time order | The night effect is the accounts, not the hour: inside each group of accounts it nearly vanishes. I kept the features because the brief asks for something derived from the timestamp, but they add nothing (PR-AUC 0.952 without them, 0.953 with). Treat them as weak |
| `sensor_payload` | Parsed JSON, summarised across sensors: number of sensors, mean and minimum variance. A truncated or invalid payload becomes NaN, **never "zero sensors"** | Fewer sensors and lower variance mean higher risk (1 sensor: 23% positive, 8 sensors: 0.4%), also outside the 6 accounts. Which sensor reported adds nothing beyond how many |
| `granted_permissions` | Split on `;`, normalised, counted | The count is the signal (1 permission: 0.8% positive, 9: 23%); individual permissions add nothing |
| `client_ua` | Three spellings of one thing, normalised with regular expressions to (OS, channel, version). Used to validate records (an unrecognised string makes a record degraded), **not fed to the model** | The version is constant within an account, so it identifies the account; OS and channel duplicate other columns. Adding the version changes nothing (0.953 both ways) |
| Numeric columns | Kept `sensor_consistency`, `handshake_ms`, `retry_count` (the strong ones), `session_duration_s`, `visible_network_count`; log of the two right-skewed columns; median imputation with a missing-value flag | The strong ones keep separating the classes outside the 6 accounts |
| **Account history** | For 7 features (`sensor_consistency`, `handshake_ms` (log), `retry_count`, `n_sensors`, `mean_var`, `min_var`, `n_perms`): how far this session is from the mean of the **earlier sessions of the same account** (`dev_*`); missing for an account's first session | Each account has its own normal level (83% of the variance of `sensor_consistency` is between accounts), so "unusual for this account" says more than "unusual overall". PR-AUC goes from 0.914 to 0.953 |
| Dropped | `hour_of_day`, the three `noise_*` columns, `process_count`, `storage_free_ratio`, `step_ratio`, `scan_duration_ms`, `ram_used_ratio`, `battery_level`, the three categorical columns, `account_id`, `session_id` | `hour_of_day` matches the hour of `event_ts` in only 4% of rows. The noise columns are noise; `process_count` and `storage_free_ratio` identify an account instead of describing behaviour. **`step_ratio` is `handshake_ms / (session_duration_s × 1000)`**, so it repeats two other columns. The rest got the smallest weights and removing them changes nothing |

### How the account history works

For each account the scorer keeps, for the 7 features, how many values it has seen and their sum. A session's `dev_*` feature is its value minus the account's mean over **earlier sessions only**; the session is added afterwards. No label is used, so the number can be computed while scoring, when the label does not exist yet. A missing value is skipped, never counted as zero.

One class (`src/history.py`) does this in training (each account's sessions in time order) and in the scorer (records in arrival order), so the two cannot drift apart: a test checks that streaming the real stream through the scorer gives the same scores as one offline pass. Because the features only use an account's own past, they can be computed before the cross-validation split; all sessions of an account sit in the same fold.

The model is a **logistic regression** inside one scikit-learn pipeline (feature builder, imputer, scaler, classifier) with 19 inputs: 12 about one session and 7 deviations. Gradient boosting with default settings scored lower (PR-AUC 0.933 against 0.953), so I kept the simple one. I did not tune anything.

### How I evaluated it, and why

**Five-fold cross-validation that holds out whole accounts** (`StratifiedGroupKFold` on `account_id`). The stream consists of accounts the model has never seen, and labels are concentrated in a few accounts, so a random split would let an account appear on both sides and reward memorising accounts. The stratification spreads the 6 suspicious accounts over the folds. With 4.2% positives I report PR-AUC (chance level is 0.042) and ROC-AUC, plus recall at a fixed precision of 0.80. Intervals come from resampling **accounts**, not rows, because the rows of one account are not independent.

### Expected performance on new data

| Metric (held-out accounts) | Value | 95% interval |
|---|---|---|
| ROC-AUC | 0.990 | 0.973 to 0.995 |
| PR-AUC (chance 0.042) | 0.953 | 0.837 to 0.977 |
| Recall at precision ≥ 0.80 | 0.930 | 0.778 to 0.969 |

PR-AUC per fold: 0.931 to 0.961 (0.918 to 0.934 without the history). The numbers come from `models/model_meta.json`; `python -m src.train --experiments` reproduces the comparisons (history, class weights, feature groups, model family, split scheme) in `models/experiments.json`. I do not expect exactly this on the stream: it depends on how many suspicious accounts the 40 stream accounts contain.

### What I am least confident about

1. **Everything rests on 6 suspicious accounts.** That is why the PR-AUC interval is wide (0.84 to 0.98). Quote the model as "around 0.95, possibly as low as 0.84".
2. **Outside those accounts the model is still weak in absolute terms.** On the 14,714 sessions of the other accounts (63 positives) ROC-AUC is 0.915 and PR-AUC 0.159 (chance 0.0043, so about 37 times chance, but low). It was 0.096 before the history; the gain rests on 63 positives, so I call it likely, not proven.
3. **The stream may not look like the training data.** `sensor_consistency` is lower in the stream (median 0.76 against 0.85) and 5.9% of stream sessions are flagged against a 4.2% positive rate in training. That could be more suspicious accounts or drift; without labels I cannot tell.
4. **The history makes the model depend on state.** The first session of every account is scored without history. An account that sends damaged or hostile values can move its own baseline (a running mean has no clipping). It also assumes an account's sessions arrive in time order, which holds for this stream but not in general.
5. **The feature choices were made looking at all 140 training accounts**, so the cross-validation number is somewhat optimistic. I kept the time features although they did not help, and the flag threshold (0.123) was chosen on the same 6 accounts.
6. The data is synthetic, and what each column means is my reading of its name.

---

## The pipeline

### Architecture

```
 data/stream_sessions.csv
        |   producer: one message per row, every value kept as text, REPLAY_RATE msg/s,
        v   keyed by account_id
 +---------------------+
 | Kafka: sessions.raw |   3 partitions, single broker (KRaft)
 +---------------------+
        |   scorer (consumer group "scorers"): takes up to 50 messages at a time
        v
   validate (needs a session_id) -> skip sessions already scored
        -> parse -> account history (compare with the account's earlier sessions, in memory)
        -> model -> score                                       (one model call per batch)
        |                                           \
        v                                            v
 output/scored.jsonl  --- rebuilds the history       output/dead_letter.jsonl
 (status ok or degraded; every line also             (cannot be identified or scored)
  carries what the history needs)   at start-up
   offset committed only after the line is written and flushed

 Offline:  data/sessions_train.csv --python -m src.train--> models/model.joblib + models/model_meta.json   (committed)
```

Four compose services: `kafka`, `init-topics` (creates the topic, then exits), `producer` (exits when the file is replayed), `scorer` (runs until stopped). One image serves both Python services.

### Why this design

- **A queue and a plain Python consumer** is enough here: 4,430 records, each scored independently of other accounts. Flink or Spark would add a JVM, a bigger image and a harder way to run a scikit-learn model, and would make "runs on a machine that is not mine" riskier. The scoring logic is a plain function (messages in, results out), so it can move into Flink or Spark later without being rewritten.
- **Kafka** gives what a real deployment needs and this task asks about: replay, offsets, consumer lag, scaling by partitions. The price is more moving parts than a script; `make run-local` runs the same code without them.
- **The producer keeps raw text and does no validation**, so malformed records reach the scorer exactly as sent. Messages are **keyed by `account_id`**: an account's sessions stay in one partition, in order, which the history needs. Replay is at a fixed rate, not at the original timestamps (the file spans 60 days).
- **The history is state in the scorer, rebuilt from the output file.** The scorer holds a count and a sum per account and feature in memory. Every scored line carries the values the history needs (`account_id`, `observed`), so `scored.jsonl` is both the result and the log the state is rebuilt from at start-up: no database, no second system, one line is the single commit point. Two rules keep the counts right under at-least-once delivery: a session already written (or repeated inside a batch) is skipped *before* it can touch the history, and a batch updates the history only once it has been scored.
- **Scoring in small batches** (up to 50 messages or 0.2 seconds): the cost is mostly fixed per model call. Batching raised throughput about 20 times (about 66 to 1,350 records per second through Kafka on my laptop, measured before the history was added).
- **Traded away:** exactly-once delivery, a stored output (a file, not a database or a topic), more than one scorer writing at once, and history that outlives the output file or moves with an account to another scorer.

**At 100 times the volume** I would: raise the partition count and run several scorers in the same consumer group; keep the account history in a state store with a changelog (Flink or Kafka Streams state, or Redis keyed by account) so scorers can fail over and rebalance without losing it; write results to a `sessions.scored` topic and let a sink load a database or warehouse; make the dead-letter queue a topic with a replay tool; add a schema registry; and move scoring behind a model server if the model got heavier.

### From training to the running pipeline

`python -m src.train` writes `models/model.joblib` (the whole pipeline, feature builder included) and `models/model_meta.json` (version, threshold, feature list, history features, metrics, and the Python and library versions used). Both are committed, so nothing needs retraining, and the Dockerfile copies them into the image. At start-up the scorer loads the metadata first and **refuses to run if the Python minor version or any of the four library versions differ** from training, or if the model was trained with other history features than the code tracks. Every output line carries the `model_version`. Training and serving share the same code: the feature builder is the first step of the saved pipeline, and the history is one class used by both.

### Behaviour under failure

| Situation | What happens |
|---|---|
| **A malformed record that still has a `session_id`** (truncated JSON payload, missing timestamp, text where a number belongs) | Still scored: the unreadable field becomes missing (never zero) and is replaced by the training median; the line is marked `status: degraded` with the reason. Dropping such records would let anyone evade scoring by sending broken data. The account history skips a missing value |
| **A record that cannot be identified or scored** (not JSON, no `session_id`, a list where a single value belongs, an error inside scoring) | Written to `dead_letter.jsonl` with the reasons and the raw message; the loop goes on and the history is untouched. If a whole batch makes the model fail, the records are retried one by one so only the guilty one is lost |
| **The model cannot be loaded** (missing or corrupt file, other Python or library versions, other history features) | The scorer stops at start-up with exit code 2 and a message that says which. It never outputs default scores |
| **The consumer falls behind** | Messages wait in Kafka (nothing is lost) and the progress line shows `lag`. At the default rate it keeps up (about ten messages of lag after the start-up burst); `REPLAY_RATE=0` shows it filling and draining. To scale, add scorers to the group (up to 3, one per partition), each writing its own file; an account that moves to another scorer starts with an empty history, so real scale-out needs the shared state store above |
| **The scorer is killed or crashes** | Offsets are committed only after the output line is flushed (at-least-once). On restart the scorer rebuilds the history from `output/scored.jsonl`, re-reads at most the last uncommitted messages, and skips sessions already written (a `duplicate` outcome, not written and not counted in the history). **Checked with a real SIGKILL at 1,548 of 4,430 lines:** the run finished with 4,430 lines, 41 redelivered messages were skipped, and every score and `n_past` equalled an uninterrupted run. Kafka notices a dead consumer within 10 seconds (`session.timeout.ms`) |
| **A clean stop** (Ctrl+C, `docker stop`) | The scorer finishes the message in hand, commits, leaves the group and exits with code 0 |
| **The broker is down or slow** | The client reconnects by itself; the scorer logs a warning at most every 10 seconds and keeps running |

### Before this could run in production

- Monitoring and alerts: consumer lag, dead-letter rate, share of degraded records, score distribution, share of sessions scored without history; drift checks on inputs and scores.
- Retraining with delayed labels, and a model registry with staged rollouts (shadow, then canary).
- A durable, shared state store for the account history, with a time-to-live and a plan for rebalances; robust statistics (clipping or a median) so one account cannot drag its own baseline.
- A durable, idempotent sink; the dead-letter queue as a topic with replay; a schema registry.
- Kafka with several brokers, replication, authentication and TLS; container hardening (restart policy, health checks, resource limits, image scanning, pinned image versions); CI that runs the full pipeline; load tests.
- A threshold chosen from the real cost of a false alarm and a miss, not from precision 0.80 on 6 accounts.

---

## Assumptions

- A record is "malformed" if a field the model uses is missing or unreadable. It is scored if it still has a `session_id`, and dead-lettered otherwise.
- Each session is compared with the earlier sessions of its account in arrival order (the stream file is in time order and the replay keeps an account in one partition). Stream accounts are new, so each starts with no history and builds it during the replay.
- Stream labels are never used; the file only drives the replay and the completeness check.
- One scorer writes `output/`; running several needs one output file each.

## Repository layout

```
src/        features.py (shared by training and serving)  history.py (per-account history)  train.py  scoring.py
            schemas.py  settings.py  output.py  producer.py  scorer.py  run_local.py  summary.py  stream_file.py  log.py
tests/      unit tests, and an end-to-end test that uses a real Kafka broker when one is running
models/     model.joblib  model_meta.json  experiments.json
notebooks/  eda.ipynb  (the evidence behind the feature decisions)
data/       the two CSV files
output/     written by the pipeline (not committed)
Dockerfile  docker-compose.yml  Makefile  requirements.txt  requirements-dev.txt  .env.example
```

---

## Appendix: the experiments behind the features

Each experiment has four steps: the **idea** (why I looked), the **experiment** (what I ran), the **result** and the **conclusion**. Numbers come from `notebooks/eda.ipynb` (sections 2 to 12) and `python -m src.train --experiments`, so each can be reproduced. Cross-validation holds out whole accounts. "Outside the 6" means outside the 6 accounts that hold most of the positives.

### 1. Where are the labels?

- **Idea:** the stream is made of unseen accounts, so I need to know whether the label depends on the account before choosing a split or features.
- **Experiment:** positive rate per account for the 140 training accounts.
- **Result:** 54 accounts have a positive, but **6 have more than half** of their sessions positive and hold 90% of all positives (89.1% positive there, 0.43% elsewhere). The stream has 40 accounts, none in train.
- **Conclusion:** evaluate by holding out whole accounts, and keep columns that only identify an account out of the model. Everything rests on 6 suspicious accounts plus 63 isolated positives, hence the intervals.

### 2. `event_ts` and `hour_of_day`

- **Idea:** suspicious sessions may happen at night or at weekends; `hour_of_day` may be a shortcut for the same thing.
- **Experiment:** label rate by hour, then split by suspicious and other accounts; compare `hour_of_day` with the hour of `event_ts`.
- **Result:** night 5.8% positive, day 3.0%, but inside each group the gap nearly vanishes (90.4% against 87.4% in the 6 accounts, 0.47% against 0.40% elsewhere): the suspicious accounts are simply more active at night (59% of their sessions against 42%). `hour_of_day` equals the hour of `event_ts` in 4.0% of rows, which is chance.
- **Conclusion:** the effect is the accounts, not the hour. I kept sine, cosine and a weekend flag because the brief asks for timestamp features, but they add nothing (0.952 without, 0.953 with) and the cosine drifts moderately against the stream (PSI 0.145). `hour_of_day` is dropped.

### 3. `sensor_payload`

- **Idea:** the JSON has structure a model cannot read as text: which sensors reported, and how spread their values are.
- **Experiment:** parse every payload; label rate by number of sensors and with or without each of the 8 sensors; the same for mean and minimum variance.
- **Result:** 1 sensor: 23% positive, 2: 12%, 4: 5.5%, 8: 0.4%. Each sensor's presence moves the rate only from about 0.036 to 0.052, all alike. Lower variance means higher risk and survives without the 6 accounts (AUC 0.35 for the count, 0.18 for the mean variance).
- **Conclusion:** how many sensors reported and how spread they are matter, not which ones: `n_sensors`, `mean_var`, `min_var`. A truncated payload becomes NaN, never "zero sensors", or a broken record would look like the riskiest one.

### 4. `granted_permissions`

- **Idea:** the list could carry signal in particular permissions or in how many there are.
- **Experiment:** label rate by count and with or without each of the 10 permissions; then ten per-permission flags added to the model.
- **Result:** 1 permission: 0.8% positive, 9 permissions: 23%. Every single permission has a lift of 1.14 to 1.55, all the same direction. The ten flags give PR-AUC 0.952, no gain.
- **Conclusion:** the count is the signal and no permission stands out: one feature, `n_perms`.

### 5. `client_ua`

- **Idea:** three spellings of one string; normalised it could give OS, channel and app version.
- **Experiment:** parse with three regular expressions; compare OS and channel with the existing columns; count versions per account; label rate by version with and without the 6 accounts; add the version to the model.
- **Result:** every row parses. OS and channel equal `os_family` and `app_build_channel` in 100% of rows. Every account has exactly one version. Label rate by version 3 to 6: 0.5%, 6.2%, 2.2%, 10.4% overall, but 0.5%, 0.5%, 0.4%, 0.3% without the 6 accounts. Adding the version changes nothing (0.953).
- **Conclusion:** the version identifies the account and the rest is duplicated, so the string only validates the record. It is not a model input.

### 6. Numeric columns

- **Idea:** a column that works only because of the 6 accounts, and is almost constant inside an account, tells the model which account it sees, not what the session does. Missing values and long tails also need a decision.
- **Experiment:** per column, AUC against the label overall and outside the 6, and `account_share` (the share of the variance explained by the account; 1.0 means constant within an account); label rate when `sensor_consistency` (4%) or `battery_level` (7%) is missing; skewness before and after a logarithm.
- **Result:** `sensor_consistency` AUC 0.041 (0.280 outside the 6), `handshake_ms` 0.937 (0.682), `retry_count` 0.863 (0.720): strong and they survive. `noise_a`, `process_count`, `storage_free_ratio` have `account_share` 0.94, 0.89, 0.83 and AUC near 0.5 outside the 6; `noise_b`, `noise_c` are noise (AUC 0.51, 0.50). Missing values carry no signal (label rate 0.035 against 0.042, and 0.052 against 0.041). A logarithm brings the skewness of the four right-skewed columns from between 1.9 and 4.4 to about 0.
- **Conclusion:** keep the strong columns plus two weak harmless ones, drop the account-identifying and noise columns, impute with the median and a missing flag (a value that cannot be read is never replaced by zero), and take `log(x + 1e-6)` of the skewed columns.

### 7. Stream against train, and the malformed records

- **Idea:** the model is only as good as the next population looks like the training one, and the stream is said to contain broken records.
- **Experiment:** category levels, a KS statistic per numeric column, and a column-by-column check of the raw stream text for anything train never shows.
- **Result:** no category level appears only in the stream. The largest shifts are `noise_a` (KS 0.18, an account-level column) and `sensor_consistency` (KS 0.12, median 0.76 against 0.85). Exactly 8 malformed records, two of each kind: missing `event_ts`, truncated payload JSON, `N/A` in `handshake_ms`, `-` in `retry_count`. All 8 still have a `session_id`.
- **Conclusion:** the pipeline scores these 8 as degraded rather than dropping them; only a record without a `session_id` goes to the dead letter. The lower `sensor_consistency` is what I cannot explain without labels: more suspicious accounts, or drift.

### 8. Account history and time order

- **Idea:** 83% of the variance of `sensor_consistency` and 59% of `handshake_ms` lie between accounts, so each account has its own normal level; and each account has about 110 sessions in time order, so earlier ones exist when a session is scored.
- **Experiment:** for 8 features, the mean of the account's earlier sessions and the deviation of the session from it (label-free, past only); AUC against the label for the raw value, the past mean and the deviation; plus the gap between sessions and whether a bad session follows a bad one.
- **Result:** the past mean recognises the suspicious accounts better than one session does (`n_perms` AUC 0.65 to 0.92, `retry_count` 0.86 to 0.94). Outside the 6 it carries nothing (0.44 to 0.54), but **the deviation beats the raw value**: `handshake_ms` 0.76 against 0.68, `sensor_consistency` 0.82 against 0.72 (direction ignored). Timing carries nothing: AUC 0.50 for the gap, and after a bad session the next one outside the 6 is never bad (0 of 61; the 63 isolated positives sit in 48 accounts).
- **Conclusion:** use the deviation from the account's own past, and nothing about timing or sequences. This replaced my first assumption that "a new account has no history": the history builds up inside the stream.

### 9. Does the history help the model?

- **Idea:** a better single-column AUC does not prove a better model.
- **Experiment:** the 7 deviation features added to the logistic regression, same account-held-out folds (`python -m src.train --experiments`).
- **Result:** PR-AUC 0.914 to **0.953**, recall at precision 0.80 from 0.879 to 0.930, Brier 0.010 to 0.006, the lower end of the PR-AUC interval from 0.73 to 0.84. Outside the 6, PR-AUC 0.096 to 0.159. Every fold is higher (0.931 to 0.961 against 0.918 to 0.934).
- **Conclusion:** shipped. The cost is state in the scorer. Limits: I chose the features looking at all training accounts, and the gain outside the 6 rests on 63 positives.

### 10. Redundancy between features

- **Idea:** features that carry the same information make weights unreadable, and `step_ratio` looked like a ratio.
- **Experiment:** pairwise Spearman correlation, then VIF (how well the other features rebuild this one); then `step_ratio` against `handshake_ms / (session_duration_s × 1000)`.
- **Result:** no pair correlates above 0.71, yet three log columns have VIF 1,396 (`step_ratio`), 737 and 664; everything else is at most 2.04. `step_ratio` matches the ratio with correlation 0.99998; in logs the fit is exact (R2 0.9993, coefficients +0.995 and -0.995).
- **Conclusion:** `step_ratio` is not an independent signal, so calling it a strong column was my mistake; it is dropped. Pairwise correlation alone would not have found it: the relation involves three columns.

### 11. Is anything non-stationary?

- **Idea:** if the label rate or a feature drifts over the two months of train, or between train and stream, the evaluation is optimistic.
- **Experiment:** label rate by week; rank correlation of each feature with time; KS between the halves of train; trend inside each account; PSI of each feature between train and stream and between the halves of the stream. (The data are sessions of many accounts, not one series, so I used trends and distribution shifts instead of a unit-root test.)
- **Result:** label rate by week 0.036 to 0.048; no feature has a trend; KS between halves at most 0.02; a trend inside an account shows for at most 2% of accounts (chance is 1%). Train against stream, PSI is below 0.25 everywhere (`hour_cos` 0.145, `sensor_consistency` 0.079, the rest below 0.03), and the halves of the stream agree (at most 0.013).
- **Conclusion:** nothing needs detrending. The time features are the only ones that shift moderately, one more reason not to lean on them.

### 12. Do the weak and redundant features earn their place?

- **Idea:** with 6 suspicious accounts, every extra input is a chance to memorise.
- **Experiment:** remove `log_step_ratio`, the three weakest numeric columns, the three categorical columns and the time features, one group at a time and together, from the first 19-feature set (3 fold assignments); change the regularisation.
- **Result:** baseline PR-AUC 0.915. Dropping `log_step_ratio` 0.915, the three weak columns 0.916, the categorical columns 0.917, the time features 0.920; all together (9 features) **0.922**, recall 0.894 against 0.882. Regularisation C=0.1 and C=10: 0.917 and 0.916.
- **Conclusion:** ten of the 19 features added nothing, so the model was slimmed to 12 (the time features stayed, see 2). The differences are within fold-to-fold noise (about 0.005): "no worse and simpler", not "better".

### 13. Do combined or curved features help?

- **Idea:** a linear model cannot form products by itself, but sums, differences and log-ratios add nothing to it, so only non-linear terms could help; and a strong feature that bends would be misread.
- **Experiment:** all squares and products of the 8 strongest columns; pairwise products only; four plain-meaning ratios (retries per minute, scan share of the session, permissions per sensor, spread of the sensor variances); one product; gradient boosting, which looks for interactions itself. Then the log-odds of the label in 8 bins per feature (fit of a line, R2), and a 5-knot cubic spline added for one feature at a time and for all twelve, compared by out-of-fold log-loss (baseline 0.0379, fold-to-fold spread 0.001).
- **Result:** baseline PR-AUC 0.915. Squares and products 0.908, pairwise products 0.919, ratios 0.916, one product 0.915, gradient boosting 0.902. The strong features are nearly straight (R2 0.86 to 0.99). A curve for one feature changes the log-loss by between -0.0004 and +0.0015; curves for all twelve make it worse (+0.0044).
- **Conclusion:** nothing beats the baseline beyond noise and many inputs hurt: across columns the signal is additive, and a linear model on logs is enough for one session. What helped was combining across rows (experiment 9). A very narrow threshold effect would escape a 5-knot spline, and 63 isolated positives give little power to see small effects.

### 14. Model family, class weights and the split

- **Idea:** the brief says model quality is not graded, so the simplest model with good features should win unless something clearly beats it; and a random split should look better by letting an account sit on both sides.
- **Experiment:** logistic regression against gradient boosting with default settings; with and without `class_weight="balanced"`; account-held-out folds against random folds.
- **Result:** PR-AUC 0.953 against 0.933 for boosting. Balanced weights give 0.951 but raise the average score to 0.091 against a true rate of 0.042 (Brier 0.022 against 0.006). Account-held-out and random folds both give 0.953.
- **Conclusion:** logistic regression, no class weights (so the score stays close to a probability and the threshold is easier to explain), no tuning. There is no gap between the splits any more, because no account-identifying column is used and the history uses no labels; the account-held-out split costs nothing and is the right protocol for new accounts, so I kept it.
