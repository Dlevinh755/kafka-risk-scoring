# Stream scoring: a risk score for every session

A model that flags suspicious app sessions, served as a stream: sessions are replayed into Kafka one by one, scored as they arrive, and written to a file you can open. A broken record never stops the pipeline.

- **One command** (needs Docker and `make`): `make run`
- Scores 4,430 stream sessions in about 25 seconds and checks that every one of them got exactly one result.
- Model: a logistic regression on engineered features, evaluated by holding out whole accounts.

Contents: [How to run it](#how-to-run-it) · [The model](#the-model) · [The pipeline](#the-pipeline) · [Assumptions](#assumptions) · [Repository layout](#repository-layout)

---

## How to run it

### Prerequisites

| For | You need |
|---|---|
| `make run` (the full pipeline) | **Docker with Compose v2** (the daemon must be running), **`make`**, about 1 GB of disk for images, internet for the first run, and port 9092 free (or set `KAFKA_HOST_PORT`). No Python needed. On Windows run `make` from **Git Bash** |
| `make run-local` (no Docker, no Kafka) | **Python 3.12** and internet for `pip`. The model is checked against the Python and library versions it was trained with, so another Python minor version is refused with a clear message. If your default `python3` is another version, run `make run-local PYTHON=python3.12`; on Debian and Ubuntu you also need the `python3.12-venv` package |

### Commands, in order

```bash
git clone https://github.com/Dlevinh755/kafka-risk-scoring.git
cd kafka-risk-scoring
make run
```

That is all. `make run` checks Docker, removes any previous run (containers, Kafka data, `output/*.jsonl`), builds one image, starts Kafka, creates the topic, replays `data/stream_sessions.csv` and scores it. Logs stay on the screen; **Ctrl+C stops everything**.

The first run also pulls two images and builds the application image. On a clean Ubuntu server with nothing cached it took **3 minutes 46 seconds** from `make run` to the summary when the replay ran at 50 records per second: 2 minutes 17 seconds to pull, build and start Kafka, plus the 88-second replay. At the default of 200 per second the replay takes 22 seconds, so expect about 2 minutes 40 seconds. Later runs reuse the images and take about a minute.

### What you should see

1. Kafka becomes healthy (about 20 seconds) and the topic `sessions.raw` is created with 3 partitions.
2. The producer announces the replay: `replay_start ... rate=200/s records=4430 eta=22s`.
3. The scorer prints a progress line every 2 seconds, and one warning line per degraded record (8 in total, at random moments):
   `degraded  reasons=['sensor_payload: invalid JSON']  session_id=h_003290`
4. About 25 seconds later all partitions report the end of the stream and the scorer prints this summary (latency and throughput depend on your machine; the rest should match). The scorer starts a few seconds after the producer, so the progress lines show `lag` jumping to a few hundred messages and draining within seconds:

```
  stream records            4430
  scored, ok                4422
  scored, degraded          8
  dead letter               0
  flagged (is_flagged)      251
  latency per record        p50 61.3 ms, p95 97.8 ms
  throughput                290 records/s
  completeness check        PASS (every stream session_id has exactly one result)
```

5. The scorer keeps running, waiting for more messages, until you press Ctrl+C. It then finishes the message in hand, commits, and exits with code 0. (`make` then prints `Error 130` or `Interrupt`; that is just the Ctrl+C. Kafka itself exits with code 143, which is how it reports being stopped.)

The 8 degraded records are the malformed rows in the stream file, two of each kind: missing `event_ts`, truncated `sensor_payload` JSON, `N/A` in `handshake_ms`, and `-` in `retry_count`. They are still scored (see [failure behaviour](#behaviour-under-failure)). The dead-letter file is empty on this data; `make inject-bad` shows it working.

### Output

`output/scored.jsonl` has one line per scored session, `output/dead_letter.jsonl` one line per record that could not be scored. Both are plain files on your machine.

```json
{"session_id": "h_000458", "risk_score": 0.000725, "is_flagged": false, "status": "ok", "degraded_reasons": [], "model_version": "0.1.0", "scored_at": "2026-12-05T12:43:25.740+00:00", "latency_ms": 40.9}
{"session_id": "h_001175", "risk_score": 0.999268, "is_flagged": true, "status": "degraded", "degraded_reasons": ["event_ts: missing"], "model_version": "0.1.0", "scored_at": "2026-12-05T12:43:33.679+00:00", "latency_ms": 78.34}
```

| Field | Meaning |
|---|---|
| `risk_score` | Probability-like score between 0 and 1 (higher is riskier). No class re-weighting is used, so the average score on held-out data matches the base rate (0.043 against 0.042) |
| `is_flagged` | `risk_score >= 0.265`, the lowest score that kept precision at 0.80 on held-out accounts. Configurable with `RISK_THRESHOLD` |
| `status`, `degraded_reasons` | `ok`, or `degraded` when a field the model uses was missing or unreadable (the reasons are listed) |
| `latency_ms` | Time the record spent in the scorer (the small batch it was scored in); it does not include waiting in Kafka |
| dead letter lines | `session_id` (if readable), `received_at`, `reasons`, and `raw` (the first 1,000 characters of the message) |

### Make targets

| Command | What it does |
|---|---|
| `make run` | The whole pipeline in Docker. Starts from a clean state every time |
| `make summary` | Counts ok, degraded and dead-letter records in `output/` and checks that every stream `session_id` has exactly one result (PASS or FAIL, exit code 1 on FAIL). Runs in a container when Docker is available, otherwise in the local Python environment |
| `make inject-bad` | While `make run` is going, sends five deliberately broken messages into the topic |
| `make down` | Stops everything and deletes the Kafka data |
| `make run-local` | Same scoring code on the same file, without Kafka or Docker (takes a few seconds after the first install) |
| `make train` | Retrains the model and rewrites `models/` (about 20 seconds). `python -m src.train --experiments` also runs the comparisons quoted below (about 2 minutes) |
| `make test` | Unit tests. A test that needs a Kafka broker skips itself when none is running |
| `make setup` | Creates `.venv` and installs the pinned dependencies (the other local targets do this when needed) |

### Configuration

Everything is read from environment variables, or from a `.env` file next to the Makefile (copy `.env.example`); every one is optional. For example `REPLAY_RATE=20 make run`. The file-location variables (the last row) only matter for `make run-local`; inside Docker the files are in fixed places.

| Variable | Default | Meaning |
|---|---|---|
| `REPLAY_RATE` | `200` | Records per second the producer sends; `0` = as fast as possible. `REPLAY_RATE=20 make run` to watch it more slowly (about 3.5 minutes) |
| `BATCH_SIZE` | `50` | Most records scored in one model call |
| `RISK_THRESHOLD` | from `models/model_meta.json` | Scores at or above this are flagged |
| `LOG_FORMAT` | `console` | `json` for one JSON object per log line |
| `PROGRESS_INTERVAL_S` | `2` | Seconds between progress lines |
| `KAFKA_HOST_PORT` | `9092` | Port Kafka is published on, on your machine (compose only) |
| `RAW_TOPIC`, `CONSUMER_GROUP` | `sessions.raw`, `scorers` | Topic and consumer group |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` (`kafka:19092` in the containers) | Where the broker is |
| `MODEL_PATH`, `MODEL_META_PATH`, `STREAM_CSV`, `OUTPUT_DIR` | `models/...`, `data/stream_sessions.csv`, `output` | File locations, relative to the project |

### Try breaking it

Run `make run` in one terminal and these in another. Each is safe to repeat.

```bash
make inject-bad          # five broken messages: 4 go to output/dead_letter.jsonl, 1 is scored as degraded
make summary             # still PASS (the extra rows are not part of the stream file)
```

```bash
docker compose kill scorer     # simulate a crash (SIGKILL)
docker compose start scorer    # picks up from the last committed offset; no duplicate lines are written
docker compose stop scorer     # a clean stop (SIGTERM): exits with code 0 in about a second
make summary                   # PASS: every session still has exactly one line
```

```bash
# A model that cannot be loaded: the scorer refuses to start and says why (exit code 2).
# (Git Bash on Windows rewrites /app paths unless you put MSYS_NO_PATHCONV=1 in front.)
docker compose run --rm --no-deps -e MODEL_PATH=/app/models/missing.joblib scorer
```

`REPLAY_RATE=0 make run` sends the whole file at once; the scorer's progress lines show `lag` rising and draining.

### Verified on

| Environment | What was run | Result |
|---|---|---|
| Windows 11, Docker Desktop (Docker 29.3.1, Compose 5.1.1), Git Bash, GNU Make 4.4.1 | `make run`, `make summary`, `make inject-bad`, stop, kill and restart of the scorer, a wrong model path, 109 tests | Everything above behaves as described. `make run` takes about 65 seconds from the command to the summary once the images exist |
| Ubuntu 22.04.5 LTS server, x86_64, 4 CPUs and 7.7 GB RAM, Docker 29.3.0, Compose 5.1.1, GNU Make 4.3, a fresh clone of this repository from GitHub, no images cached, a user in the `docker` group | `make run`, `make summary`, `make inject-bad`, kill, stop and restart of the scorer, a missing model, Ctrl+C | Everything above behaves as described, with the same counts. First run **3 min 46 s** to the summary. Files in `output/` belong to the user who ran `make`. `make run-local` is refused there with a clear message, because the default `python3` is 3.10 and `python3.12-venv` is not installed |
| Linux (`python:3.12-slim` container: kernel 5.15, Python 3.12.16, GNU Make 4.4.1), without Docker inside | Pinned dependencies installed from scratch, `make test`, `make run-local` | 108 tests pass (the Kafka test skips itself), the model trained on Windows loads, and `make run-local` gives the same counts as above |

Not verified: macOS. If `output/` is not writable, the containers run as the user who ran `make` (`LOCAL_UID`/`LOCAL_GID`); a user who is not in the `docker` group needs `sudo` or to be added to it.

---

## The model

### The data

Synthetic. 15,368 training sessions from 140 accounts, 646 of them labelled suspicious (4.2%). The stream is 4,430 sessions from 40 *other* accounts, without labels. The column meanings are not documented, so where I describe them I am reading the names.

The decisive fact (see `notebooks/eda.ipynb`): **6 of the 140 accounts hold 90% of the positives.** 89% of their sessions are positive; everywhere else it is 0.43%. That shapes both the features and the evaluation.

### What I did to the raw columns, and why

| Column | What I did | Why |
|---|---|---|
| `event_ts` | Parsed as ISO-8601 UTC. Features: hour of day as sine and cosine, and a weekend flag. Missing or unparseable becomes NaN | The hour pattern in the labels looks real (night: 5.8% positive, day: 3.0%) but disappears inside each group of accounts: the suspicious accounts are just more active at night. I kept the three features because they are cheap and plausible, but the comparison below shows they do not help (PR-AUC 0.911 with, 0.919 without). Treat them as weak |
| `sensor_payload` | Parsed JSON, summarised across sensors: number of sensors, mean and minimum variance. A truncated or invalid payload becomes NaN, **never "zero sensors"** | Fewer sensors and lower variance mean higher risk (1 sensor: 23% positive, 8 sensors: 0.4%), and the effect survives removing the 6 accounts. Which sensor reported adds nothing beyond how many |
| `granted_permissions` | Split on `;`, normalised, counted | The count carries the signal (1 permission: 0.8% positive, 9: 23%). Every individual permission shows the same lift, and 10 per-permission flags did not improve the model |
| `client_ua` | Three spellings of one thing, normalised with regular expressions to (OS, channel, version). Used to validate records (an unrecognised string is reported as a degraded reason), **not fed to the model** | The app version is constant within each account, so it identifies the account; once the 6 accounts are removed the label rate is flat across versions (0.5%, 0.5%, 0.4%, 0.3% for versions 3 to 6). OS and channel duplicate other columns. Adding the version to the model scored lower (0.906) |
| Other numeric columns | Kept `sensor_consistency`, `handshake_ms`, `retry_count`, `step_ratio` (the strong ones) and four weaker ones; log transform on the four right-skewed columns; median imputation with a missing-value flag | `sensor_consistency` (low is risky), `handshake_ms` and `retry_count` keep separating the classes even outside the 6 accounts |
| Dropped | `hour_of_day`, `noise_a`, `noise_b`, `noise_c`, `process_count`, `storage_free_ratio`, and always `account_id` and `session_id` | `hour_of_day` matches the hour of `event_ts` in only 4% of rows (chance level). `noise_b` and `noise_c` are noise. `noise_a`, `process_count` and `storage_free_ratio` mostly differ *between* accounts and carry no signal outside the 6 accounts: they identify an account instead of describing behaviour |

The notebook shows the evidence for each decision, including a table of how much of each column is explained by the account alone.

The model is a **logistic regression** inside one scikit-learn pipeline (feature builder, imputer, scaler, one-hot encoder, classifier). A gradient-boosting model with default settings, run once as a comparison, scored lower (PR-AUC 0.897 against 0.911), so I kept the simple one. I did not tune anything.

### How I evaluated it, and why

**Five-fold cross-validation that holds out whole accounts** (`StratifiedGroupKFold` on `account_id`). The stream consists of accounts the model has never seen, and labels are concentrated in a few accounts, so a random split would let the same account appear on both sides and reward memorising accounts. The stratification spreads the 6 suspicious accounts over the folds. With 4.2% positives I report PR-AUC (chance level is 0.042) and ROC-AUC, plus recall at a fixed precision of 0.80. Intervals come from resampling **accounts**, not rows, because the rows of one account are not independent.

### Expected performance on new data

| Metric (held-out accounts) | Value | 95% interval |
|---|---|---|
| ROC-AUC | 0.987 | 0.965 to 0.993 |
| PR-AUC (chance 0.042) | 0.911 | 0.726 to 0.959 |
| Recall at precision ≥ 0.80 | 0.878 | 0.572 to 0.949 |

PR-AUC per fold: 0.915 to 0.932. These come from `models/model_meta.json`; `python -m src.train --experiments` reproduces the comparisons in `models/experiments.json`:

| Question | Result (PR-AUC unless noted) |
|---|---|
| Hold out accounts, or split rows at random? | 0.911 against 0.926. The gap is small because the account-identifying columns were already removed (the notebook shows which they are) |
| Reweight the classes (`class_weight="balanced"`)? | 0.910 against 0.911, but the average score becomes 0.104 against a true rate of 0.042 (Brier 0.031 against 0.010). Not used, so scores stay close to probabilities |
| Without the time features | 0.919 |
| Without the permission count | 0.904 |
| Plus per-permission flags / plus the app version | 0.910 / 0.906 |
| Numeric columns only | 0.872 |
| Gradient boosting instead of logistic regression | 0.897 |

I do not expect that exact number on the stream: it depends on how many suspicious accounts the 40 stream accounts contain.

### What I am least confident about

1. **Everything rests on 6 suspicious accounts.** That is why the interval for PR-AUC is wide (0.73 to 0.96). Quote the model as "around 0.9, possibly as low as 0.7".
2. **Outside those 6 accounts the model is weak in absolute terms.** On the 14,714 sessions of the other accounts (63 positives) ROC-AUC is 0.885 but PR-AUC is only 0.094 (chance 0.0043: about 22 times chance, still low). A stream full of isolated bad sessions would look worse than the headline.
3. **The stream may not look like the training data.** `sensor_consistency` is lower in the stream (median 0.76 against 0.85) and 5.7% of stream sessions are flagged against a 4.2% positive rate in training. That could be more suspicious accounts or drift; without labels I cannot tell.
4. **The features are stateless.** An account's history is the strongest signal in this data (89% against 0.43%), but a new account has no history and the model sees one session at a time. This is a deliberate cold-start trade-off; Kafka messages are keyed by account so state could be added later.
5. **I kept the time features although they did not help**, and the flag threshold was chosen on the same 6 accounts.
6. The data is synthetic, and what each column means is my reading of its name.

---

## The pipeline

### Architecture

```
 data/stream_sessions.csv
        |   producer: one message per row, every value kept as text, REPLAY_RATE msg/s,
        v   keyed by account_id
 +--------------------+
 | Kafka: sessions.raw |   3 partitions, single broker (KRaft)
 +--------------------+
        |   scorer (consumer group "scorers"): takes up to 50 messages at a time
        v
   validate (needs a session_id) -> parse -> features -> model -> score      (one model call per batch)
        |                                                    \
        v                                                     v
 output/scored.jsonl                                  output/dead_letter.jsonl
 (status ok or degraded)                              (cannot be identified or scored)
   offset committed only after the line is written and flushed

 Offline:  data/sessions_train.csv --python -m src.train--> models/model.joblib + models/model_meta.json   (committed)
```

Four compose services: `kafka`, `init-topics` (creates the topic, then exits), `producer` (exits when the file is replayed), `scorer` (runs until stopped). One image serves both Python services.

### Why this design

- **A queue and a plain Python consumer** is enough here: 4,430 records, each scored independently. Flink or Spark would add a JVM, a bigger image and a harder way to run a scikit-learn model, and would make "runs on a machine that is not mine" riskier. The scoring logic is a plain function (messages in, results out), so it can move into Flink or Spark later without being rewritten.
- **Kafka** gives the things a real deployment needs and this task asks about: replay, offsets, consumer lag, and scaling by partitions. The price is more moving parts than a script; `make run-local` runs the same code without them.
- **Producer keeps raw text and does no validation**, so malformed records reach the scorer exactly as they were sent; the producer is only a faithful replayer.
- **Messages are keyed by `account_id`:** an account's sessions stay in one partition, in order, which is what per-account features would need.
- **Replay at a fixed rate**, not at the original timestamps: the file spans 60 days.
- **Scoring in small batches** (up to 50 messages or 0.2 seconds): the cost is mostly fixed per model call. Batching raised throughput about 20 times (from about 66 to about 1,350 records per second through Kafka on my laptop; the default replay is 200 per second).
- **Traded away:** exactly-once delivery, a stored output (a file, not a database or a topic), and more than one scorer writing at once.

**At 100 times the volume** I would: raise the partition count and run several scorers in the same consumer group; write results to a `sessions.scored` topic and let a sink load a database or warehouse instead of one file; make the dead-letter queue a topic with a replay tool; add a schema registry; keep per-account features in Flink (or Kafka Streams) state; and move scoring behind a model server if the model got heavier.

### From training to the running pipeline

`python -m src.train` writes `models/model.joblib` (the whole pipeline, feature builder included) and `models/model_meta.json` (model version, threshold, feature list, metrics, and the Python and library versions used). Both are committed, so nothing needs retraining. The Dockerfile copies them into the image. At start-up the scorer loads the metadata first and **refuses to run if the Python minor version or any of the four library versions differ** from training. Every output line carries the `model_version`. Because the feature builder is the first step of the saved pipeline, training and serving parse records with the same code; a test checks that a record scored alone equals the same record inside a batch.

### Behaviour under failure

| Situation | What happens |
|---|---|
| **A malformed record that still has a `session_id`** (a truncated JSON payload, a missing timestamp, text where a number belongs) | Still scored: the unreadable field becomes missing (never zero) and is replaced by the training median. The line is marked `status: degraded` with the reason. This matters: dropping such records would let anyone evade scoring by sending broken data |
| **A record that cannot be identified or scored** (not JSON, no `session_id`, a list where a single value belongs, an error inside scoring) | Written to `dead_letter.jsonl` with the reasons and the raw message; the loop goes on. If a whole batch makes the model fail, the records are retried one by one so only the guilty one is lost |
| **The model cannot be loaded** (file missing or corrupt, or built with other Python or library versions) | The scorer stops at start-up with exit code 2 and a message that says which. It never outputs default scores |
| **The consumer falls behind** | Messages wait in Kafka (nothing is lost) and the progress line shows `lag`. At the default replay rate it keeps up (after a start-up burst the lag stays around ten messages); `REPLAY_RATE=0` shows it filling and draining. To scale, add scorers to the group (up to 3, one per partition), each writing its own output file, or move the output to a topic |
| **The scorer is killed or crashes** | Offsets are committed only after the output line is flushed (at-least-once). On restart it re-reads at most the last uncommitted messages, and sessions already written are skipped, so there are no duplicates. Kafka notices a dead consumer within 10 seconds (`session.timeout.ms`; the default of 45 seconds felt too slow) |
| **A clean stop** (Ctrl+C, `docker stop`) | The scorer finishes the message in hand, commits, leaves the group and exits with code 0 |
| **The broker is down or slow** | The client reconnects by itself; the scorer logs a warning at most every 10 seconds and keeps running |

### Before this could run in production

- Monitoring and alerts: consumer lag, dead-letter rate, share of degraded records, score distribution.
- Drift checks on inputs and scores; retraining with delayed labels; a model registry with versioned, staged rollouts (shadow, then canary).
- Per-account state for features, and a plan for new accounts.
- A durable, idempotent sink; the dead-letter queue as a topic with replay; a schema registry.
- Kafka with several brokers, replication, authentication and TLS; secrets handling.
- Container hardening (restart policy, health checks, resource limits, image scanning, pinned image versions), CI that runs the full pipeline, and load tests.
- A threshold chosen from the real cost of a false alarm and a miss, not from precision 0.80 on 6 accounts.

---

## Assumptions

- A record is "malformed" if a field the model uses is missing or unreadable. It is scored if it still has a `session_id`, and dead-lettered otherwise.
- Features use one session at a time; stream accounts are new, so there is no history to use.
- Stream labels are never used; the file only drives the replay and the completeness check.
- The replay rate is fixed (default 200 per second) rather than following the 60 days of timestamps.
- One scorer writes `output/`. Running several needs one output file each.
- Docker is the main way to run it, with `make run-local` as the fallback when Docker is not available.

## Repository layout

```
src/        features.py (shared by training and serving)  train.py  scoring.py  schemas.py  settings.py  output.py
            producer.py  scorer.py  run_local.py  summary.py  stream_file.py  log.py
tests/      unit tests, and an end-to-end test that uses a real Kafka broker when one is running
models/     model.joblib  model_meta.json  experiments.json
notebooks/  eda.ipynb  (the evidence behind the feature decisions)
data/       the two CSV files
output/     written by the pipeline (not committed)
Dockerfile  docker-compose.yml  Makefile  requirements.txt  requirements-dev.txt  .env.example
```
