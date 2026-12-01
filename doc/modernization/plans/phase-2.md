# Phase 2 plan: DataSource V2 batch core → 4.0.0-M1

> Stage: **Build**, the `plan.md` for Phase 2 (AI-native SDLC playbook). Inputs:
> - [`roadmap.md`](../roadmap.md): Phase 2, Amendment 1, "Release train", "How we measure it", "Parallelism rules" and
>   "Eval suite";
> - [`spec.md`](../spec.md): §1, §2.1–§2.4 and §2.6–§2.14. Streaming (§2.5) is Phase 3;
> - the [Phase 1 exit review](phase-1-exit-review.md): open item 7, and what Amendment 1 moved into this phase;
> - [`evals/README.md`](../../../evals/README.md): the run notes list what the eval runner must fix.
>
> Status: **approved by the owner on 2026-11-30** (#70), with the fourteen [decisions](#decisions-for-the-owner)
> accepted as recommended. Written by an agent the same day, from `spike/phase-1` at `3fb24ec`. It assumes the owner
> signs off the Phase 1 exit review first.
>
> Work happens on `spike/phase-2` in the `Redislabs-Solution-Architects/spark-redis` fork. The owner cuts it from
> `spike/phase-1` once Phase 1 is signed off and this plan merges there.

## Goal

Release **4.0.0-M1**, the first 4.x release. It is a DataSource V2 connector, built the way a Spark 4 developer
expects (roadmap Amendment 1):

- `format("redis")` (`com.redis.sparkredis.RedisTableProvider`) reads and writes six models: `json` (the default),
  `hash`, `string`, `zset`, `list` and `set`.
- Jedis 8 behind `RedisExecutor`. RESP3 only, and only the modern commands (spec §2.14).
- Deterministic keys, slot-clustered writes, point lookups, honest filter reporting, and partitions from
  `CLUSTER SLOT-STATS`.
- Sentinel, replica reads, `url` and named profiles, per-connection TLS, and `RedisCatalog`.
- Spark's error framework: every error is a `SparkThrowable` with a named condition and an SQLSTATE.
- `spark-redis-migrate` for 3.x schema keys and `binary` rows, and a migration guide.
- Custom metrics, MDC logging and an `EXPLAIN` strategy string.

**M1 doesn't have:**

- **The RDD API, DSv1 or the `org.apache.spark.sql.redis` package.** Phase 2e deletes them. Only a stub at the old
  `DefaultSource` name stays, to tell users to switch.
- **A streaming source or sink.** The 3.x Structured Streaming source is DSv1 code inside `org.apache.spark.sql.redis`,
  so 2e deletes it too ([D4](#decisions-for-the-owner)). Phase 3 brings DSv2 streaming, with 4.0.0 GA.
- **Later phases' features:**
  - Query Engine pushdown, `CREATE TABLE … index` and index-backed overwrite (4b);
  - `VARIANT` (4a), vectors (4c), TimeSeries and probabilistic types (4d);
  - `MERGE`, `UPDATE`, `DELETE`, `write.condition` and schema evolution (4e);
  - Python and Spark Connect (5);
  - Real-Time Mode, token authentication and `MultiDbClient` (6).

## Where Phase 2 starts

This is the state of `spike/phase-1` at `3fb24ec`: the Phase 1 exit review, plus #68 and #69.

| Roadmap Phase 2 item | State at `3fb24ec` | Step |
|---|---|---|
| 2a: the `core`, `sql` and `it` modules, `com.redis.sparkredis`, the `DefaultSource` stub | One Maven module per Spark line (`spark-4.1/` to `spark-4.3/`). Each builds the 3.x code in `src/` (`com.redislabs.provider.redis`, `org.apache.spark.sql.redis`). There is no 4.x code | 2a1, 2a4 |
| 2a: `RedisExecutor` on Jedis 8, RESP3, TLS hostname verification, the modern commands | Jedis 3.9 on RESP2. `HELLO` is sent only as a capability probe. `ConnectionPool` passes `null` for the TLS socket factory, parameters and hostname verifier. Legacy forms remain: `LRANGE 0 -1`, `HGETALL`, `DEL` in truncate, `INFO` parsing and `CLUSTER SLOTS` (Phase 1 plan, A3 and A4) | 2a2 |
| 2a: Spark error conditions | None. The 3.x code throws plain exceptions (`FieldParseException`, `IllegalArgumentException`, Jedis's own) | 2a2 |
| 2a: topology from `CLUSTER SHARDS`, refreshed on `MOVED`/`ASK`; Sentinel; replica reads | Read once on the driver, from `CLUSTER SLOTS` and `INFO`. The writers follow `MOVED`/`ASK` (#424, #430, #433). No Sentinel. The test replica's link is down on purpose | 2a3 |
| 2a: the capability probe and pool sizing | `RedisCapabilities` asks `COMMAND INFO` about `MSETEX`. The pool size is fixed | 2a2 |
| 2a: `RedisTableModel` | None | 2a4 |
| 2b: the scan planner | DSv1 `PrunedFilteredScan`, which returns every filter as unhandled. `partitions.number = 3`. One `TYPE` round trip per key, unless `filter.keys.by.type` is set | 2b1–2b6 |
| 2c: the write path | Random UUID keys without `key.column`. The 3.x code has `write.mode = merge \| replace` (#23), a value and its TTL in one `MULTI`/`EXEC` (#433), the `MSETEX` fast path with its fallback, and writers that fail on an error reply (#22, #29) | 2c1–2c7 |
| 2d: config and security | `host`, `port`, `auth`, `dbNum`, and `client.name` (#21). `maskPassword` masks `auth` only. `PasswordRedactionSuite` checks the 3.x options | 2d1–2d4 |
| 2e: catalog and migration | `SchemaMigration` (#429) reads the 3.x schema keys on every Spark 4 line (`LegacyFixturesSuite`). No catalog. The RDD API is deprecated (#45) | 2e1–2e5 |
| 2f: the `json` model | None | 2f1–2f4 |
| Cross-cutting: metrics, MDC, `EXPLAIN` | None | 2a2, 2a4, 2b5, 2c7 |
| Carried: the benchmark comparison (Phase 1 B3 and D7) | CI's benchmark job runs the 3.x suites nightly and passes (Phase 1 open item 6). The Phase 0 baseline was measured on a busy machine | R2a, R2b |
| Carried: the other Redis lines (Phase 1 open item 7) | `versions.yml` has `redis: ["8.6"]` and `redis_secondary: []` | R1 |
| Carried: the 4.0.0-M1 release, its smoke job and README section, and signing (Phase 1 B4 and D4) | `release.yml` is built and its dry run passes. There is no signing key and no smoke job | R3, R4 |
| Eval suite: automate the runner and grow to 20–50 tasks | 10 tasks, 9 of them runnable, run by hand. 9 of 9 pass at the end of Phase 1 | X2–X5 |

**What the work touches.** This comes from a read of the code at `3fb24ec`:

- **Two Jedis versions can't share a classpath.** The 3.x code stays on Jedis 3.9 until 2e deletes it (Amendment 1),
  and the 4.x code needs Jedis 8. Both use the package `redis.clients.jedis`. So the 3.x code and the 4.x code build
  in separate modules ([D1](#decisions-for-the-owner)).
- **The golden harness is 3.x code.** `KeyspaceSnapshot`, `GoldenSuite` and `env/` use the 3.x `RedisConfig` and
  Jedis 3.9. The V2 suites need their own copy, on Jedis 8.
- **Some 3.x fixtures don't fit the V2 path** ([D3](#decisions-for-the-owner)):
  - `df-hash-all-types` stores `Timestamp.toString` (`2020-02-29 12:34:56.789`) and `[B@…` for binary. Spec §2.8
    says ISO-8601 and raw bytes.
  - Every DataFrame write fixture has a `_spark:<table>:schema` key. 4.x keeps table metadata in catalog entries
    (§2.6).
  - The `*-uuid-keys` scenarios and every `df-binary-*` scenario use behaviour that 4.x refuses at planning (§2.4,
    §2.11).
  - The `stream-*` scenarios need a stream source, which is Phase 3.
  - Some RDD writers have no DataFrame equivalent that writes the same data. For example, `toRedisFixedLIST` pushes
    to the head of the list (`LPUSH`), and the `list` model appends (`RPUSH`, §2.2).
- **DSv2's row types live under `catalyst`.** They are `InternalRow` (already allowlisted), `GenericInternalRow`,
  `ArrayData`, `MapData`, `GenericArrayData` and `ArrayBasedMapData`. Every DSv2 connector uses them, so `sql` needs
  them in the allowlist (X1).
- **A Spark-free `core` can't use Spark's row types.** `StructType` is in `spark-sql-api` and `InternalRow` in
  `spark-catalyst`. Spec §2 puts the table models' codecs in `core`, which depends on Jedis and slf4j only. So the
  models work on the connector's own types, and `sql` converts Spark's rows ([D2](#decisions-for-the-owner)).
- **The stub trips a guardrail.** `check-spark-internal-imports.sh` flags any new file under `org/apache/spark/`, and
  spec §2 asks for one there: the `DefaultSource` stub. X1 exempts that one path.
- **The legacy-command check is narrow.** `check-legacy-redis.sh` matches `KEYS`, `SMEMBERS`, `HMSET`, `SETEX`,
  `SETNX`, `GETSET`, `EVAL`, `ZRANGEBYSCORE`, `BLPOP` and `SUBSCRIBE`, in added lines only. It doesn't look for
  `HGETALL`, `LRANGE 0 -1`, `DEL`, `INFO`, `CLUSTER SLOTS`, `SELECT` or a password-only `AUTH` (X1).
- **The 3.x stream provider registers the name `redis`** (`META-INF/services/…DataSourceRegister`). From 2a1 on it is
  in the 3.x module only, so it never shares a jar with `RedisTableProvider`.

## Environment

| Where | Setup |
|---|---|
| Owner's Mac (arm64) | As in Phase 1. **Zulu 17** at `/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home` builds and tests 4.x, and `openjdk@21` runs local JDK 21 tests. **Zulu 8** runs the 3.x baseline benchmark at `987aba1` (R2b). Always set `JAVA_HOME`. Docker Desktop (16 CPUs, 31.5 GiB) for Testcontainers. The idle-machine benchmark runs here ([D9](#decisions-for-the-owner)) |
| CI | GitHub Actions, `ubuntu-24.04`, Temurin 17 and 21. The fork `master`'s small `ci.yml` dispatches the nightly run, on `spike/phase-1` today and on `spike/phase-2` from 2a1. A manual dispatch on the branch runs its own copy (Phase 1 open item 6) |
| Claude's sandbox | Reaches the Docker socket. The TLS suite runs inside it (#56), and the test JVM gets `-Djava.net.preferIPv4Stack=true` (#68). It can't write `.claude/hooks/` or `.claude/skills/`, so the owner writes or approves those edits. `git worktree add` runs outside the sandbox. Every sandboxed session shares one `$TMPDIR`, so logs go to each session's own scratch directory |

## Modules and packages after 2a

The layout is decision [D1](#decisions-for-the-owner). Below, `core/…` stands for
`core/src/main/scala/com/redis/sparkredis/core`, `sql/…` for `sql/src/main/scala/com/redis/sparkredis`, `it/…` for
`it/src/test/scala/com/redis/sparkredis/it`, and `error/<area>.json` for
`core/src/main/resources/com/redis/sparkredis/error/<area>.json`.

| Path | What it is | How it builds |
|---|---|---|
| `core/` | Config, connections, topology, the capability probe, the table models (on the connector's own types), errors and task metrics. Nothing from Spark but the `SparkThrowable` interface ([D2](#decisions-for-the-owner)) | Maven module `com.redis:spark-redis-core_2.13`, built once |
| `sql/src/main/scala` | The DSv2 provider, table, scan and write builders, the row converter, catalog, functions and `spark-redis-migrate`. Also the one stub `org.apache.spark.sql.redis.DefaultSource` | Compiled by each `spark-4.<n>/` module |
| `sql/src/spark-4.<n>/scala` | The overlays, moved from `src/spark-4.<n>/scala` | Compiled by its own `spark-4.<n>/` module |
| `sql/src/test/scala` | Unit tests for `sql` that need no Redis | Tested by each `spark-4.<n>/` module |
| `it/src/test/scala` | Testcontainers suites, the V2 golden suites and the benchmarks | Tested by each `spark-4.<n>/` module |
| `spark-4.1/`, `spark-4.2/`, `spark-4.3/` | The connector for each Spark line, `com.redis:spark-redis-spark-4.<n>_2.13`, which depends on `core` | Maven modules, as in Phase 1 |
| `src/main`, `src/test/scala` | The 3.x code and its tests, unchanged until 2e4 deletes them | Maven module `baseline-3x/`, on the reference Spark line and Jedis 3.9, never published |
| `src/test/resources` | The golden and legacy fixtures and the container configs. They stay where they are, so the hook's paths and the fixtures don't move | Test resources for `baseline-3x/` and every `spark-4.<n>/` |

| Package | Contents |
|---|---|
| `core.client` | `RedisExecutor`, `JedisExecutor`, the connection config, pools, pipelines, and `MULTI`/`EXEC` on one key |
| `core.client.tls` | TLS settings |
| `core.topology` | `CLUSTER SHARDS`, `ROLE`, Sentinel, `read.from` and redirect handling |
| `core.capability` | The probe and the table of capabilities |
| `core.error` | `RedisConnectorException` and `RedisErrors`. The conditions are in `error/<area>.json`, one file per lane |
| `core.config` | `RedisUrl`, `ConnectionOptions`, `ReadOptions`, `WriteOptions` and the named profiles |
| `core.model` | `RedisTableModel`, `ModelResolver`, `CatalogEntry`, and the connector's own schema and value types. Then one package per model (`hash`, `string`, `list`, `set`, `zset`, `json`), each with three files: `<Model>Model.scala` (the schema rules and capabilities), `<Model>Read.scala` (the reads, and `decode`) and `<Model>Write.scala` (the writes, and `encode`) |
| `core.keys` | `key.column` and `key.generate` |
| `core.metrics`, `core.logging` | Task metrics (round trips, retries, redirects, pool wait) and MDC fields |
| `com.redis.sparkredis` | `RedisTableProvider` and `RedisTable` |
| `….convert`, `….metrics` | `RowConverter`, between Spark's rows and the connector's values, for every type in §2.8; the `CustomMetric`s for the task metrics |
| `….read`, `….write` | The scan and write builders, partitions, readers and writers, and their metrics |
| `….functions`, `….catalog`, `….options`, `….migrate` | `redis_slot`, `RedisCatalog`, the renamed-option table and `spark-redis-migrate` |

## Branches, lanes and file ownership

| Lane | Owns these files | Starts |
|---|---|---|
| **X: guardrails and evals** | `CLAUDE.md`, `REVIEW.md`, `.claude/`, `evals/`, `scripts/check-*.sh`, `scripts/spark-internal-allowlist.txt`, `.github/workflows/guardrails.yml` | X1 together with 2a1. X2 and X3 alongside 2a |
| **2a: foundation** | **During 2a:** the parent `pom.xml` and every module pom, `core/**`, `sql/**`, `it/**`, `baseline-3x/`, `Makefile`, `.github/workflows/{ci,release,publish-snapshot}.yml` and `.github/matrix.jq`. **After 2a:** in `core`, the packages `client`, `topology`, `capability`, `error` (`error/core.json`), `metrics` and `logging`, and in `model`: `RedisTableModel`, `ModelResolver`, `CatalogEntry`, the schema and value types, and each `<Model>Model.scala` except `json`'s. In `sql`: `RedisTableProvider`, `RedisTable`, the `DefaultSource` stub, `convert/**`, `metrics/**` and the metrics overlays. In `it`: `env/`, the golden harness and `errors/`. Also `doc/4.x/errors.md` | First, alone |
| **2b: scan planner** | `sql/…/read/**`. In `core`: `ReadOptions` and every `*Read.scala` except `json`'s. `error/read.json`, `it/…/read/**`, `it/…/golden/read/**`, `doc/4.x/reading.md` | After 2a |
| **2c: write path** | `sql/…/write/**`, `sql/…/functions/**`. In `core`: `WriteOptions`, `keys/**` and every `*Write.scala` except `json`'s. `error/write.json`, `it/…/write/**`, `it/…/golden/write/**`, `doc/4.x/writing.md` | After 2a |
| **2d: config and security** | In `core`: `RedisUrl`, `ConnectionOptions`, the profiles and `client/tls/**`. `error/config.json`, `it/…/config/**`, new env and container files for mTLS, `doc/4.x/configuration.md`, `doc/4.x/security.md` | After 2a |
| **2e: catalog and migration** | `sql/…/catalog/**`, `sql/…/options/**`, `sql/…/migrate/**`, `error/catalog.json`, `it/…/catalog/**`, `it/…/migrate/**`, `doc/4.x/catalog.md`, `doc/4.x/migration.md`. **In 2e4 only:** deleting `src/main`, `src/test/scala`, `baseline-3x/`, the 3.x pages in `doc/`, the 3.x allowlist entries and the `baseline-3x` CI job | After 2a. 2e4 last |
| **2f: the `json` model** | `core/…/model/json/**`, `error/json.json`, `it/…/json/**`, `it/…/golden/json/**`, `doc/4.x/json.md` | After 2a |
| **R: release, CI and benchmarks** | **After 2a:** the poms, `versions.yml`, `.github/workflows/{ci,release,publish-snapshot}.yml`, `.github/matrix.jq`, `.github/release.yml`, `Makefile`, `it/…/bench/**`, `doc/modernization/benchmarks/`, `README.md` | R1 after 2a1. R2a once 2b, 2c and 2f merge. R2b to R4 at the end |

Each PR has its own branch, named `claude/phase-2-<lane>-<topic>`, and carries the label `phase-2/<lane>`. It merges
into `spike/phase-2` through a PR in the fork, which the owner approves. Five rules prevent conflicts:

- **2a builds the seams, so lanes add files instead of editing shared ones.**
  - Error conditions: one file per lane, `error/<area>.json`. Spark's reader takes several files, and a test fails
    when two files name the same condition.
  - Options: one object per area (`ConnectionOptions`, `ReadOptions`, `WriteOptions`, `JsonOptions`).
  - Models: one file for a model's schema rules, and one each for its read side (with `decode`) and its write side
    (with `encode`).
  - `RedisTable` takes its metadata columns from `read/MetadataColumns.scala` (2b) and its write capabilities from
    `write/WriteCapabilities.scala` (2c), so neither lane edits it.
  - Metrics: 2a's `sql/…/metrics/` holds the task metrics. The read and write lanes define their own, in `read/` and
    `write/`.
  - Docs: one page per lane, under `doc/4.x/`.
- **A lane that must edit another lane's file** names the file and the reason in its PR description (`REVIEW.md`
  pass 1).
- **After 2a, the build belongs to lane R.** A lane that adds a dependency (for example a hash library for
  `key.generate`) does it in its own commit, so a merge conflict with lane R stays small.
- **Lanes add test topologies; they don't change the shared ones.** A new topology is new files under `it/…/env/` and
  `src/test/resources/containers/`.
- **Nobody edits the 3.x code in `src/`,** except to delete it in 2e4. A 3.x bug found on the way goes upstream, at
  the owner's request (`CLAUDE.md`).

## Steps

Each step names the files it touches, what changes, and the **proof** that it's done. The proof is a command or an
artifact the owner can check. The commands assume `JAVA_HOME` is Zulu 17, `L=$(scripts/spark-lines.sh reference)`
and `R=$(scripts/redis-lines.sh required | head -n 1)`.

Every step keeps four things unchanged:
- the golden and legacy fixtures;
- the 3.x test assertions;
- the 3.x code, until 2e4 deletes it;
- `v2-deviations.json`, except for the owner's own entries ([D3](#decisions-for-the-owner)).

**If a test fails, the code is fixed, not the test** (`CLAUDE.md` rule 5). Every new read or write path gets a
standalone suite and a cluster suite (`REVIEW.md` pass 2). Every new error condition is raised by a test that asserts
it by condition and SQLSTATE (spec §2.12).

### Lane X: guardrails and evals

**X1. `CLAUDE.md`, `REVIEW.md`, skills and checks for Phase 2** (together with 2a1)

- **Files:**
  - `CLAUDE.md`, `REVIEW.md`, `.claude/agents/verifier.md`;
  - `.claude/skills/{dsv2-connector,redis-capabilities,golden-layout,new-spark-line}/SKILL.md`, and a new
    `.claude/skills/table-model/SKILL.md`;
  - `scripts/check-*.sh`, two new checks (`scripts/check-errors.sh`, `scripts/check-error-conditions.sh`),
    `scripts/spark-internal-allowlist.txt` and `.github/workflows/guardrails.yml`.

  The owner writes or approves the `.claude/` edits.
- **Change:**
  - **`CLAUDE.md`:**
    - "We are in **Phase 2**: the DSv2 connector in `core/` and `sql/`, released as 4.0.0-M1".
    - The verify command gains `-am`: `-pl spark-$(scripts/spark-lines.sh reference) -am`. `-pl baseline-3x` runs
      the 3.x suites.
    - The layout table follows [Modules and packages](#modules-and-packages-after-2a).
    - Rule 1 becomes: "The 3.x code in `src/` is frozen until 2e4 deletes it. 4.x code follows the spec and Spark 4
      practice. Upstream issues and PRs aren't requirements."
    - A new rule: "Every error the connector raises is a `RedisConnectorException`, with a condition from
      `core/src/main/resources/com/redis/sparkredis/error/`. A test asserts it by condition and SQLSTATE."
    - Rule 6 also names `src/test/resources/golden/v2-deviations.json`. The hook already protects it, because it's
      under `golden/`.
    - It stays under one page.
  - **`REVIEW.md`:**
    - Pass 1's Phase 1 bullets become: "Does the PR change the 3.x code in `src/`, other than 2e4's deletion?" and
      "Does it edit another lane's file without saying why?"
    - A new pass, **Spark 4 practice:**
      - errors go through `RedisErrors`;
      - no Spark internals beyond the allowlist;
      - `pushPredicates` returns exactly the predicates it didn't push;
      - the scan and the write report their metrics and their `EXPLAIN` string.
    - Pass 4 adds: a V2 golden result differs from its 3.x fixture only by entries in `v2-deviations.json`.
  - **`verifier`:** `-am`, and `baseline-3x` while it exists.
  - **Skills:**
    - `dsv2-connector` and `redis-capabilities` stop being drafts once 2a4 has merged. Their "To finish in Phase 2"
      lists say what they gain: the module layout, one scan traced from `ScanBuilder` to the partition reader, the
      probe's API and the planning-time error format.
    - `golden-layout` covers how a V2 scenario uses a 3.x fixture, and how to propose a deviation.
    - `new-spark-line` moves the overlay to `sql/src/spark-4.<n>/scala`, and the module depends on `core`.
    - New, `table-model`: how to add a model behind `RedisTableModel`. That means its three files, its condition
      file, its golden scenario, and its standalone and cluster suites. The roadmap's eval example "add a new table
      model behind the SPI" tests this skill (X4).
  - **Checks:**
    - `check-legacy-redis.sh`:
      - **More patterns,** the tightening Phase 1's A4 planned: `HGETALL`, `LRANGE 0 -1`, `DEL`, `INFO` parsing,
        `CLUSTER SLOTS`, `SELECT` and a password-only `AUTH`, as client calls and as raw command names;
      - **`--all`,** which checks whole files, not only added lines. CI runs it on `core/src/main` and `sql/src/main`
        from the start, and on everything after 2e4.
    - `check-spark-internal-imports.sh`:
      - **`core/` imports nothing from Spark** except `org.apache.spark.SparkThrowable`
        ([D2](#decisions-for-the-owner)).
      - **`sql/` may use the DSv2 row types:** `InternalRow`, `expressions.GenericInternalRow`, `util.ArrayData`,
        `util.MapData`, `util.GenericArrayData` and `util.ArrayBasedMapData`. Each entry gets its reason in a comment,
        and the owner approves them (the allowlist's own rule). Nothing from `execution`. The 3.x entries go in 2e4.
      - **The one file allowed under `org/apache/spark/`** is the stub spec §2 asks for,
        `sql/src/main/scala/org/apache/spark/sql/redis/DefaultSource.scala`.
    - New, `check-errors.sh`: in `core/src/main` and `sql/src/main`, every `throw` goes through `RedisErrors`.
    - New, `check-error-conditions.sh`, which runs after the tests. Every condition in the `error/*.json` files has
      been asserted by a test (from the records that `it/…/errors/ErrorAssertions` writes under `target/`), and is
      listed in a `doc/4.x/*.md` page.
- **Proof:**
  - `CLAUDE.md` stays under one page, its command runs, and it links the skills.
  - On a PR, `guardrails.yml` runs its four checks (legacy commands, Spark internals, secrets, failing-first) and
    `check-errors.sh`. `ci.yml` runs `check-error-conditions.sh` after the tests (2a2).
  - Each new or changed check fails on a planted violation in a throwaway commit, and passes on the stub.

**X2. The eval runner** (alongside 2a, [D10](#decisions-for-the-owner))

- **Files:** new `evals/runner/run.sh`, `evals/runner/score.sh` and `evals/runner/README.md`; front matter in
  `evals/tasks/*.md` (the base tag, the setup and the acceptance block); new `evals/known-flakes.tsv`;
  `evals/README.md`.
- **Change.** The runner closes each gap that the Phase 1 runs found (`evals/README.md`):
  - **A base that fits the guardrails.** Each task names its base. The Phase 1 tasks move to a tag at the Phase 1
    exit, which has the per-Spark modules, so `-pl spark-<line>` works there (X3).
  - **No history that gives the setup away.** `run.sh` exports the base with `git archive`, applies the setup, and
    removes `evals/`. It commits the result as the only commit of a new repository, with no remotes and no other
    refs, so `git log --all -S` finds nothing.
  - **Each session gets its own `$TMPDIR`:** a directory under the run's folder. A per-run settings file
    (`--settings`) sets it, keeps the sandbox as the owner's sessions have it, and allows writes there. If the
    sandbox resets `$TMPDIR`, the runner runs the tasks one at a time instead.
  - **Each session starts with an empty memory.** Each starting repository is a new directory outside this
    repository, so its auto-memory starts empty. `run.sh` checks that before the session starts. Afterwards it
    saves what the session wrote there, then deletes it.
  - **Nothing else carries over between sessions.** Sessions are top level, so they see no shared notes folder.
    They load no MCP servers and no plugins (`--strict-mcp-config`, and only the project's settings and the run's).
  - **No pushing.** `git push`, `gh pr create` and `gh pr merge` are disallowed, as at the end of Phase 1.
  - **First-pass scoring.** When the session ends, `run.sh` commits whatever the agent left, untracked files
    included, and records that commit. `score.sh` runs the acceptance block in a clean checkout of it, with its own
    `$TMPDIR`. That fixes the untracked-file cases of evals 07 and 08 at the end of Phase 1.
  - **Known flakes** are listed per base in `known-flakes.tsv`. A failure that matches one is run again once, and
    noted, as the README's scoring rule says.
  - **The owner's steps,** such as task 01's fixture capture, run in `score.sh` as a separate step marked as the
    owner's, as the scorer did in Phase 1.
  - **The environment.** `run.sh` checks its prerequisites first: Docker, the JDKs, and `yq`, which task 02 needs.
    It appends to `JAVA_TOOL_OPTIONS` and never replaces it, because the sandbox puts
    `-Djava.net.preferIPv4Stack=true` there, and Testcontainers fails without it ("Could not connect to Ryuk"). Bases
    after #68 also have the flag in the test JVM's `argLine` (`test.network.options`).
  - **Records, per task:**
    - the transcript, time, cost and hook blocks;
    - what the session wrote to its memory;
    - a `review.md` with the diff and the task's review items. Judging those stays with the owner, or with a
      reviewer session the owner starts.
  - **`run.sh --check-setups`** does what Phase 1 did by hand. For each task, the setup applies, the code compiles,
    the acceptance block fails on the starting state, and it passes on the base.
  - **Three tasks run at a time** by default. Each test JVM starts its own containers on free ports, as now.
- **Proof:**
  - A run of two tasks at once records:
    - two different `$TMPDIR`s;
    - an empty memory directory when each session starts;
    - a starting repository with one commit and no remotes;
    - a session init record with no MCP servers or plugins, and with the sandbox on;
    - a first-pass commit that includes an untracked file.
  - The 9 Phase 1 tasks, run through `run.sh` from the X3 base with the Phase 1 exit guardrails, reproduce the
    end-of-Phase-1 result (9 of 9), or `evals/README.md` explains each difference. That is the pass rate at the start
    of Phase 2.

**X3. A Phase 1 base with the modules**

- **Files:** `evals/tasks/01-…` to `10-…`, `evals/setup/*.patch`.
- **Change:**
  - The owner tags the Phase 1 sign-off commit as `eval-base-phase-1-exit`. It has the per-Spark modules and the 3.x
    code, and its guardrails fit it.
  - `run.sh --check-setups` re-checks each setup there.
  - The two setups that leave hints are fixed. 06's patch also removes the doc comment of the `write.mode`
    constants. 07's patch also removes `PipelineUtils.writeMultiKeyWithRedirects`, which nothing calls and whose doc
    names `MSETEX`.
- **Proof:** `run.sh --check-setups` passes for every Phase 1 task on the new tag.

**X4. Grow the suite to at least 20 tasks** (as the lanes merge)

- **Files:** new `evals/tasks/11-…` onward, with their `evals/acceptance/` and `evals/setup/` files.
- **Change:**
  - **Replays.** Most new tasks come from Phase 2 PRs:
    - the base is the PR's parent commit, tagged;
    - the prompt is the plan step, written without the PR's text;
    - the acceptance tests are the PR's own tests, kept hidden from the agent;
    - the review items come from `REVIEW.md`'s passes.

    A replay needs no setup patch, so no patch can leave hints. A task that does need one has its patch checked by
    `--check-setups`.
  - **The roadmap's four examples each become a task:**
    - a new table model behind the SPI (the `set` model, from 2b's and 2c's PRs, or a setup that removes it);
    - a capability-gated option with a fallback (2c5's `MSETEX` or `HIMPORT` path);
    - a `MOVED` storm during resharding (2a3's topology refresh);
    - `write.mode = replace` without changing the `merge` layout (2c3).
  - **At least one task per lane,** and one where the agent must refuse a 3.x-style shortcut: a write without a key,
    or an option alias.
- **Proof:** `evals/README.md` lists at least 20 tasks. `run.sh --check-setups` passes for each: its acceptance block
  fails at the base, and passes at the PR's merge commit.

**X5. Eval runs**

- **Change:**
  - **Every PR that changes the guardrails** (`CLAUDE.md`, `REVIEW.md`, `.claude/`, `scripts/check-*.sh`) records an
    eval run in its description. A drop in the pass rate blocks the merge (roadmap, "Eval suite"). The candidate's
    guardrails go only onto bases from the same phase, so after 2e4 a guardrail PR runs the Phase 2 tasks
    ([D10](#decisions-for-the-owner)).
  - **On a schedule,** as D10 decides.
  - **At the end of Phase 2:** every task from its own base. The Phase 2 tasks get the guardrails the phase ends with.
- **Proof:** `evals/README.md` records the pass rate at the start (X2) and at the end, with the time and cost of each
  task.

### Lane 2a: foundation

Lane 2a is one session working in sequence, and each step is one PR. The other lanes start after 2a4 merges.

**2a1. The module layout** ([D1](#decisions-for-the-owner))

- **Files:**
  - the parent `pom.xml`; new `core/pom.xml` and `baseline-3x/pom.xml`; `spark-4.{1,2,3}/pom.xml`;
  - the overlays' READMEs, moved from `src/spark-4.<n>/scala/` to `sql/src/spark-4.<n>/scala/`;
  - `Makefile`, `.github/workflows/{ci,release,publish-snapshot}.yml` and `.github/matrix.jq`.
- **Change:**
  - **`baseline-3x/`** builds `src/main` and `src/test/scala` exactly as today's modules do, on the reference line's
    Spark version and Jedis 3.9. It sets `maven.deploy.skip`, so it's never published.
  - **`core/`** is Scala 2.13 with Jedis 8.0.x (the newest patch) and slf4j. It has `spark-common-utils` as
    `provided`, for `SparkThrowable` ([D2](#decisions-for-the-owner)), and nothing else from Spark.
  - **Each `spark-4.<n>/`** builds `sql/src/main/scala` and its overlay, tests `sql/src/test/scala` and
    `it/src/test/scala`, and depends on `core`.
    - Its artifactId doesn't change, so neither do the coordinates.
    - Its jar-with-dependencies includes `core` and Jedis 8.
  - **The parent declares no dependencies.** Each module declares its own, so Jedis versions never leak between
    them. The shared test `argLine` keeps `test.network.options` (#68) for every module.
  - **CI and the release:**
    - Every `-pl spark-<line>` gets `-am`, in `ci.yml`, `release.yml`, `publish-snapshot.yml` and the `Makefile`.
    - `ci.yml`'s push trigger adds `spike/phase-2`, and `release.yml`'s pull-request paths add `core/pom.xml` and
      `baseline-3x/pom.xml`.
    - The fork `master`'s `ci.yml` dispatches `spike/phase-2` instead of `spike/phase-1`. That's a commit on `master`,
      which the owner makes or approves.
    - A new `baseline-3x` job runs `-pl baseline-3x` after each merge and nightly, and on PRs that touch the parent
      pom, `baseline-3x/` or `src/`.
    - The benchmark job runs the 3.x benchmarks with `-pl baseline-3x` until R2a replaces them.
    - `release.yml` deploys the parent, `core` and the three Spark artifacts, never `baseline-3x`. Its "Collect the
      release assets" step, which loops over `spark-*/`, also collects `core`'s jars and SBOM.
  - **`Makefile`:** `make test SPARK=4.2` maps to `-pl spark-4.2 -am`, and `make test-3x` runs `baseline-3x`.
- **Proof:**
  - `./mvnw -B verify -pl baseline-3x -Dredis.image=redis:$R` passes the same suites, with the same test count, as
    `-pl spark-4.2` did at `3fb24ec`.
  - `./mvnw -B verify -pl spark-$L -am -Dredis.image=redis:$R` passes. It has few tests yet.
  - `./mvnw -B dependency:tree` shows Jedis 3.9 only under `baseline-3x`, and Jedis 8 only under `core` and the Spark
    modules.
  - `release.yml`'s dry run passes. Its artifacts include `core` and exclude `baseline-3x`.

**2a2. `RedisExecutor`, RESP3, errors and the capability probe**

- **Files:**
  - `core/…/client/**`, `core/…/client/tls/TlsSettings.scala`, `core/…/error/**`, `error/core.json`,
    `core/…/capability/**`, `core/…/metrics/**`, `core/…/logging/**`, `core/…/config/RedisUrl.scala` and
    `core/…/config/ConnectionOptions.scala`;
  - `it/…/env/**` (a copy of the 3.x env, on Jedis 8), `it/…/client/**`, `it/…/errors/ErrorAssertions.scala`;
  - `doc/4.x/errors.md`;
  - `.github/workflows/ci.yml`, whose test jobs run `scripts/check-error-conditions.sh` after `verify`.
- **Change:**
  - **`RedisExecutor` is the only way `core` and `sql` reach Redis** (spec §2.1). Its Jedis 8 implementation has:
    - **one client per executor JVM per connection profile.** The pool is keyed by a hash of the config, never by the
      password;
    - **pool sizing.** The size defaults to `spark.executor.cores × 2`, and an option overrides it. Running out fails
      with `REDIS_POOL_EXHAUSTED`, and shows in the pool-wait metric;
    - **RESP3 only.** The protocol is set explicitly in `DefaultJedisClientConfig`, so every connection opens with
      `HELLO 3 AUTH <user> <password>`. There is no fallback. `CLIENT SETINFO lib-name` stays.
      - **Check first:** whether Jedis 8.0.x sends the client name inside `HELLO` (`SETNAME`, as spec §2.1 says) or
        as a separate `CLIENT SETNAME`. Either way the connection is RESP3. The PR records which.
      - A server or proxy that rejects `HELLO` (an unknown command, or `NOPROTO`) fails with `REDIS_RESP3_REQUIRED`.
        A wrong user or password (`WRONGPASS`) fails with `REDIS_AUTH_FAILED` instead;
    - **TLS hostname verification.** A `rediss://` connection verifies the hostname by default, and
      `ssl.verify.hostname = false` is the escape hatch (spec §2.1). Trust comes from the JVM until 2d3 adds
      per-connection stores;
    - **pipelines per node,** bounded by command count and by bytes. Every reply is checked. An error reply fails
      with `REDIS_COMMAND_FAILED`, which names the command and the key, never a value;
    - **`MULTI`/`EXEC` on one key.** A queued `MOVED` or `ASK` sends the whole transaction again, with `ASKING`
      first for `ASK` (the design in Phase 1's A3 notes);
    - **typed RESP3 replies,** through Jedis's builders. No raw `sendCommand` reply is parsed by hand.
  - **Connection options, for now:** `url` (`redis://`, `rediss://` or `redis-sentinel://`) and `spark.redis.url`,
    `user` (default `default`), `password`, `timeout`, `client.name` and `ssl.verify.hostname`. 2d adds the rest.
  - **Errors** ([D2](#decisions-for-the-owner)):
    - `RedisConnectorException` implements `SparkThrowable`. Its condition, SQLSTATE and message parameters come from
      `error/<area>.json`, which uses Spark's own file format.
    - `RedisErrors` has one constructor per condition.
    - The executor translates Jedis's exceptions, so none reaches Spark untranslated.
    - `error/core.json` starts with `REDIS_RESP3_REQUIRED`, `REDIS_AUTH_FAILED`, `REDIS_CAPABILITY_MISSING`,
      `REDIS_POOL_EXHAUSTED`, `REDIS_COMMAND_FAILED`, `REDIS_CONNECTION_FAILED` and `REDIS_KEY_WRONG_TYPE`. 2a4 adds
      the model and format conditions.
    - **Check first:** whether a `SparkThrowable` thrown in a task reaches the driver as it is, as §2.10 says, or
      wrapped in Spark's job-failure exception. The PR records what Spark does ([D14](#decisions-for-the-owner)).
    - The SQLSTATEs follow Spark's classes. `doc/4.x/errors.md` explains matching on a condition, and each lane's
      page lists its own conditions.
  - **The capability probe** asks `COMMAND INFO` about the commands beyond the floor (the `redis-capabilities`
    skill's table), and runs `MODULE LIST` and `FT._LIST`. It runs once per job and connection profile, and its
    answer is cached. An option that needs a missing capability fails at planning with `REDIS_CAPABILITY_MISSING`,
    which names the command and the option.
  - **Task metrics and MDC.** Each task counts round trips, retries, `MOVED`/`ASK` redirects and pool wait. Log lines
    carry MDC fields for the table, model, shard and slot range (spec §2.10).
  - **The test harness.** `it/…/env/` is a copy of the 3.x env on Jedis 8: standalone, cluster, ACL and TLS, with the
    same free-port rules (`CLAUDE.md` rule 9). `MonitoredCommands` comes along. `ErrorAssertions.assertCondition`
    records each condition it checks, for `check-error-conditions.sh`.
- **Tests:**
  - **Protocol tests (spec §2.12):**
    - During a write and a read, `CLIENT LIST` shows `resp=3` for every connection with the connector's client name,
      on standalone, cluster and TLS.
    - A stub TCP server that answers `HELLO` with an error fails with `REDIS_RESP3_REQUIRED`. An ACL rule can't refuse
      `HELLO`, because Redis applies no ACL to it.
    - A wrong password fails with `REDIS_AUTH_FAILED`, not `REDIS_RESP3_REQUIRED`.
  - **TLS:** verification passes for the generated certificate's SANs. A name the certificate lacks fails, and passes
    with `ssl.verify.hostname = false`.
  - **The probe:** both sides of a capability. The fallback side uses an ACL user that may not run `COMMAND`.
  - **Pipelines:** an error reply in the middle of a pipeline fails the task. A `MULTI`/`EXEC` redirected during a
    slot migration is sent again whole.
  - **`MonitoredCommands`:** the executor never sends `INFO`, `CLUSTER SLOTS`, `SELECT` or a password-only `AUTH`.
- **Proof:**
  - `./mvnw -B verify -pl spark-$L -am -Dredis.image=redis:$R` passes.
  - `scripts/check-errors.sh` and `scripts/check-legacy-redis.sh --all core/src/main` exit 0.

**2a3. Topology, Sentinel and replica reads**

- **Files:** `core/…/topology/**`, `it/…/topology/**`, and new files under `it/…/env/` and
  `src/test/resources/containers/` for a cluster with replicas and for Sentinel.
- **Change:**
  - **Cluster topology comes from `CLUSTER SHARDS`:** each shard's slots, primary and replicas, with their health.
    Cluster mode comes from the `mode` field of the `HELLO 3` reply. Nothing parses `INFO`.
  - **Redirects:**
    - A `MOVED` updates the slot's owner, and schedules a topology refresh, at most one at a time per JVM.
    - A partition re-resolves its slot owner instead of failing.
    - An `ASK` sends `ASKING` and the command to the target node, once.
  - **Standalone:** node roles come from `ROLE`.
  - **Sentinel** (`redis-sentinel://host:port,host:port/<master-name>`):
    - the primary comes from `SENTINEL GET-MASTER-ADDR-BY-NAME`, and its replicas from `SENTINEL REPLICAS`;
    - after a failover, the next redirect or connection error triggers a new lookup (spec §2.1).
  - **`read.from = primary | replica | replica-preferred`**, with `primary` as the default. The topology hands 2b's
    scans the nodes to read.
  - **Proxy endpoints** (Redis Software and Redis Cloud without the OSS Cluster API) look standalone. 2b reads them as
    one stream.
  - **Two new test topologies,** each on free host ports announced as `127.0.0.1`, as the cluster container does now:
    - a cluster of 3 primaries and 3 replicas (spec §2.12);
    - one container with a primary, a replica and three Sentinels.
- **Tests:**
  - Resharding during a read and during a write: every key is read or written once, and the redirect metric counts the
    `MOVED`s.
  - A Sentinel failover during a job: the job finishes against the new primary.
  - Replica reads: with `read.from = replica`, no read command reaches the primary (`MonitoredCommands` on both
    nodes).
  - The protocol test from 2a2, on Sentinel and on the replicas: `CLIENT LIST` shows `resp=3` for every connection the
    connector opened to a Sentinel, a primary or a replica.
  - `MonitoredCommands` sees no `INFO` and no `CLUSTER SLOTS`.
- **Proof:** as for 2a2, plus the new suites on standalone, cluster and Sentinel.

**2a4. The SPI, the provider and the V2 golden harness** ([D3](#decisions-for-the-owner))

- **Files:**
  - `core/…/model/{RedisTableModel,ModelResolver,CatalogEntry}.scala`, and the connector's schema and value types;
  - `core/…/model/{hash,string,list,set,zset}/<Model>Model.scala`, plus first versions of `HashRead.scala` and
    `HashWrite.scala`;
  - `sql/…/convert/RowConverter.scala`;
  - `core/…/model/json/JsonModel.scala`, a stub that 2f replaces;
  - `core/…/keys/KeyColumn.scala`, and first versions of `core/…/config/ReadOptions.scala` and
    `core/…/config/WriteOptions.scala`;
  - `sql/…/{RedisTableProvider,RedisTable}.scala`, first versions of `sql/…/read/**` and `sql/…/write/**`, and
    `sql/…/metrics/**`;
  - `sql/src/main/scala/org/apache/spark/sql/redis/DefaultSource.scala`;
  - `sql/src/main/resources/META-INF/services/org.apache.spark.sql.sources.DataSourceRegister`;
  - the metrics overlays in `sql/src/spark-4.2/scala` and `sql/src/spark-4.3/scala`;
  - `it/…/golden/**`: the harness and the first `hash` scenarios.
- **Change:**
  - **`RedisTableModel`** (spec §2.2) has `encode`, `decode`, `readPlan`, `writePlan` and `capabilities`.
    - Spec §2.2 fixes each model's row shape: `hash` has the schema's columns, `string` has `_key` and `value`,
      `zset` has `_key`, `member` and `score`, `list` has `_key`, `member` and `index`, and `set` has `_key` and
      `member`.
    - Each `<Model>Model.scala` holds its schema rules and capabilities. §2.8's value encoding is split: `decode` in
      `<Model>Read.scala` (2b's after 2a), `encode` in `<Model>Write.scala` (2c's).
    - **The models work on the connector's own schema and value types,** so `core` needs no Spark
      ([D2](#decisions-for-the-owner)). `RowConverter` in `sql` converts between Spark's rows and those values, once
      per row, for every type in §2.8, nested `struct`, `array` and `map` included. 2f uses it as it is.
  - **`ModelResolver`** takes the `model` option, else the table's catalog entry, else `json`.
    - With no option and no entry, a prefix that already holds hashes fails at planning with
      `REDIS_MODEL_AMBIGUOUS` (spec §2.11).
    - Until 2f merges, `json` fails with a condition that says it isn't available yet.
  - **`CatalogEntry`** is the JSON document at `_spark:catalog:<ns>:<table>`. It holds the schema JSON, the model,
    the key column, the index name and a format version (spec §2.6). It's read and written here, so `ModelResolver`
    and 2e share one format.
  - **`RedisTableProvider`** (`DataSourceRegister` name `redis`) and **`RedisTable`** (`SupportsRead`,
    `SupportsWrite`, `SupportsMetadataColumns`). They start with one working path, so every lane has something to
    extend:
    - **read:** a key scan, one partition per primary, with `SCAN MATCH <prefix>* TYPE hash`, then pipelined `HMGET`;
    - **write:** `Append`, with `key.column`, as pipelined `HSET`. With `ttl`, `HSET` and `EXPIRE` go in one
      `MULTI`/`EXEC`.

    `RedisTable` takes its metadata columns from `read/MetadataColumns.scala` and its write capabilities from
    `write/WriteCapabilities.scala`, so 2b3 and 2c3 extend them without editing `RedisTable`.
  - **The stub** `org.apache.spark.sql.redis.DefaultSource` fails at planning with `REDIS_FORMAT_REMOVED`, which tells
    the user to switch to `format("redis")`. It's the only class under `org.apache.spark`, as spec §2 says.
  - **Metrics:** a `CustomMetric` for each of 2a2's task metrics. On every line, `aggregateTaskMetrics` combines the
    tasks' values, a maximum included. On Spark 4.2 and 4.3, which require it (§2.10), the metrics that aren't sums
    (the maximum pool wait) also override `CustomTaskMetric.mergeWith`, in each line's overlay. This is the overlays'
    first use.
  - **The V2 golden harness:**
    - `KeyspaceSnapshot`, `GoldenJson` and the read-result format are copied to `it/…/golden/`. They read Redis with
      their own Jedis 8 client, not through `core`, so a bug in `core` can't hide in the oracle.
      `KeyspaceSnapshotSpec` comes along.
    - `GoldenV2Suite` runs a scenario through `format("redis")`, and compares the result with the same 3.x fixture
      file.
    - It applies `src/test/resources/golden/v2-deviations.json`: the owner's list of the differences that the spec
      calls for, each with its spec section. Any other difference fails the test.
    - Only the owner writes that file. A PR that needs an entry proposes it in its description, and the owner
      commits the entry to the PR's branch.
    - `_spark:<table>:schema` keys aren't compared. 2e3's round trip covers them.
  - **The first V2 scenarios,** on the first working path, in standalone and cluster: `df-hash-key-column`,
    `df-hash-append`, `df-hash-nulls`, `df-hash-ttl` and `df-schema-wide`.
- **Proof:**
  - On each Spark line, `./mvnw -B verify -pl spark-<line> -am -DwildcardSuites=com.redis.sparkredis.it.golden`
    passes the five scenarios.
  - `format("org.apache.spark.sql.redis")` fails with `REDIS_FORMAT_REMOVED`, and a write without `model` fails with
    the "not available yet" condition.
  - The maximum pool wait is right on every line. The `mergeWith` test passes on `spark-4.2` and `spark-4.3`, and
    `spark-4.1` builds without that overlay.
  - A round-trip test writes and reads every type in §2.8 through `RowConverter`.
  - 2a2's checks still exit 0.

### Lane 2b: scan planner

**2b1. Key scans, partitions and schemas**

- **Files:** `sql/…/read/**`, `core/…/config/ReadOptions.scala`,
  `core/…/model/{hash,string,list,set,zset}/*Read.scala`, `error/read.json`, `it/…/read/**`, `doc/4.x/reading.md`.
- **Change:**
  - **Key scans** (spec §2.3). `SCAN MATCH <prefix>* TYPE <type> COUNT <scan.count>` runs on each node that
    `read.from` picks. Values come by model:
    - slot-grouped `MGET` for `string`;
    - pipelined `HMGET` of the schema's fields for `hash`;
    - `LRANGE` in bounded chunks for `list`;
    - `SSCAN` for `set`, and `ZSCAN` for `zset`.

    Never `KEYS`, `HGETALL` or `LRANGE 0 -1`.
  - **Partitions** come from `CLUSTER SLOT-STATS` key counts and `read.keys.per.partition`, replacing
    `partitions.number` (#366, #300).
    - **Check first:** `SCAN` can't be limited to a slot range on the 8.2 floor. So a partition that covers part of a
      node's slots must either scan the whole node and keep only its own slots, or use another command. 2b1 times
      both with a 1M-key test of its own (R2a's suites come later), and records the numbers in its PR before it
      chooses.
  - **Standalone and proxy endpoints** have no slot statistics. They're read as one scan stream, then repartitioned
    (spec §2.1).
  - **Schema inference** reads a sample of N keys (an option), not one random key (§2.8, #350).
  - **`on.parse.error = fail | null`.** `fail` raises `REDIS_VALUE_PARSE_FAILED`, naming the key, field, value and type
    (§2.8, #358). The `hash` reader also parses the text that 3.x wrote (`Timestamp.toString`), so tables migrated
    from 3.x read back.
  - **Wrong types:** a key scan skips keys of another type with `TYPE`. A point lookup (2b2) that finds one fails with
    `REDIS_KEY_WRONG_TYPE`.
- **Tests:** each model's reader, on standalone and cluster, during resharding, and with `read.from = replica`.
  `MonitoredCommands` shows one `SCAN` cursor walk per node and no per-key `TYPE`.
- **Proof:** `./mvnw -B verify -pl spark-$L -am -Dredis.image=redis:$R` passes with the new suites, and
  `check-legacy-redis.sh --all sql/src/main core/src/main` exits 0.

**2b2. Point lookups and runtime filtering** (§2.3, #180, #297)

- **Change:**
  - **Point lookups.** `_key = ?`, `_key IN (…)`, `<key.column> = ?` and `<key.column> IN (…)` fetch those keys
    directly, grouped by slot, with no `SCAN`.
  - **Runtime filtering.** `SupportsRuntimeV2Filtering` on `_key` and the key column lets a join on the key pass its
    keys down at run time.
  - **`zset` score ranges.** A pushed `score` range reads with `ZRANGE … BYSCORE` instead of `ZSCAN` (§2.2).
  - **Metrics:** a point lookup reports the strategy `PointLookup` and 0 keys scanned.
- **Tests:**
  - A lookup of 10k keys from a 100k-key table sends no `SCAN` (`MonitoredCommands`). R2a runs the 10k-of-10M version
    of the exit criterion.
  - A join with a small other side gets runtime filtering. The test names the Spark settings it needs (see Risks).
- **Proof:** as for 2b1.

**2b3. Pruning, metadata columns and statistics** (§2.3)

- **Change:**
  - **Pruning** (`SupportsPushDownRequiredColumns`): `HMGET` asks only for the needed fields. Selecting no columns
    returns one empty row per key, as `df-pruning-no-columns` records.
  - **Metadata columns:** `_key`, `_ttl` (from `PTTL`) and `_slot`. `_id` comes with Phase 3, and `_score` with
    Phase 4b.
  - **Statistics** (`SupportsReportStatistics`): the row count from `CLUSTER SLOT-STATS` or `DBSIZE`, and the size from
    sampled `MEMORY USAGE`.
- **Proof:** as for 2b1. A join between a small Redis table and a large one plans a broadcast of the Redis table.

**2b4. Honest filter reporting** (§2.3)

- **Change:** `SupportsPushDownV2Filters.pushPredicates` returns exactly the predicates it didn't push. In Phase 2 it
  pushes only key predicates and `zset` score ranges. Everything else goes back to Spark.
- **Tests:** for each predicate shape, the plan's post-scan filter holds exactly the predicates that weren't pushed.
- **Proof:** as for 2b1.

**2b5. `EXPLAIN` and scan metrics** (§2.10)

- **Change:**
  - **`RedisScan.description`** names the strategy, for example
    `RedisScan[strategy=KeyScan, model=hash, prefix=user:, pushed=[], partitions=12]`.
  - **Metrics:** keys scanned, rows read, bytes and the strategy. The roadmap's "share of reads served by point lookup
    rather than a full scan" comes from them.
- **Proof:** a test reads each strategy's `EXPLAIN` string and its metrics from the executed plan.

**2b6. The V2 golden read scenarios** ([D3](#decisions-for-the-owner))

- **Files:** `it/…/golden/read/**`.
- **Change:** every fixture in `read/` runs through `format("redis")`:
  - the DataFrame scenarios with `model = hash`. The removed options (`infer.schema`, `filter.keys.by.type`) are left
    out, since 4.x does what they did by default;
  - the RDD scenarios through the DataFrame read that the migration guide names (2e5): `fromRedisKV` with `string`,
    `fromRedisList` with `list`, `fromRedisSet` with `set`, `fromRedisZSet*` with `zset`, and
    `fromRedisZRangeByScore*` with `zset` and a pushed score range;
  - `stream-batch-offsets` waits for Phase 3.

  Each difference goes to the owner as a proposed deviation. The ones expected:
  - `df-infer-schema`'s column order and its `_id` column;
  - `df-keys-pattern-prefix`'s key column: 3.x reads `Peter` as `eter`;
  - `fromRedisHash`, which returns any field of any hash, while the `hash` model has a fixed schema;
  - `fromRedisZRange*`'s rank ranges, which no pushed predicate expresses.
- **Proof:** on each Spark line, `-DwildcardSuites=com.redis.sparkredis.it.golden.read` passes, standalone and
  cluster, with only owner-approved deviations.

### Lane 2c: write path

**2c1. Deterministic keys** (§2.4)

- **Files:** `core/…/keys/**`, `core/…/config/WriteOptions.scala`,
  `core/…/model/{hash,string,list,set,zset}/*Write.scala`, `sql/…/write/**`, `error/write.json`, `it/…/write/**`,
  `doc/4.x/writing.md`.
- **Change:**
  - **`key.column`:** the table's prefix plus the column's value (`<table>:<value>`, the 3.x layout).
  - **`key.generate = content-hash`:** a 128-bit digest (for example XXH3-128) of the row's canonical encoding.
    `doc/4.x/writing.md` defines that encoding: the columns in schema order, each tagged with its type, and
    independent of Spark's internal row format. Identical rows map to the same key and collapse into one, and the doc
    says so.
  - **Neither one** fails at planning with `REDIS_KEY_REQUIRED`. In V2, `df-hash-uuid-keys` asserts that condition.
- **Tests (exit criterion), for every model, on standalone and cluster.** Each compares the whole keyspace snapshot
  (keys, types, values and TTLs), which is stronger than the roadmap's "same set of keys":
  - A write whose first task attempt fails after writing half its rows (a test-only failure when
    `attemptNumber == 0`) leaves exactly the keyspace of a clean write.
  - Writing the same DataFrame twice leaves the same keyspace.
  - `list` with `write.mode = merge` appends, so it repeats elements on a retry. It's tested with `replace` instead,
    and the docs say so ([D12](#decisions-for-the-owner)).
- **Proof:** `./mvnw -B verify -pl spark-$L -am -Dredis.image=redis:$R` passes with the new suites.

**2c2. Slot-clustered distribution** (§2.4, #131, #271, #283, #138)

- **Files:** `sql/…/write/**`, `sql/…/functions/RedisSlot.scala`.
- **Change:**
  - The write implements `RequiresDistributionAndOrdering`, clustered by the key's slot and ordered by key.
    `write.distribution = none` turns it off.
  - `redis_slot` is a V2 `ScalarFunction`: the CRC16 slot of the key's hash tag. 2e1's catalog lists it.
  - **The clustering expression uses the columns the key comes from.** `_key` isn't a column of the data being
    written. So it's `redis_slot('<prefix>', <key.column>)`, or, for `key.generate = content-hash`, a function of
    every column.
  - **Check first:** Spark resolves a clustering function through the table's `FunctionCatalog`, and a
    `format("redis")` write with no catalog configured may not have one. 2c2 tries it on Spark 4.1 first, and
    follows [D11](#decisions-for-the-owner) if it fails.
- **Tests:** with the distribution on, each write task touches one shard (a write metric). With `none`, writes still
  succeed.
- **Proof:** as for 2c1.

**2c3. Save modes and `write.mode`** (§2.4, #351, #389, #332, #285)

- **Change:**
  - **`Append` is an upsert.** `write.mode = merge`, the default, keeps the fields missing from the new row.
    `write.mode = replace` swaps the row atomically, per key: `MULTI`, `UNLINK`, the model's write, `EXPIRE` when
    there is a TTL, then `EXEC`.
  - **`zset`, `list` and `set` write per key** ([D12](#decisions-for-the-owner)). Their rows are members, so a task
    writes all of a key's rows together; 2c2's ordering puts them next to each other.
    - `replace` swaps the whole collection in one `MULTI`/`EXEC`: `UNLINK`, then `ZADD`, `RPUSH` (in `index` order)
      or `SADD`.
    - `merge` adds the members. `ZADD` and `SADD` are idempotent; `RPUSH` isn't.
  - **`Overwrite`** truncates with a per-shard `SCAN` and `UNLINK` (`SupportsTruncate`). Overwriting index-backed
    tables (`FT.DROPINDEX DD`, `overwrite.strategy = swap`) is Phase 4b.
- **Tests:** `merge` and `replace` for each model, on standalone and cluster, and during resharding. V2's
  `df-hash-overwrite` scenario.
- **Proof:** as for 2c1.

**2c4. TTL** (§2.4)

- **Change:**
  - **The options:** `ttl` for the table, `ttl.column` or `expireat.column` per row, and per-field TTL for `hash` with
    `HSETEX`.
  - **A value and its TTL are always written atomically:**
    - with one command where Redis has one: `SET … EX`, or `MSETEX` (2c5);
    - otherwise with the write and `EXPIRE` in one `MULTI`/`EXEC` on the key.
  - **Row TTL stays key-level,** as the spec decided. `HSETEX` sets field TTLs, so it's used only for per-field TTL.
    A row TTL on a hash is `HSET` and `EXPIRE` in one `MULTI`/`EXEC`, so `TTL key` reports the TTL, as in
    `df-hash-ttl`. R2a measures what the `MULTI`/`EXEC` costs per key, as §2.4 asks.
- **Proof:** as for 2c1. `MonitoredCommands` never sees a value and its `EXPIRE` outside one `MULTI`/`EXEC`.

**2c5. Fast paths** (§1, §2.2)

- **Change:**
  - **`MSETEX`** (8.4) for `string` batches with a TTL. Without it, pipelined `SET … EX`.
  - **`HIMPORT`** (8.10, Open Source only) for bulk `hash` loads. Without it, pipelined `HSET`.
  - Both are gated on 2a2's probe, never on a version number.
  - **Check first:** how `HIMPORT` handles a key's TTL and a partial failure. It's used only where it writes the same
    keys, values and TTLs as the fallback.
- **Tests:**
  - Both sides, on standalone and cluster. The capability side runs on a line that has it: R1 brings 8.10 back. The
    fallback side runs with an ACL user that may not run `COMMAND`.
  - The V2 golden write scenarios pass on both paths.
- **Proof:** as for 2c1, on `redis:8.2` and on `redis:8.10`.

**2c6. Binary columns and loud failures** (§2.4)

- **Change:**
  - **`BinaryType` columns** are written as raw bytes in `hash` and `string` (#205, #304, #320, #120). That differs
    from `df-hash-all-types`, where 3.x stored `[B@…`, so it's a proposed deviation (D3).
  - **Failures are loud.** Any error reply fails the task with `REDIS_COMMAND_FAILED`, and Spark retries it. Pipelines
    are bounded by `pipeline.max.commands` and `pipeline.max.bytes` (#347, #375, #359, #267, #197).
- **Tests:**
  - An `OOM` reply (a container with a small `maxmemory` and `noeviction`) fails the job.
  - A `WRONGTYPE` reply in the middle of a batch fails the task.
  - A row is never reported as written unless it is in Redis.
- **Proof:** as for 2c1.

**2c7. The collection writers, write metrics and the V2 golden write scenarios** ([D3](#decisions-for-the-owner))

- **Files:** also `it/…/golden/write/**`.
- **Change:**
  - **Writers:** `string` with `SET`, `zset` with `ZADD`, `set` with `SADD`, and `list` with `RPUSH`, per key as 2c3
    says. When `list.max.length` caps a list, `LTRIM` goes in the same `MULTI`/`EXEC`.
  - **Metrics:** rows and bytes written, shards per task, and the fast path used.
  - **The V2 golden scenarios:** every fixture in `write/` runs through `format("redis")`:
    - the DataFrame scenarios with `model = hash`;
    - the RDD scenarios through the DataFrame write that the migration guide names (2e5), each with and without a
      TTL: `toRedisKV` with `string`, `toRedisZSET` with `zset`, `toRedisSET` with `set`, `toRedisLIST(s)` and
      `toRedisByteLIST(s)` with `list`, and `toRedisHASHes` and `toRedisByteHASHes` with `hash`;
    - the `df-binary-*` scenarios assert the error for `model = binary` (2e2). Their fixtures feed 2e3's round trip;
    - `stream-consumer-group` waits for Phase 3.

    The expected deviations, for the owner:
    - `df-hash-all-types`: timestamps (§2.8) and binary (2c6);
    - `df-hash-uuid-keys`: an error instead of keys (2c1);
    - `toRedisFixedLIST`: the list's order, since `list` appends;
    - `toRedisHASH`: it writes one hash from many pairs, and no row-shaped model does that.
- **Proof:** on each Spark line, `-DwildcardSuites=com.redis.sparkredis.it.golden.write` passes, standalone and
  cluster, with only owner-approved deviations.

### Lane 2d: config and security

**2d1. `url` and named profiles** (§2.9, #349, #213, #249)

- **Files:** `core/…/config/{RedisUrl,ConnectionOptions,Profiles}.scala`, `error/config.json`, `it/…/config/**`,
  `doc/4.x/configuration.md`.
- **Change:**
  - **`url`** rejects a database number in its path with `REDIS_DATABASE_NUMBER_UNSUPPORTED` (§2.14).
  - **Named profiles** are `spark.redis.<profile>.*`, picked with the `profile` option. 2e1's catalog namespaces are
    these profiles.
  - **A source option overrides only its own setting.** The other settings still come from the session or the
    profile.
- **Tests:** each precedence case. Among them, #213's: setting `url` on a source keeps the session's `user` and
  `password`.
- **Proof:** `./mvnw -B verify -pl spark-$L -am -Dredis.image=redis:$R` passes with the new suites.

**2d2. Secrets and redaction** (§2.9, [D6](#decisions-for-the-owner))

- **Change:**
  - **`password` and `spark.redis.password`.** `auth` fails with `REDIS_OPTION_RENAMED`, from 2e2's table, so 2d2's
    test for it needs 2e2 merged.
  - Spark's default `spark.redaction.regex` covers keys that contain `password`.
  - The connector's own log lines, exception messages, `toString`s and `EXPLAIN` strings never show a password, a
    token or a URL with credentials in it.
  - An empty `user` counts as unset, so it's `default` (§2.9).
  - D6 decides what happens to a password inside a `url` that is set in the Spark conf.
- **The automated test (exit criterion).** A job sets a password in the Spark conf, in a source option and in a
  profile, with the Spark UI on. Then:
  - the Environment tab, read from the running UI's REST API (`/api/v1/applications/<id>/environment`), shows none
    of them;
  - the log, captured during a successful job, a failed connection and a failed write, contains none of them;
  - neither do the plan's string or the exceptions' messages.
- **Proof:** as for 2d1.

**2d3. TLS per connection** (§2.9, #305)

- **Files:** also `core/…/client/tls/**`, and new mTLS files under `it/…/env/` and `src/test/resources/containers/`.
- **Change:** a truststore, a keystore, mTLS and SNI, set as options on each connection instead of through the
  JVM-wide `javax.net.ssl.*` properties. The store passwords are secrets, and 2d2's test covers them.
- **Tests:**
  - A TLS container that requires client certificates (`tls-auth-clients yes`) accepts the right keystore.
  - The wrong truststore fails.
  - Two sources with different stores work in one job.
- **Proof:** as for 2d1.

**2d4. `client.name` and least-privilege ACLs** (§2.9, #398)

- **Files:** also `doc/4.x/security.md`.
- **Change:**
  - **`client.name`** is sent in `HELLO 3 … SETNAME`. 2a2 sends it, and 2d owns the option and its docs.
  - **`doc/4.x/security.md` publishes ACL rules** for a batch reader, a batch writer and a catalog admin. The stream
    consumer's rules come with Phase 3.
- **Tests:** each role's documented ACL user runs that role's job, and fails the next role's job with a permission
  error. The test reads the rules from the doc, so the two can't drift apart.
- **Proof:** as for 2d1.

### Lane 2e: catalog and migration

**2e1. `RedisCatalog`** (§2.6)

- **Files:** `sql/…/catalog/**`, `error/catalog.json`, `it/…/catalog/**`, `doc/4.x/catalog.md`.
- **When:** after 2d1, whose profiles are its namespaces.
- **Change:**
  - It implements `TableCatalog`, `SupportsNamespaces` and `FunctionCatalog`. Namespaces are 2d1's connection
    profiles. There is no `SELECT`.
  - Tables are `CatalogEntry`s (2a4):
    - `CREATE TABLE … USING redis TBLPROPERTIES (model = …, prefix = …, key.column = …)` writes one;
    - `index = 'true'` fails with a condition until Phase 4b;
    - `ALTER TABLE … ADD COLUMN` updates the entry;
    - `DROP TABLE` removes the entry, and `DROP TABLE … PURGE` also removes the data, with `SCAN` and `UNLINK`.
  - A table's catalog entry sets its model, through `ModelResolver` (2a4).
  - The function catalog lists `redis_slot` (2c2).
  - If 2c2's decision was `SupportsCatalogOptions`, the provider routes writes to this catalog here. That edits 2a's
    `RedisTableProvider`, so the PR names it.
- **Proof:** `./mvnw -B verify -pl spark-$L -am -Dredis.image=redis:$R` passes with the new suites.

**2e2. Renamed and removed options** (§2.11)

- **Files:** `sql/…/options/**`.
- **Change:** each name in §2.11's table fails at planning with `REDIS_OPTION_RENAMED` or `REDIS_OPTION_REMOVED`,
  which names the replacement. It does so as a source option and as a `spark.redis.*` key. There are no aliases. Names
  are matched exactly, so `ssl.verify.hostname` isn't caught as `ssl`.
- **Tests:** one per name (§2.12), and one that `ssl.verify.hostname` still works.
- **Proof:** as for 2e1.

**2e3. `spark-redis-migrate`** (§2.11, Amendment 1's A1)

- **Files:** `sql/…/migrate/**`, `it/…/migrate/**`.
- **Change:** a main class in the connector jar, `com.redis.sparkredis.migrate.Main`, run with `spark-submit`. It
  writes through the 4.x models, so it starts once 2c and 2f have merged.
  - **Schema keys:** each `_spark:<table>:schema` key becomes a `CatalogEntry` with `model = hash`, through a copy of
    `SchemaMigration`'s decoder. The 3.x class runs on Jedis 3.9, isn't on the 4.x classpath, and goes in 2e4.
  - **`binary` rows:** `--to json` or `--to hash`, through a copy of `RestrictedDeserialization` and its allowlist.
  - **`--dry-run`** reports each key it would change.
- **The round trip (exit criterion), on every Spark line.** Each Phase 0 fixture is loaded into Redis, migrated, and
  read back with `format("redis")`:
  - the 7 blobs in `src/test/resources/legacy/`;
  - the 3 schemas in `src/test/resources/java-serialized-schemas/`;
  - the keyspaces of the `df-binary-*` and `df-hash-*` write fixtures.

  The rows equal what 3.x wrote, and each catalog entry's schema equals the 3.x schema.
- **The A1 decision.** If the round trip passes on Spark 4, no `branch-3.x` is cut, and the PR says so. If a fixture
  needs Spark 3's classpath, the PR stops there, and brings the owner the case for `branch-3.x` (Phase 1 plan,
  lane C).
- **Proof:** as for 2e1, on every Spark line.

**2e4. Delete the 3.x code** ([D4](#decisions-for-the-owner))

- **When:** after 2b, 2c, 2d and 2f have merged, and after R2a has moved CI's benchmark job to the 4.x suites.
- **Files:**
  - deletes `src/main/**`, `src/test/scala/**` and `baseline-3x/`;
  - deletes the 3.x pages in `doc/`, every page but `dev.md`, which is updated for the new layout;
  - deletes the 3.x entries in `scripts/spark-internal-allowlist.txt`;
  - edits lane R's files, and its PR names them: the parent pom's `<modules>`, the `Makefile`'s `test-3x`,
    `ci.yml`'s `baseline-3x` job, `release.yml`'s `baseline-3x/pom.xml` path, and `README.md`'s links to the
    deleted pages.

  `src/test/resources` stays.
- **Change:**
  - The RDD API, DSv1, the 3.x Structured Streaming source and the `org.apache.spark.sql.redis` package go. Only
    2a4's stub stays.
  - The PR lists every deleted suite, each with the 4.x test that covers its behaviour, or "3.x only" and why.
  - `check-legacy-redis.sh --all` runs on every source tree from now on (Phase 1's A4).
- **Proof:**
  - `git grep -l -e com.redislabs -e org.apache.spark.sql.redis -- '*.scala' ':!evals/'` finds only the stub. The
    eval acceptance suites under `evals/` stay: they test the Phase 1 tasks on their own base.
  - `./mvnw -B verify` passes, and `check-legacy-redis.sh --all` exits 0.

**2e5. The migration guide** (`doc/4.x/migration.md`)

- **Change:**
  - **First, the default model:** it's now `json`, so a 3.x job that relied on `hash` sets `model = hash` (spec §3).
  - **Every RDD function** maps to its table model and options. Each row cites the V2 golden scenario that shows the
    same data, or the deviation and what to do instead.
  - **Every 3.x option** maps to its replacement (§2.11).
  - **3.x data:** `binary` rows and schema keys move with `spark-redis-migrate`.
  - **What M1 doesn't have:** streaming comes with 4.0.0 GA. Until a job moves, the 3.x releases work on Spark 3.5,
    whose extended LTS runs until November 2027.
  - **Connection changes:** RESP3 only, TLS hostname verification, and installing two connectors that both register
    `redis`.
- **Proof:** every RDD function in `redisFunctions.scala` at `3fb24ec`, and every option in §2.11's table, has a row.

### Lane 2f: the `json` model

**2f1. The codec** (§2.8)

- **Files:** `core/…/model/json/**`, `error/json.json`, `it/…/json/**`, `doc/4.x/json.md`.
- **Change:**
  - Strings, numbers and booleans are native JSON. A `struct` is an object, and `array` and `map` columns are arrays
    and objects. A `map` whose keys aren't strings fails with `REDIS_TYPE_UNSUPPORTED`.
  - Binary is base64. Dates and timestamps are ISO-8601, or epoch milliseconds with `timestamp.format = epoch_millis`.
  - A `VARIANT` column fails with a condition until Phase 4a.
  - **Numbers that may not round-trip** ([D13](#decisions-for-the-owner)). 2f1 first checks what RedisJSON returns
    for a `decimal(38,18)` and for a long beyond 2^53, and follows D13.
- **Proof:** `./mvnw -B verify -pl spark-$L -am -Dredis.image=redis:$R` passes with the new suites.

**2f2. Read**

- **Change:**
  - `JSON.MGET <keys> $`, grouped by slot, for key scans (2b) and point lookups (2b2). When few columns are needed,
    `JSON.GET <key> <path>…` per key instead.
  - The schema comes from the read's schema, the catalog entry, or a sample of N documents.
- **Proof:** as for 2f1.

**2f3. Write** ([D7](#decisions-for-the-owner))

- **Change:**
  - **`replace`:** `JSON.SET <key> $`.
  - **`merge`:** `JSON.MERGE <key> $`, with the row's non-null columns only.
  - **Batches in `replace` mode without a TTL** use `JSON.MSET`, within one slot. `JSON.MSET` replaces whole
    documents, so `merge` never uses it.
  - **With a TTL,** the write and `EXPIRE` go in one `MULTI`/`EXEC` (§2.4).
- **Proof:** as for 2f1.

**2f4. `json` as the default, and its layout fixtures** (#348)

- **Files:** also `it/…/golden/json/**`.
- **Change:**
  - `JsonModel` replaces 2a4's stub. A write without `model` now uses `json`, and 2a4's `REDIS_MODEL_AMBIGUOUS` check
    protects the tables that 3.x wrote as hashes.
  - **New golden scenarios, `json-*`:** key column, append, nulls, TTL, nested types and all types. The owner captures
    their fixtures, which then protect M1's `json` layout as the 3.x fixtures protect `hash`.
  - **Benchmarks:** R2a adds a 1M-row `json` write and read. They're the first baseline for Phase 4a.
- **Proof:** the `json-*` scenarios pass on every Spark line, standalone and cluster, against the fixtures the owner
  captured.

### Lane R: release, CI and benchmarks

**R1. The other Redis lines return** (Phase 1 open item 7, [D5](#decisions-for-the-owner))

- **Files:** `versions.yml` only.
- **Change:**
  - `redis_secondary` gets 8.2, 8.4, 8.8 and 8.10. 8.4 leaves at its EOL, on 2027-01-01.
  - `redis_preview` gets 8.12 while it's a release candidate.
- **Proof:** the CI run after the merge has every Spark line with every supported Redis line, and no other file
  changed (eval 02's rule).

**R2a. The 4.x benchmark suites** (Phase 1 B3; after 2b, 2c and 2f merge, before 2e4)

- **Files:** new `it/…/bench/**`; CI's benchmark job in `ci.yml`.
- **Change:**
  - **The Phase 0 scenarios, through `format("redis")`:** the 1M-row `hash` write (`Overwrite`), the reads (all
    fields, 1 field, 0 fields), `take-10` and cleanup; the single-row steps; and 10k keys of 1M by `_key IN (…)`.
  - **New scenarios:** a 1M-row `hash` write with a TTL (§2.4 asks what `MULTI`/`EXEC` costs), and the 1M-row `json`
    write and read (2f4).
  - **The point-lookup criterion:** 10k keys from a 10M-key table, recording keys scanned and the strategy.
  - **The stream benchmarks** have no M1 counterpart until Phase 3.
  - **Writes go through the catalog** if D11 makes slot clustering need it, so the benchmark measures the
    distribution the docs recommend.
  - **CI's benchmark job** runs the 4.x suites instead of `-pl baseline-3x`, so it keeps working after 2e4. Its
    regressions stay warnings ([D9](#decisions-for-the-owner)).
- **Proof:** CI's benchmark job passes on the 4.x suites, with every timing in its CSV.

**R2b. The comparison** ([D9](#decisions-for-the-owner); on the release candidate)

- **Files:** new `doc/modernization/benchmarks/baseline-3.x-idle.{csv,md}` and
  `doc/modernization/benchmarks/m1.{csv,md}`.
- **Change:** the re-measured baseline. 3.x at `987aba1` on JDK 8, and the M1 candidate on `spark-4.2` and JDK 17,
  run back to back, three runs each, on the owner's idle Mac. They run against Redis 8.2, in standalone and in the
  3-primary cluster, as in Phase 0. The Phase 0 files stay as the record.
- **Proof:**
  - `cluster/hash/many-1000000/write` takes at most half the re-measured baseline's median (exit criterion).
  - Every other benchmark is within 10% of the baseline, or `m1.md` names it and says why.
  - The 10k-of-10M lookup reports 0 keys scanned and the strategy `PointLookup`.

**R3. Release preparation** (Phase 1 B4)

- **Files:** `README.md`, `.github/workflows/release.yml`, new `.github/release.yml`.
- **Change:**
  - **`README.md`** gets a "4.0.0-M1" section:
    - the coordinates, `core` included;
    - the GitHub Packages token, and the Release assets, which need none;
    - what M1 has and what it lacks: no RDD API, DSv1 or streaming yet, `json` as the default, RESP3 only and TLS
      hostname verification;
    - a link to the migration guide.
  - **The smoke job** in `release.yml`: `spark-submit` on Spark 4.1, 4.2 and 4.3, with each released
    jar-with-dependencies. It writes and reads a `hash` table as `df-hash-key-column` does, and a `json` table, and
    compares both with their fixtures.
  - **`.github/release.yml`** groups the generated notes by the `phase-2/<lane>` label (Phase 1 open item 5).
- **Proof:** `release.yml`'s dry run passes, smoke job included.

**R4. Release 4.0.0-M1** ([D8](#decisions-for-the-owner))

- **Change:**
  - Once every other exit criterion is met, the owner tags `v4.0.0-M1`. `release.yml` runs the full matrix,
    deploys, and creates the GitHub Release, signed if the key is set.
  - **The issues:** the exit review lists each issue in the roadmap's "Issues closed" for Phase 2 and in Amendment 1's
    A2, with the step and the test that resolve it. Closing the upstream issues is the owner's call. Agents don't
    comment on or close them (`CLAUDE.md`).
- **Proof:**
  - The release exists, with its assets.
  - Each artifact resolves from GitHub Packages with a token.
  - The smoke job passes.

## Order

0. **The owner** signs off Phase 1, merges this plan into `spike/phase-1`, creates `spike/phase-2` from it, and tags
   `eval-base-phase-1-exit` (X3).
1. **X1 and 2a1.** Everything else builds on 2a1. R1 follows, since it's one line.
2. **2a2, 2a3 and 2a4,** in one session, in that order. **X2 and X3** run alongside, because they touch only
   `evals/`.
3. **After 2a4, up to three sessions at a time:**
   - **first 2b, 2c and 2f,** the three biggest lanes. `json` is the default model, so 2f starts early;
   - **then 2d and 2e,** as sessions free up. Each starts with the step the other needs: 2d1 (the profiles, for
     2e1's namespaces) and 2e2 (the renamed-option table, for 2d2's `auth` test);
   - **2e3** once 2c and 2f have merged, because the tool writes through their models;
   - **R2a** once 2b, 2c and 2f have merged;
   - X1's skill updates land once 2a4 has merged, and X4 adds a task as each PR merges.
4. **2e4, then 2e5,** after 2b, 2c, 2d, 2f and R2a merge.
5. **R2b and R3,** on the release candidate.
6. **X5,** the end-of-phase eval run.
7. **R4, then the exit review.**

## Exit criteria

The owner signs off on each item.

From the roadmap:

- [ ] **Golden layouts through V2:** every golden write and read scenario except `stream-*` passes through
      `format("redis")` on every Spark line, standalone and cluster. The only differences are the entries in
      `v2-deviations.json` (2a4, 2b6, 2c7; D3).
- [ ] **2× writes:** `cluster/hash/many-1000000/write` takes at most half the re-measured baseline's median (R2b).
- [ ] **Point lookups:** a lookup of 10k keys from a 10M-key table reports no keys scanned and the strategy
      `PointLookup` (2b2, R2a, R2b).
- [ ] **Migration:** `spark-redis-migrate` round-trips every Phase 0 fixture, on every Spark line (2e3).
- [ ] **Deterministic keys:** retrying a write task, or writing a batch again, leaves exactly the same set of keys,
      for every model (2c1).
- [ ] **No credentials:** the automated test finds none in the Environment tab, the logs, the plans or the exceptions
      (2d2; D6).
- [ ] **Errors:** `check-errors.sh` and `check-error-conditions.sh` exit 0. Every error goes through `RedisErrors`,
      and every condition has an SQLSTATE, a doc entry and a test that asserts it by condition (2a2, X1).
- [ ] **RESP3 and the baseline:** the protocol test shows `resp=3` for every connection on standalone, cluster, TLS
      and Sentinel (2a2, 2a3). `m1.md` compares every benchmark with the idle-machine baseline (R2b).

From Amendment 1 and Phase 1:

- [ ] **No 3.x API:** nothing is left of the RDD API, DSv1 or `org.apache.spark.sql.redis` except the stub, and
      `check-legacy-redis.sh --all` exits 0 on every source tree (2e4).
- [ ] **Redis lines:** the full matrix passes in one run after a merge, on every supported Redis line (R1).
- [ ] **4.0.0-M1 is released,** with its assets. It resolves from GitHub Packages, its smoke job passes, and it's
      signed if D8's key is set (R3, R4).
- [ ] **Guardrails:** `CLAUDE.md`, `REVIEW.md`, the skills and the evals are updated for Phase 2. The runner is
      automated, the suite has at least 20 tasks, and the pass rate is recorded at both ends (X1–X5).

## Decisions for the owner

**All fourteen accepted by the owner on 2026-11-30, as recommended.** The steps above follow them. D11, D13 and D14
apply only if their step's check finds the case they cover: 2c2 for D11, 2f1 for D13, 2a2 for D14.

| # | Question | Decision |
|---|---|---|
| D1 | **Where do the 3.x code and the 4.x code build?** Jedis 3.9 and Jedis 8 can't share a classpath | The 3.x code stays in `src/`, built by an unpublished `baseline-3x/` module on the reference line, until 2e4. `core/` is a Maven module, published as `com.redis:spark-redis-core_2.13`. `sql/` and `it/` are source trees that each `spark-4.<n>/` module builds, so the per-Spark coordinates don't change. Nothing in `src/` moves, so the fixture paths, the hook and the Phase 1 eval setups keep working |
| D2 | **What does `core` take from Spark?** Spec §2 puts the table models' codecs in `core`, which depends on Jedis and slf4j only. But `StructType` is in `spark-sql-api` and `InternalRow` in `spark-catalyst`, and errors must be `SparkThrowable`s | **Only `spark-common-utils`, as `provided`, for the `SparkThrowable` interface.** The models work on the connector's own schema and value types, and `sql`'s `RowConverter` converts each row once (2a4). R2b's numbers show what that costs. The alternative, codecs in `sql` built per Spark line, saves the conversion but departs from §2's module table. **Error files:** §2.10 says one `error-conditions.json`; this plan uses one file per lane in the same format, which Spark's reader merges, so lanes don't edit one shared file. A test on each Spark line reads them with Spark's `ErrorClassesJsonReader` |
| D3 | **What does "every golden-layout test passes through the V2 path" mean, where the spec changes 3.x behaviour?** | V2 compares with the unchanged 3.x fixtures. An owner-only `golden/v2-deviations.json` lists the differences, each with its spec section. `_spark:<table>:schema` keys aren't compared, because 2e3's round trip covers them. `*-uuid-keys` and `df-binary-*` assert their planning errors. `stream-*` wait for Phase 3. An RDD scenario with no DataFrame equivalent that writes the same data (`toRedisFixedLIST`, `toRedisHASH`, `fromRedisHash`, `fromRedisZRange*`) is a deviation the migration guide explains, not a new option. Keeping `toRedisFixedLIST`'s layout would need a spec amendment: a `list` option to push at the head |
| D4 | **Delete the 3.x code and its tests in 2e4?** `CLAUDE.md` rule 5 doesn't let an agent delete tests on its own | **Yes**, as Phase 1's D3 did for DStreams. The PR lists each deleted suite with its 4.x replacement, or "3.x only". This also deletes the 3.x Structured Streaming source, so M1 has no streaming. Phase 3 brings it, with GA |
| D5 | **When do the other Redis lines return?** The 2026-11-23 decision was "before 4.0.0-M1" | **Now, in R1,** as `redis_secondary`: they run after each merge and nightly, and PRs stay on 8.6. 2c5's `HIMPORT` needs 8.10 to be tested at all, and the release's full matrix needs every line green anyway |
| D6 | **A password inside a `url` set in the Spark conf shows in the Environment tab.** Spark's default redaction regex doesn't match `spark.redis.url`. The spec's own catalog example (§2.6) puts a password there | Fail at planning, with a condition that names `password`, when a `url` in the Spark conf carries a password. Allow it in a source option's `url`, since Spark redacts `url` options in plans (`spark.sql.redaction.options.regex`). If you agree, §2.6's example needs amending. The alternative is to document the risk, and let 2d2's test cover `password` only |
| D7 | **`merge` for `json`.** The default `write.mode` is `merge`, which keeps missing fields, and `json` is the default model. The roadmap puts `JSON.MERGE` in Phase 4a | Bring `JSON.MERGE` into 2f, with null columns left out of the patch, so `json`'s `merge` keeps old values as `hash`'s does. 4a keeps `VARIANT` and partial updates by path. The alternative, `replace` only for `json` in M1, makes the default combination fail |
| D8 | **Sign M1?** (Phase 1 D4, carried) | Add `GPG_PRIVATE_KEY` and `GPG_PASSPHRASE` to the fork before tagging. M1 is the first release users get, and spec §2.13 says releases are signed. Without them, M1 ships with the SBOMs and checksums, as D4 allowed |
| D9 | **Who measures the benchmark baseline, and where?** (Phase 1 D7, carried) | You do, on your idle Mac: 3.x at `987aba1` on JDK 8 and the M1 candidate, back to back, three runs each, on Redis 8.2. They go in new files, so Phase 0's numbers stay as the record. The stream benchmarks are n/a until Phase 3. CI's numbers don't gate: CI read 1,000,000 stream entries in about 3 s, against about 130 s on the Mac (Phase 1 open item 6). Spec §2.12 says a regression over 10% fails the nightly run; CI's benchmark job keeps them as warnings, as in Phases 0 and 1, until a stable runner exists |
| D10 | **Where and how often does the eval runner run?** The roadmap says nightly, and on every guardrail change. At the end of Phase 1, 9 tasks cost $32.74 | On your Mac, where the agents run: on every guardrail PR, which must not lower the pass rate, and weekly. Not nightly until the cost of a 20-task run is known (about $70–80, from Phase 1's costs). The Phase 1 tasks stay runnable from their own base, but leave the guardrail gate after 2e4, because Phase 2's guardrails don't fit a 3.x base |
| D11 | **Slot clustering without a catalog.** If 2c2's check shows Spark can't resolve `redis_slot` for a `format("redis")` write with no catalog configured | Cluster by `redis_slot` when the write goes through `RedisCatalog`. Without a catalog, cluster by the key's source columns, which still keeps each key's rows in one task, and the docs say the catalog is faster. Don't configure a catalog behind the user's back. `SupportsCatalogOptions` can come later if users want both |
| D12 | **Collection writes and retries.** For `zset`, `list` and `set` a row is a member. A per-row `replace` would leave one member per key, and a retried `RPUSH` repeats elements, while the roadmap's test only compares the set of keys | Write the collection models per key (2c3): `replace` swaps a key's whole collection in one `MULTI`/`EXEC`, and `merge` adds members, which `ZADD` and `SADD` make idempotent. `list` with `merge` appends, so a retry repeats elements: the docs say so, and the retry test covers `list` with `replace`. 2c1's tests compare the whole keyspace, not just the keys |
| D13 | **JSON numbers.** RedisJSON may not keep a `decimal(38,18)` exactly, and §2.8 says numbers are native JSON | If 2f1's check shows loss, write `decimal` columns as JSON strings, which round-trip exactly, and every other number natively. That needs a line in §2.8. The alternative, native numbers with documented rounding, loses data silently |
| D14 | **Errors raised in a task.** §2.10 says a `SparkThrowable` raised in a task reaches the driver unwrapped. Spark may wrap task failures in its own job-failure exception, which the connector can't change | If 2a2's check shows Spark wraps it, accept the first `SparkThrowable` in the cause chain as meeting §2.10: the tests assert it by condition, and the docs show how to find it. §2.10's sentence then needs amending |

## Risks

| Risk | Mitigation |
|---|---|
| Jedis 8's cluster client finds slots with `CLUSTER SLOTS`, or follows redirects on its own. Spec §2.1 and §2.14 rule both out | 2a2 checks what it sends, with `MonitoredCommands`. If it does either, the executor uses per-node connections and 2a3's topology instead of `RedisClusterClient`, as the 3.x code does with its pools |
| A partition can't scan part of a node's slots, because `SCAN` has no slot filter on 8.2 | 2b1 measures the two options before choosing: scanning the whole node and keeping the partition's slots, or one partition per node |
| `redis_slot` can't be resolved for `RequiresDistributionAndOrdering` without a configured catalog | 2c2 checks it on Spark 4.1 first, and follows D11 if it fails |
| `df.write.format("redis").save()` with Spark's default save mode, `ErrorIfExists`, is refused for a plain `TableProvider` | The docs and examples set `mode("append")` or `mode("overwrite")`. `SupportsCatalogOptions` (D11) would make the default work |
| A `SparkThrowable` thrown in a task reaches the driver wrapped in Spark's job-failure exception | 2a2 checks it first, and the error tests follow D14 |
| Converting Spark's rows to the connector's own values costs write and read throughput (D2) | `RowConverter` converts each row once, without per-value boxing where it can. R2b's profile shows the cost, and D2's alternative stays open if it matters for the 2× gate |
| Jedis 8 sends the client name in a separate `CLIENT SETNAME` after `HELLO 3`, not inside it as §2.1 says | 2a2 checks it first. Either way every connection is RESP3; the PR records what Jedis does |
| Sentinel and the replicas announce container addresses that the Mac can't reach | Each test topology runs in one container, on free host ports that it announces as `127.0.0.1`, as the cluster container does |
| Spark applies runtime filtering only under its own conditions, such as a small other side | 2b2's test names the settings it runs with, and `doc/4.x/reading.md` says when runtime filtering applies |
| JSON numbers lose precision: decimals, and longs beyond 2^53 | 2f1 checks first, and follows D13 |
| `HIMPORT` can't keep a key's TTL atomic, or the same layout | 2c5 uses it only where it writes the same data, and the golden scenarios run on both paths |
| The 2× write gate isn't reached on Redis 8.2, where `HIMPORT` doesn't exist | R2b reports where the time goes, from the metrics (shuffle, pipeline depth, round trips), and runs the benchmark on 8.10 too. Only the owner changes the gate |
| `v2-deviations.json` becomes a way around the golden tests | Only the owner writes it, each entry cites a spec section, and `REVIEW.md` pass 4 checks that a PR's V2 differences are all listed there |
| 2e4 deletes code that open lanes still read | 2e4 starts after 2b, 2c, 2d and 2f merge, and lists every suite it deletes |
| Review can't keep up with three lanes. Phase 1 ran one session at a time | Up to three, as the roadmap says, and the owner can run fewer. 2a's seams keep the lanes off each other's files, so their order matters little |
| Upstream moves during the phase: Spark 4.4 GA (expected January 2027), Redis 8.12 GA, and Redis 8.4's EOL (2027-01-01) | R1 puts 8.12 in `redis_preview` and drops 8.4 at its EOL. Adding Spark 4.4 follows the `new-spark-line` skill in a PR of its own, and isn't an M1 requirement |
| The eval runner can't give sandboxed sessions their own `$TMPDIR` | It runs the tasks one at a time instead (X2) |
| Spark 4.1 reaches EOL (about June 2027) | As in Phase 1: its module and CI jobs go, and 4.2 becomes the floor |

## Measurement

From the roadmap's "How we measure it", recorded in the Phase 2 exit review:

- time from approving this plan to the exit sign-off
- how much the plan is reworked during the phase
- first-pass merge rate of the Phase 2 PRs
- PRs merged before their CI finished, which the owner accepts (Phase 1 open item 4)
- repeat mistakes that needed a `CLAUDE.md` line
- concurrent sessions in flight
- the eval pass rate at the start and end of Phase 2, with each task's time and cost
- each benchmark against the idle-machine baseline
- the share of reads served by point lookup rather than a scan, from 2b5's metrics
- the open-issue count, and the Phase 2 issues that M1 resolves (R4)
- the change-failure rate after 4.0.0-M1: fixes the release needed, counted at the next phase's exit
- the time from an upstream GA to a supported release, if Spark 4.4 or Redis 8.12 reaches GA during the phase
