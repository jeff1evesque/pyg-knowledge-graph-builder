# Running a Job

How to configure a run, what each parameter does, and what the cluster needs
before a large one.

## PyG Configuration

The PyG builder accepts an optional configuration dict:

```json
{
    "node_types": ["cpi_Index", "ppi_MonthlyChange", "market_PriceObservation"],
    "edge_types": ["bls_enrichment_precedes", "bls_enrichment_correlatesWith"],
    "feature_config": {
        "normalize": true,
        "vector_dim": 1024,
        "chunk_node_threshold": 500000
    },
    "edge_feature_config": {
        "enabled": true,
        "edge_vector_dim": 32,
        "chunk_edge_threshold": 1000000,
        "max_edge_types_per_batch": 8,
        "enabled_categories": ["temporal", "option_stock", "escalation"]
    },
    "include_temporal_nodes": true,
    "include_sector_nodes": true
}
```

| Config key | Default | Description |
|-----------|---------|-------------|
| `node_types` | All rdf:type classes | Whitelist of PyG node type names to include |
| `edge_types` | All entity-to-entity predicates | Whitelist of relation names to include |
| `exclude_node_types` | `[]` | PyG node type names to leave out of the graph, with every edge that touches them. The query tables are written before this applies and are unaffected — see [Node types kept out of the `.pt`](#node-types-kept-out-of-the-pt) |
| `feature_config.normalize` | `true` | Z-score normalize numeric features (single-pass per-predicate) |
| `feature_config.vector_dim` | `1024` | Node feature vector dimension — all segments scale proportionally. Minimum 32. |
| `feature_config.chunk_node_threshold` | `500000` | Node count above which chunked collection is used |
| `feature_config.trim_node_features` | `true` | Store only the positions that vary for the node types listed in `spark_jobs/pyg_builder/feature_trim.py`: today `market_quotes_OptionSnapshot`, 173 of 1024. Applies only on the layout the list was measured on, 1024 wide with `class_identity_dim` 192. `false` builds every type at full width — see [Option rows store only the positions that vary](#option-rows-store-only-the-positions-that-vary) |
| `--class_mappings` (CLI) | built-in table | JSON object (or path to a JSON file) of `{source_class_uri: target_class_uri}` merged over `ontology_mapper.CLASS_MAPPINGS`. A `null` target drops a built-in entry. Lets a new source declare its class semantics without editing the module. Where two or more sources share a target the relationship is published as `rdfs:subClassOf`, not `owl:equivalentClass`. |
| `feature_config.numeric_predicate_min_share` | `0.5` | Share of a property's literal values that must parse as numbers for the property to be treated as numeric. At or below it, every value is a category label. Lower it to admit sparsely numeric properties; raise it toward `1.0` to demand near-uniformly numeric ones. |
| `edge_feature_config.enabled` | `true` | Enable/disable edge feature extraction entirely |
| `edge_feature_config.edge_vector_dim` | `32` | Edge feature vector dimension — all segments scale proportionally. Minimum 9. |
| `edge_feature_config.chunk_edge_threshold` | `1000000` | Edge count above which chunked collection is used |
| `edge_feature_config.max_edge_types_per_batch` | `8` | Maximum edge types unioned into one batched collect. Caps the width of the batch's Catalyst plan, which the edge budget alone does not — many tiny types satisfy any edge budget while still producing a plan large enough to exhaust the driver during plan rendering. |
| `edge_feature_config.enabled_categories` | `["temporal", "option_stock", "escalation"]` | Which edge categories receive features. Options: `temporal`, `option_stock`, `escalation`, `correlation`, `causal`, `strategy` |
| `include_temporal_nodes` | `true` | Include Month/Year/Quarter node types |
| `include_sector_nodes` | `true` | Include EconomicSector node types |
| `allow_unregistered_namespaces` | `false` | Build a node type or relation from a namespace no source registers under an `unknown_` name, with a warning, instead of failing the build. For exploratory runs: two vocabularies with a class of the same name share one `unknown_` node type. The query tables read the same key, so a run that writes them needs it in that leg's `--pyg_config` too |

When config is empty, sensible defaults are inferred from the data.

## Job Parameters

| Parameter | Required | Default | Description |
|-----------|----------|---------|-------------|
| `--mode` | Yes | `full` | `full`, `enrichment_only`, or `pyg_only`. `parse_only` also exists but is a diagnostic, not a pipeline stage: it stops at the count that materialises the parse and writes nothing — see [The parse stall](testing.md#the-parse-stall) |
| `--source_paths` | Modes 1,2 | — | Comma-separated source path(s)/URI(s): local directories or `s3a://...`. Each is loaded independently and the results are unioned into a single triples DataFrame before enrichment. Every path must belong to exactly one registered source: by a fragment such as `source=bls` or `quotes`, or else by a folder or file named after the source. A path that matches none, or two, is rejected before Spark starts, and the sources the paths name are the ones whose linkers, date links and cross-source keys are used — see [How a run picks its sources](../reference/sources.md#how-a-run-picks-its-sources). A path naming the archive's `source=sec` partition must also name `feed=filings` or `feed=companyfacts_snapshot`: those are the SEC feeds carrying RDF, and the job rejects the other eight up front rather than failing later on a missing Turtle column. A path naming the snapshot feed adds `sec-companyfacts` to the run's `sources` |
| `--input_mode` | No | `s3` | Where `--source_paths` are opened from. `s3` reads the `s3a://` URIs directly — correct in the cloud, where executors sit beside the bucket. `local` reads a mirror of those same objects from node-local disk instead; see [Reading sources from local disk](#reading-sources-from-local-disk) |
| `--local_source_root` | When `--input_mode local` | — | Root of the staged mirror. Must exist at the same path on every worker |
| `--local_work_dir` | Yes | — | Working directory for the interim enriched Parquet and the final artifacts. Must be reachable by every worker — a shared mount (e.g. NFS) or a URI on shared storage (`s3a://...`); on a multi-node cluster a driver-local path won't do |
| `--s3_archive_bucket` | No | `""` | Optional S3 bucket to *additionally* mirror the final artifacts (`.pt` + metadata + manifest). When empty, artifacts are written only to `--local_work_dir` (which may itself be an `s3a://` path) |
| `--s3_pyg_key` | No | `pyg/{time_period}/{pyg_filename}` | Optional S3 key for the archived `.pt`; the metadata prefix is derived from it |
| `--pyg_filename` | No | `hetero_data.pt` | Local `.pt` filename (override for experiment variants, e.g. `hetero_data_512d.pt`); determines the metadata directory name |
| `--enable_ontology_mapping` | No | `true` | Run the ontology-mapping phase: equivalences, predicate folding, and the derived `rdfs:subClassOf` hierarchy that fills the `class_hierarchy` sub-segment. Applies to modes `full` and `enrichment_only`; `pyg_only` never reaches this phase, so the flag is inert there (and meaningless in that mode's manifest — see [`ontology_schema.json`](../reference/outputs.md#ontology_schemajson)) |
| `--enable_query_tables` | No | `true` | Write the day-partitioned [query tables](../reference/tables.md) beside the enriched triples. `false` skips every table write and leaves the existing artifact set untouched. Applies to modes `full` and `enrichment_only`; `pyg_only` never reaches the phase that writes them |
| `--source_data_day` | No | *(from the paths)* | `YYYY-MM-DD` the run's data describes: which constituents CSV it reads, and the day partition its query tables are written under. Defaults to the day `--source_paths` are partitioned under; state it when they name none, or name more than one. The day also reaches `graph_schema.json`, as [`build_metadata.day`](../reference/outputs.md#which-date-is-which). In `pyg_only` the day comes from the enriched input's `dataset.json`; a flag given there must agree with it, and supplies the day only when `dataset.json` records none |
| `--time_period` | No | Current `YYYY-MM` | Time period label for output paths |
| `--dataset` | No | `""` | Names the combination of sources this run is built from, e.g. `all-sources`. Recorded in the enriched output's `dataset.json`, and from there in every `graph_schema.json`; it is also the folder a published run lands in — see [Naming the dataset](#naming-the-dataset) |
| `--pyg_config` | No | `{}` | JSON string with PyG construction config |
| `--parquet_partitions` | No | `200` | Number of Parquet output partitions |
| `--source_format` | No | `ntriples` | Source RDF format: `ntriples` (one triple per line in `.nt` files) or `turtle_parquet` (self-contained Turtle blobs in a Parquet column). Applies to modes `full` and `enrichment_only` only — `pyg_only` always reads enriched Parquet written by this pipeline. A source whose spec sets its own `source_format` is read in that format instead, so a source that only arrives as N-Triples can share a run with Turtle-in-Parquet sources. The five registered sources set none |
| `--turtle_column` | No | *(auto)* | Column name containing Turtle strings when `--source_format=turtle_parquet`. Ignored for `ntriples` format. Left unset, the column is resolved **per source path**, against the source's own `turtle_columns` when its spec lists them and `TURTLE_COLUMN_CANDIDATES` (`triples`, then `rdf_turtle`) otherwise, so one run can span sources whose schemas disagree; set it to force a single name everywhere |
| `--market_sector_definitions_bucket` | No | `""` | S3 bucket holding the S&P 500 constituents CSVs. **Set this for real runs** — three cross-source links are empty or degraded without it; see the note under Cross-Source Linking |
| `--market_sector_definitions_key` | No | `""` | S3 **prefix** holding those CSVs, or that prefix's `latest.csv` — both work the same. Supplies three things: the ticker to company-ID map that keys the company bridge, the GICS sector classification, and the sub-industry peer links. Without it the first and third are empty and sector classification falls back to a small built-in list. Which CSV a run reads is [Picking the constituents CSV](#picking-the-constituents-csv) |
| `--stock_splits_bucket` | No | `""` | S3 bucket holding the stock split feed. The day's splits become the [`splits/`](../reference/tables.md#splits) query table. Unset, there is no `splits/` table and nothing else changes; see [The stock split feed](#the-stock-split-feed) |
| `--stock_splits_prefix` | No | `""` | Where the feed's `year=` folders sit in `--stock_splits_bucket`. Empty is the bucket's root |
| `--companyfacts_history_bucket` | No | `""` | S3 bucket holding the SEC company facts history. The numbers filed on the run's day become the [`companyfacts/`](../reference/tables.md#companyfacts) query table. Unset, there is no `companyfacts/` table and nothing else changes; see [The company facts history](#the-company-facts-history) |
| `--companyfacts_history_prefix` | No | `""` | Where the history's `YYYY.snappy.parquet` files sit in `--companyfacts_history_bucket`, such as `raw/source=sec/feed=companyfacts`. Empty is the bucket's root |
| `--minute_quotes_bucket` | No | `""` | S3 bucket holding the one-minute quote feed. The day's files become the [`minute_quotes/`](../reference/tables.md#minute_quotes) query table. Unset, there is no `minute_quotes/` table and nothing else changes; see [The minute quote feed](#the-minute-quote-feed) |
| `--minute_quotes_prefix` | No | `""` | Where the feed's `year=` folders sit in `--minute_quotes_bucket`. Empty is the bucket's root |
| `--housing_prefixes` | No | `""` | Comma-separated folders of the housing feeds, one per feed, each holding one `YYYY.snappy.parquet` file per year: `s3://` or `s3a://` URIs, or local paths. A feed is named for its folder, less a leading `feed=`. Their rows become the [`housing/`](../reference/tables.md#housing) query table. Unset, there is no `housing/` table and nothing else changes; see [The housing feeds](#the-housing-feeds) |

Metadata files are always written when mode is `full` or `pyg_only`. Mode `enrichment_only` does not produce metadata files (no PyG graph is built in that mode).

### Picking the constituents CSV

An index membership is a point in time: tickers join and leave, so a run
rebuilding an older day needs that day's list rather than the current one. The
run therefore tries, in order:

| | Key |
|---|---|
| the day being processed | `<prefix>/year=YYYY/month=MM/DD.csv` |
| otherwise | `<prefix>/latest.csv` |

The two keys sit at different depths under the same prefix, and the run builds
both from it; a file name is never used as a folder. The setting can also name a
CSV under the prefix. `<prefix>/latest.csv` works the same as `<prefix>`. A
day's CSV, such as `<prefix>/year=2026/month=09/11.csv`, is tried first in place
of the day being processed, and `<prefix>/latest.csv` is still the fallback when
it does not exist. When no key exists, the run logs a warning naming the keys it
tried and carries on without the CSV.

The day comes from `--source_paths` — the `year=`/`month=`/`day=` partition
they are opened under, so the reference data and the data it describes are the
same day by construction rather than by the caller remembering. Paths that name
no day, and paths that disagree on one, both read `latest.csv`; so does a day
whose CSV has not been published. A CSV that is *present but malformed* is not
routed around — reading a different day's membership because one file is broken
would hide the defect.

`--source_data_day` overrides the derivation, and is checked against the paths
so it cannot quietly relabel one day's data as another's. It is the same day the
[query tables](../reference/tables.md) are partitioned under, which is why a run
whose paths name no day writes none: there is no partition to write them to, and
the day the job happens to execute on is not the day its data describes.

### The stock split feed

The split feed is not a source path. It is one Parquet file per month, and a run
reads the file for its day's month on the driver:

```
<prefix>/year=YYYY/MM.snappy.parquet
```

The feed rewrites that file just after midnight Eastern on each weekday it runs,
with the month so far, so by the time a nightly run reads it the file can hold
the next day's splits too. The run keeps only the rows dated its own day, and
writes them to [`splits/`](../reference/tables.md#splits) even when there are
none: an empty `splits/` partition means the feed listed no splits that day.

Missing split data never stops a run. In each of these cases the run logs why,
writes no `splits/` partition for the day, and builds every other table and the
`.pt` as usual:

| Case | Logged as |
|---|---|
| no `--stock_splits_bucket` | INFO |
| no file for the day's month | WARNING, naming the file |
| a file last written before the day began, in Eastern time: the feed did not run that day | WARNING, with the file's write time |
| a file that cannot be read | WARNING, with the error |

The notebook passes the two flags to the seed leg from `PYG_SPLITS_BUCKET` and
`PYG_SPLITS_PREFIX`. `bin/daily_run.sh` does not list the feed with the sources,
so a day is never skipped for want of it.

### The company facts history

The SEC company facts history is not a source path either. It is one Parquet
file per year, holding every number the companies' filings reported, under the
year each was filed, and a run reads the file for its day's year on the driver:

```
<prefix>/YYYY.snappy.parquet
```

The run keeps the rows filed on its day, leaves out the ones upstream marks
`repeated` (a number a filing gave again, unchanged), and writes the rest to
[`companyfacts/`](../reference/tables.md#companyfacts) even when there are none:
an empty partition means nothing was filed that day. It keeps the history's
columns about the filing and leaves out upstream's record of its own fetch.

Upstream rewrites the file at 23:15 Eastern, Monday to Saturday, adding what was
filed that day, and leaves it as it is on a day nothing new was filed. So the
file's write time says nothing about which days it holds, and rows are picked by
`filed` alone. A scheduled run starts at 1 AM Eastern, after that write. A run
started by hand before 23:15 on the day it builds would find none of that day's
filings, and publish the day empty.

Missing company facts never stop a run. In each of these cases the run logs why,
writes no `companyfacts/` partition for the day, and builds every other table and
the `.pt` as usual:

| Case | Logged as |
|---|---|
| no `--companyfacts_history_bucket` | INFO |
| no file for the day's year | WARNING, naming the file |
| a file that cannot be read, or lacks a column the table keeps | WARNING, with the error |

The notebook passes the two flags to the seed leg from
`PYG_COMPANYFACTS_HISTORY_BUCKET` and `PYG_COMPANYFACTS_HISTORY_PREFIX`, and
`bin/daily_run.sh` does not list the history with the sources.

### The minute quote feed

The one-minute quote feed is not a source path either. Upstream polls the index
constituents' quotes once a minute through the trading day and writes each poll
as one Parquet file in the day's folder, 391 on a full day, named for the minute
the poll was due in UTC, with dashes for the colons. A run reads every `.parquet`
file directly in its day's folder on the driver:

```
<prefix>/year=YYYY/month=MM/day=DD/YYYY-MM-DDTHH-MM-SSZ.snappy.parquet
```

The folders are dated in UTC, and the trading day falls inside one UTC date all
year, so the run reads the folder of the day it builds. It writes the rows to
[`minute_quotes/`](../reference/tables.md#minute_quotes), one row per stock per
minute, with each row's minute taken from its file's name, the feed's
epoch-millisecond times turned into UTC times, and its raw JSON left out.

Missing minute quotes never stop a run. In each of these cases the run logs why,
writes no `minute_quotes/` partition for the day, and builds every other table
and the `.pt` as usual:

| Case | Logged as |
|---|---|
| no `--minute_quotes_bucket` | INFO |
| no files in the day's folder | WARNING, naming the folder |
| a folder that cannot be listed | WARNING, with the error |
| no file in the folder that can be read | WARNING, naming the first file and its error |

A file that cannot be read, lacks a column the table keeps, or is not named for a
minute costs only its own rows: the run leaves it out, logs how many it left out
and the first one's error, and keeps the rest of the day. A stock that appears
twice in one minute is kept once, the first time it is read, and the run logs
how many it dropped.

The notebook passes the two flags to the seed leg from `PYG_MINUTE_QUOTES_BUCKET`
and `PYG_MINUTE_QUOTES_PREFIX`, and `bin/daily_run.sh` does not list the feed
with the sources, so a day is never skipped for want of it.

### The housing feeds

The twelve housing feeds are not source paths either. Each is a folder of one
Parquet file per year, and `--housing_prefixes` names the folders, one per feed:

```
<folder>/YYYY.snappy.parquet
```

A feed is named for its folder, less a leading `feed=`, so
`<prefix>/feed=home_value/` is `home_value`. For each feed the run lists the
folder on the driver and reads the newest file not after the day's year, next
year's file when there is one, and last year's from January to March;
[Housing market feeds](../reference/sources.md#housing-market-feeds) says why. It
logs which files each feed read:

```
  housing: home_value_forecast reads 2026.snappy.parquet, 2027.snappy.parquet
```

It writes the rows of every feed it read to
[`housing/`](../reference/tables.md#housing), with each ZIP code as five-digit
text, each name upstream left empty as null, and a figure upstream stored twice
only once, as it was first stored. Each file is downloaded whole: on
2026-12-06 a December day's files came to 0.22 GB, and gave 2,869,869 rows.

Missing housing feeds never stop a run. With no `--housing_prefixes`, the run
logs that at INFO and writes no `housing/` partition. Each of these costs one
feed: the run leaves it out and writes the table from the rest.

- a folder with no file for the day's year or before
- a folder that cannot be listed
- a file that cannot be read, or has no `zip_code`, `period_end` or `value`
  column
- a second folder with the name of a feed already read

The run logs one WARNING for them, counting the feeds it left out and naming the
first, with why. When no feed is left, it logs a second WARNING and writes no
`housing/` partition. Every other table and the `.pt` build as usual either way.
A row with no ZIP code, no period end or no number is skipped, and the run logs
how many at WARNING. A figure stored twice is kept once, and the run logs how
many it dropped at INFO.

The notebook passes the flag to the seed leg from `PYG_HOUSING_PREFIXES`, and
`bin/daily_run.sh` does not list the feeds with the sources, so a day is never
skipped for want of them. For a scheduled run to read them, set
`PYG_HOUSING_PREFIXES` in its `env.sh` to the twelve folders, as
[`bin/profiles/run-env.example.sh`](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/blob/master/bin/profiles/run-env.example.sh)
shows. They do not go in `PYG_YEARLY_SOURCE_PREFIXES`, which is for sources: no
registered source claims a housing folder, so the job would reject it before it
starts.

Jobs are launched with `bin/submit_spark_job.sh`, which packages the code
and submits to the Spark standalone master with the RAPIDS Accelerator
enabled. Set `SPARK_MASTER_URL` (and optionally `RAPIDS_JAR`); see the
launcher header for all environment variables.

**Example — full pipeline (local source, local + S3 archive):**

```bash
SPARK_MASTER_URL=spark://<host>:7077 \
  bin/submit_spark_job.sh \
    --mode full \
    --source_paths /data/rdf/source=bls/2024-12/ \
    --local_work_dir /data \
    --s3_archive_bucket my-archive \
    --s3_pyg_key pyg/year=2024/month=12/hetero_data.pt \
    --enable_ontology_mapping true \
    --time_period 2024-12 \
    --parquet_partitions 200 \
    --pyg_config '{"feature_config": {"normalize": true, "vector_dim": 1024}, "edge_feature_config": {"enabled": true, "edge_vector_dim": 32}}'
```

Outputs (local; and mirrored to `s3://my-archive/...` because an archive
bucket was given):
```
/data/enriched/year=2024/month=12/triples/            # interim, local only
/data/pyg/year=2024/month=12/hetero_data.pt
/data/pyg/year=2024/month=12/metadata/graph_schema.json
/data/pyg/year=2024/month=12/metadata/feature_spec.json
/data/pyg/year=2024/month=12/metadata/normalization.json
/data/pyg/year=2024/month=12/metadata/encoding_config.json
/data/pyg/year=2024/month=12/metadata/ontology_schema.json
/data/pyg/year=2024/month=12/metadata/slot_mapping.json
```

**Example — reduced-dimension experiment from existing enriched Parquet:**

```bash
SPARK_MASTER_URL=spark://<host>:7077 \
  bin/submit_spark_job.sh \
    --mode pyg_only \
    --local_work_dir /data \
    --pyg_filename hetero_data_512d.pt \
    --time_period 2024-12 \
    --pyg_config '{"feature_config": {"vector_dim": 512, "normalize": true}, "edge_feature_config": {"edge_vector_dim": 16}}'
```

Outputs:
```
/data/pyg/year=2024/month=12/hetero_data_512d.pt
/data/pyg/year=2024/month=12/hetero_data_512d_metadata/graph_schema.json
/data/pyg/year=2024/month=12/hetero_data_512d_metadata/feature_spec.json
... (remaining four files)
```

**Example — additional edge feature categories:**

```bash
SPARK_MASTER_URL=spark://<host>:7077 \
  bin/submit_spark_job.sh \
    --mode pyg_only \
    --local_work_dir /data \
    --pyg_filename hetero_data_full_edge_features.pt \
    --time_period 2024-12 \
    --pyg_config '{"edge_feature_config": {"enabled_categories": ["temporal", "option_stock", "escalation", "correlation", "causal"]}}'
```

**Example — edge features disabled:**

```bash
SPARK_MASTER_URL=spark://<host>:7077 \
  bin/submit_spark_job.sh \
    --mode pyg_only \
    --local_work_dir /data \
    --pyg_filename hetero_data_no_edge_features.pt \
    --time_period 2024-12 \
    --pyg_config '{"edge_feature_config": {"enabled": false}}'
```

The default build already holds this graph: it is the same graph with `edge_attr`
ignored (see [Published Runs](../reference/outputs.md#published-runs)). Turn edge
features off only to skip the edge-feature step when nothing will read them.

**Turtle Parquet source (SEC filings), reading from S3 via s3a://:**

```bash
SPARK_MASTER_URL=spark://<host>:7077 \
  bin/submit_spark_job.sh \
    --mode enrichment_only \
    --source_paths s3a://my-data-lake/raw/sec/filings/2024-12/ \
    --local_work_dir /data \
    --source_format turtle_parquet \
    --turtle_column triples \
    --time_period 2024-12 \
    --parquet_partitions 200
```

If your Parquet column is named something other than `triples`, nothing needs to be
said: with `--turtle_column` unset the loader resolves the name against
`TURTLE_COLUMN_CANDIDATES` for each source path independently, so
`triples` and `rdf_turtle` sources can be submitted together and enrich into a single
graph. A source whose column has a third name lists it in its spec's `turtle_columns`.
Pass `--turtle_column rdf_turtle` only to force one name across every source — useful
when a schema carries both columns and only one of them is meant.

Source Parquet written by pandas/pyarrow commonly carries **nanosecond** timestamps,
which Spark's Parquet reader rejects outright (`Illegal Parquet type: INT64
(TIMESTAMP(NANOS,true))`) during schema conversion — before a single triple is read, and
regardless of the fact that this pipeline goes on to select nothing but the Turtle
column. [`bin/submit_spark_job.sh`](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/blob/master/bin/submit_spark_job.sh) therefore sets
`spark.sql.legacy.parquet.nanosAsLong=true` by default; set `PARQUET_NANOS_AS_LONG=false`
to restore Spark's behavior.

**Full pipeline from a Turtle Parquet source:**

```bash
SPARK_MASTER_URL=spark://<host>:7077 \
  bin/submit_spark_job.sh \
    --mode full \
    --source_paths s3a://my-data-lake/raw/sec/filings/2024-12/ \
    --local_work_dir /data \
    --source_format turtle_parquet \
    --turtle_column triples \
    --time_period 2024-12 \
    --parquet_partitions 200 \
    --pyg_config '{"feature_config": {"normalize": true, "vector_dim": 1024}}'
```

### Node types kept out of the `.pt`

`exclude_node_types` names node types to leave out of the graph. Every node of a
named type is dropped before the graph is built, and so is every edge that
touches one. `notebook/multi_experiment.ipynb` reads the list from the run's
`env.sh`, comma-separated, and puts it on every assembly leg:

```bash
export PYG_EXCLUDE_NODE_TYPES=cap_Area,cap_Geocode,cap_Info,weather_WeatherAlert,filings_XbrlFact,filings_XbrlDimension,sec_codes_XbrlConcept,fed_rates_PrimeRateObservation,fed_rates_ConsumerCreditRateObservation,fed_rates_AccountGroup,fdic_rates_NationalRateObservation,nmdb_RateObservation,nmdb_Market,nmdb_LoanType,nmdb_LoanPurpose,apor_FixedRateObservation,apor_AdjustableRateObservation,apor_InputSurvey,ncua_rates_RateObservation,ncua_rates_InstitutionType,rates_common_Month,rates_common_Day,rates_common_Quarter,rates_common_Product
```

It narrows the `.pt` and nothing else. The
[query tables](../reference/tables.md) are written by the seed leg, before any of
this applies, so they cover every source the run read whatever the setting says.
Naming the types to *drop*, rather than the ones to keep with `node_types`, is
what lets a type first seen today still reach the graph; an allowlist would
freeze the set and drop it without a word.

A build records what it was asked to drop as
`build_metadata.excluded_node_types`, and which sources actually landed as
[`build_metadata.sources_in_graph`](../reference/outputs.md#what-the-graph-is-made-of).
A named type that matched nothing in the data looks the same as one that matched.

**The daily run excludes NOAA's four node types** — every node type NOAA has — so
the published `.pt` holds no weather while `sources` still names it. The reason
is the one-day window: a `.pt` covers one day, alerts share no nodes between
days, and on 2026-09-09 those four types were 4,711 nodes (0.05% of the graph)
across 9 edge types, only two of which leave NOAA. What an alert is about is free
text, which the `.pt` does not carry; the query tables keep all of it and answer
the [weather questions](../reference/questions.md#weather-against-regional-economics)
there. A graph accumulating days would give alerts recurrence through region and
event type, so the decision is worth measuring again if that window changes.

**It also excludes the SEC filings' XBRL facts**, `filings_XbrlFact` and
`filings_XbrlDimension`. The `.pt` takes a company's numbers from the
[SEC company facts snapshot](../reference/sources.md#sec-company-facts) instead,
which has every company's latest numbers every day, one property per concept and
period length. The XBRL facts put every number on one predicate, and reach a
`.pt` only on the day the company files. It leaves out the concepts they measure
as well, `sec_codes_XbrlConcept`: only the facts link to them, so without the
facts they would sit in the `.pt` with no edge. Everything else from the filings
feed stays in the `.pt`: filings, issuers, 8-K items, insider transactions and
acceptance times. The query tables keep the XBRL facts and their concepts too.

**It also excludes the interest rates**, all 17 of their node types, so the
[rate feeds](../reference/sources.md#interest-rates) are in the query tables
only. The node vector has room for 192 classes, and the `.pt` for 2026-12-04
used 182, so without the list the build would stop at its class check. Widening
the class list moves every class to a new position, and the models trained on
the `.pt` would have to start over. A left-out type takes no room in the list,
because only the kept nodes' types get a place, and its values stay out of the
normalization.

### Option rows store only the positions that vary

`market_quotes_OptionSnapshot`'s `x` stores 173 of its 1024 positions; the other 851
hold the same thing on every option row and are recorded once in
[`feature_spec.json`](../reference/outputs.md#trimmed-node-types). This is on by
default. `feature_config.trim_node_features` turns it off, and
`notebook/multi_experiment.ipynb` puts that switch on every assembly leg from the
run's `env.sh`:

```bash
export PYG_TRIM_NODE_FEATURES=false
```

Unset means on, and so does any value but `false`, `0` or `no`. Off builds every
node type at all 1024 positions, as before, which is how one day is built both
ways to compare them. The two builds have different `contract_digest`s, so a model
made for one layout cannot load the other without noticing.

The list applies only to the layout it was measured on, 1024 wide with
`class_identity_dim` 192, which is what every leg of the notebook builds. A build on
another layout keeps every position and logs a warning saying so. The file keeps
its name, `hetero_data_1024d.pt`, because the layout is still 1024 positions.

Each build checks that the dropped positions held their values and logs the
result beside the option type's chunked collection. A position that did not hold
its value is a warning, not a failure, and is recorded in `feature_spec.json`; see
[the check](../reference/outputs.md#trimmed-node-types).

### Naming the dataset

`--dataset` names the combination of sources a run is built from. The notebook
passes it on every leg from the run's `env.sh`:

```bash
export PYG_PUBLISH_DATASET=all-sources
```

[`bin/publish_run.py`](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/blob/master/bin/publish_run.py)
reads the same variable at publish time and refuses a run whose recorded dataset
disagrees with it, so one name set once serves both. Set before the run, the job
records it and the publish agrees. Set only before the publish, `index.json`
names the dataset while every `graph_schema.json` beside it records `""`, and two
files from one run disagree about what the run is.

A run with no day records `""` the same way. When its source paths name no
single day and it is given no `--source_data_day`, `dataset.json` and every
`graph_schema.json` it builds record `day` as `""`. Nothing fills in the day the
run happened to execute on.

## Reading sources from local disk

The Turtle parse is a Python UDF running rdflib, so RAPIDS cannot place it on a
GPU — but Spark applies one resource profile to the whole SQL job, and that
profile reserves a quarter GPU per task. With one GPU per executor and two
executors, the parse was pinned at **8 concurrent tasks on a cluster advertising
144 slots**.

Read that 144 as slots, not hardware. It is `SPARK_WORKER_CORES` summed over the
workers, and that setting is a declaration rather than a count — the cluster these
measurements come from declares 72 per node against 20 physical cores, so most of
the headroom the cap appeared to waste was never there. Loosening the reservation
is still the lever, but how far is a measurement. The same day, parsed at three slot
counts: 8 slots took 4,299.7s; 64 slots (`GPU_PER_TASK=0.03125`, one GPU per
executor) took 1,408.3s; and `GPU_PER_TASK=0`, which declares no GPU requirement at
all so the slot count falls back to the advertised 144, parsed in 1,570.9s and then
exhausted host RAM and lost the run — slower than 64 slots despite more than twice
as many, because the extra ones are oversubscription against cores that are already
outnumbered. Shrinking `RAPIDS_BATCH_SIZE_BYTES` to `256m` let those 144 slots
survive, at 4,833.8s — slower than the 8 they replaced, because batch size and slot
count trade against one fixed host-RAM budget. Take the most slots that still fit at
the default batch.

Dropping the reservation also takes the phase from 8 to 144 concurrent
object-storage readers, and on a deployment whose workers reach the bucket over a
site uplink rather than an in-region link, that is enough to take the network down.
Measured twice on a two-node cluster: within 60 seconds the gateway's flow table
went from ~330 to ~1,900 tracked connections and both nodes lost their default route
within a second of each other, mid-parse.

The count of *established* connections was not the problem — it stayed flat at
around 155. **Churn** was. Reads slower than `fs.s3a.connection.timeout` are
aborted and redialled, so the more congested the link becomes, the faster new
connections are created.

`--input_mode local` removes the uplink from the job's critical path. Mirror the
source prefixes to every worker once, then run the parse against local disk:

```bash
# once per cluster: the mirror is written by the account that runs the staging
# script and read by the account the executors run as, which is usually not the
# same one
sudo install -d -o "$(id -un)" -g "$(id -gn)" -m 755 /srv/pyg-source   # on every worker

# once per dataset; incremental afterwards
bin/stage_sources.sh \
  --dest /srv/pyg-source \
  --nodes worker-a,worker-b \
  --source s3a://my-data-lake/raw/source=sec/feed=filings/2024-12/

# then submit as usual, naming the same s3a:// URIs
SPARK_MASTER_URL=spark://<host>:7077 \
PYG_INPUT_MODE=local PYG_LOCAL_SOURCE_ROOT=/srv/pyg-source \
PYG_STAGE_NODES=worker-a,worker-b \
  bin/submit_spark_job.sh \
    --mode full \
    --source_paths s3a://my-data-lake/raw/source=sec/feed=filings/2024-12/ \
    --local_work_dir /data \
    --source_format turtle_parquet \
    --time_period 2024-12
```

With `PYG_INPUT_MODE=local` the launcher stages before it submits and appends
`--input_mode local --local_source_root ...` for you, so the mode is stated once.
`PYG_STAGE_ENABLED=false` skips the sync and reads a mirror staged earlier.

Points worth knowing:

- **The job keeps naming the `s3a://` URIs.** `bin/stage_sources.sh` and
  `build_graph.py` derive the same local path from them
  (`<root>/<bucket>/<key>`), so both modes read the same layout and report the
  same per-source statistics. Switching modes does not change the graph.
- **Every worker needs its own copy at the same path.** No shared filesystem is
  wanted here — one shared device would serialize reads that are otherwise
  parallel per node. Spark lists the input on the driver and each task then opens
  the path on whichever node it landed on, so divergent copies do not fail loudly;
  they build a graph from a mixture. The staging script compares a content digest
  across nodes and refuses to report success if they differ.
- **The staging step is not a Spark job.** A distributed copy is the same failure
  with a different label. It transfers one node at a time with a bounded number of
  connections (`--concurrency`, default 4, hard-capped at 16), and watches
  round-trip time to the default gateway — three consecutive samples above
  `--rtt-limit-ms` and it kills the transfer. `aws s3 sync` is incremental, so a
  retry resumes.
- **Re-running downloads nothing.** `aws s3 sync` is incremental on its own, but
  the script skips even the per-object comparison: the preflight `LIST` already
  knows the prefix's object count and total size, so one local walk per node
  decides whether there is anything to fetch. Ten runs against the same day cost
  one transfer and nine listings — measured at 4.5s cold and 0.49s warm on an
  89-object prefix. Immutable snapshots are the assumption; pass `--force` for a
  prefix that gets rewritten in place.
- **A local store keeps each day's files, so a day can be staged again without S3.**
  `--store <folder> --day YYYY-MM-DD` reads the day from a folder on a local drive
  before going to S3, and `--save` fills it. Each day has its own folder,
  `<store>/day=YYYY-MM-DD/`, laid out like the mirror, with a `_sources.json` that lists
  each source's file count and total size and is written after the files
  ([The source store](../reference/layout.md#the-source-store)). A source the list names,
  whose files still match it, is copied to every node: the host running the script
  copies it itself, and the other nodes copy it from that host over ssh. S3 is not asked
  at all. With `--save`, a source that host downloads is saved once it has it, and the
  other nodes copy it from there, so a new day is downloaded once instead of once per
  node. A day staged again later gets the files it got the first time: the yearly BLS
  files are overwritten with each release, so a day rebuilt from S3 a week later would
  read releases that came out after it. `--no-store` ignores the store, for a day
  upstream fixed after it was saved, and with `--save` the fresh download replaces the
  saved copy. With no `--day`, or no store folder (a drive that is not mounted), staging
  prints a note, downloads from S3 and saves nothing. `PYG_SOURCE_STORE_ROOT`,
  `PYG_SOURCE_STORE_SAVE=true` and `PYG_SOURCE_STORE_SKIP=true` stand in for the three
  flags.
- **`s3` stays the default.** Nothing changes for a deployment that has not staged,
  and reading object storage directly remains correct where compute sits beside
  the bucket.

`notebook/multi_experiment.ipynb` needs no change: it submits through
`bin/submit_spark_job.sh` with the inherited environment, so exporting
`PYG_INPUT_MODE` and `PYG_LOCAL_SOURCE_ROOT` before starting Jupyter is enough.
The seed leg stages and reads locally; the `pyg_only` experiment legs pass no
`--source_paths`, so they skip staging and read the enriched Parquet as before.

## Cluster prerequisites for GPU runs

Five cluster-side settings decide whether this job runs at all — or whether it
merely *appears* to. They share an unpleasant property: when any of them is wrong,
the job **hangs indefinitely with no error message** (or, for the fourth, silently
runs on one node; for the fifth, silently runs many times slower) rather than
failing, so they are worth checking before you conclude the job itself is slow.

**1. Workers must advertise their GPUs.** The RAPIDS configuration makes every
executor request a GPU (`spark.executor.resource.gpu.amount`). On a standalone
cluster the worker must independently declare that it *has* one, or the master
can never satisfy the request and the application waits forever without ever
scheduling a task:

```bash
# in $SPARK_HOME/conf/spark-env.sh on each worker
export SPARK_WORKER_OPTS="-Dspark.worker.resource.gpu.amount=1 \
  -Dspark.worker.resource.gpu.discoveryScript=$SPARK_HOME/examples/src/main/scripts/getGpusResources.sh"
```

**2. Buckets whose names contain dots need path-style S3A access.** With S3A's
default virtual-host addressing the request is sent to
`<bucket>.s3.<region>.amazonaws.com`. If the bucket name contains dots (for
example a bucket named after a domain), that hostname has more labels than the
`*.s3.<region>.amazonaws.com` wildcard certificate covers, and TLS fails with
`SSLPeerUnverifiedException` before any S3 call is made:

```
spark.hadoop.fs.s3a.path.style.access    true
```

Note that a working `aws s3 ls` proves nothing here: `boto3` and the AWS CLI
switch to path-style automatically for dotted buckets, while S3A does not.

**3. Cap the RAPIDS pool on GPUs whose memory is shared with the host.** RAPIDS
defaults to pooling essentially all available GPU memory, which is correct for a
discrete card with dedicated VRAM. On integrated or unified-memory GPUs, that
memory is the host's RAM — the default can reserve nearly all of it, starve the
OS and the JVM, and drive the machine into swap:

```
spark.rapids.memory.gpu.allocFraction    0.25
```

The pool has a second, harder bound. RAPIDS sizes it as
`(gpu.free - reserve) * allocFraction` but caps it at `gpu.total * maxAllocFraction`,
and refuses to start when the first exceeds the second — so **raising
`allocFraction` alone cannot grow the pool past the cap**. To genuinely want a
bigger pool, raise both.

Note the two fractions are taken against *different* quantities: `allocFraction`
scales free memory, the cap scales total. An `allocFraction` above
`maxAllocFraction` is therefore legal whenever enough memory is already in use —
which means the same configuration **starts on a busy GPU and fails on an idle
one**. `bin/submit_spark_job.sh` refuses to submit when
`RAPIDS_GPU_ALLOC_FRACTION` exceeds `RAPIDS_GPU_MAX_ALLOC_FRACTION`, because
RAPIDS' own rejection surfaces as an executor-plugin shutdown inside a py4j stack
trace — after the phase banner, before any progress line — which reads as a
startup hang rather than a bad setting.

**4. On a multi-homed node, bind Spark to the interface the cluster actually uses.**
If the nodes have more than one network — say a management LAN plus a dedicated
fabric — every Spark process advertises whichever non-loopback interface it finds
first unless told otherwise. Pointing the master at the fabric is not enough:
`SPARK_MASTER_HOST` only decides where the master *listens*, while the addresses
the driver, the executors and their block managers hand out to *each other* come
from `SPARK_LOCAL_IP`:

```bash
# in $SPARK_HOME/conf/spark-env.sh, per node — the node's OWN address on the fabric
export SPARK_LOCAL_IP=10.0.0.7
```

This one does not hang so much as **lie**. Executors on every node *except* the
driver's cannot reach the driver's advertised address, time out after 120s, exit 1,
and are relaunched forever; the executor that happens to be co-located with the
driver reaches it over loopback and quietly runs the entire job. The master reports
every worker healthy, the job succeeds, the tests pass — and the cluster is running
at the capacity of a single node. If those executors do survive long enough to
shuffle, peer block fetches hang instead, and the job stops making progress with no
error at all. Confirm the fix by checking that the master's worker list shows fabric
addresses, not LAN ones.

**5. Size the executors — Spark's default is 1 GB.** Nothing in this repository
or in a stock `spark-defaults.conf` sets `spark.executor.memory`, so without
`EXECUTOR_MEMORY` every executor takes Spark's 1 GB default no matter what the
workers advertise. This is the quietest failure of the five: the job does not
crash, it spills, and it succeeds while running many times slower than it should.
It stayed hidden because the cluster smoke test runs on committed fixtures
measured in kilobytes, where 1 GB is ample — real input is not, at 322.7M
triples for a single day across four sources.

```bash
EXECUTOR_MEMORY=64g bin/submit_spark_job.sh --mode full ...
```

The launcher's default is deliberately a low floor rather than a value sized to
any particular cluster, because Spark treats an executor-memory request larger
than a worker can offer as *unsatisfiable* and waits on it rather than failing —
the same hang class as prerequisite 1. Erring small costs speed; erring large
costs the whole run.

**6. Size the driver — there are two limits, and raising one does not raise the
other.** `--mode full` and `--mode pyg_only` finish on the driver: node features
arrive as one dense tensor per node type, edge features as one per edge type. Both
of these are driver-bound in a way the enrichment modes are not, and each runs into
a different limit.

- **`DRIVER_MEMORY`** is the heap the tensors live in. Node features cost
  `num_nodes × vector_dim × 4` bytes — on a four-source day (10.3M nodes at
  `vector_dim` 1024) that is 42.4 GiB before any Arrow buffer or Pandas copy, into
  a default of 4 GB.
- **`DRIVER_MAX_RESULT_SIZE`** is Spark's cap on what a *single* `collect` may
  return, defaulting to 1 GB. It is not raised by raising the heap, which is what
  makes it confusing in practice: a run given 32 GB of heap after an
  `OutOfMemoryError` fails again a step later on a limit nobody moved.

Edge-feature batches are sized against `DRIVER_MAX_RESULT_SIZE`, in bytes rather
than edge count, so leaving it unset also leaves that sizing with nothing to work
from. Both `bin/profiles/large-run.env` and `bin/profiles/pyg-assembly.env` set it.

```bash
DRIVER_MEMORY=64g DRIVER_MAX_RESULT_SIZE=8g \
  bin/submit_spark_job.sh --mode pyg_only ...
```

| Variable | Default | Applies to |
|---|---|---|
| `EXECUTOR_MEMORY` | `4g` | cluster masters only; local mode uses `DRIVER_MEMORY` |
| `EXECUTOR_CORES` | unset — each executor takes every core on its worker | cluster masters only |
| `DRIVER_MEMORY` | `4g` | all masters |
| `DRIVER_MAX_RESULT_SIZE` | unset — Spark caps a single `collect` at 1 GB | all masters; sizes the edge-feature batches |
| `RAPIDS_GPU_ALLOC_FRACTION` | `0.25` | pool as a fraction of **free** GPU memory |
| `RAPIDS_GPU_MAX_ALLOC_FRACTION` | `0.4` | hard cap as a fraction of **total** GPU memory |
| `RAPIDS_PINNED_POOL` | `2G` | host memory staged for host↔device transfer |
| `RAPIDS_GPU_MAP_IN_ARROW` | `false` | lets RAPIDS run `mapInArrow` on the GPU. Off on purpose: the Turtle parse deadlocks against its Python worker there, with no error and no lost executor. Set `true` only to reproduce that stall. |
| `NETWORK_TIMEOUT` | `120s` | how long the driver waits on a silent executor |
| `EXECUTOR_HEARTBEAT_INTERVAL` | `10s` | must stay well under `NETWORK_TIMEOUT` |

**Verify GPU execution; don't assume it.** A `count()` on Parquet can be answered
from file metadata without touching the GPU. Set `spark.rapids.sql.explain=ALL`,
or confirm that `Gpu*` operators (e.g. `GpuFileSourceScanExec`) appear in the
physical plan.

## How long a run takes

One day of all four sources through `notebook/multi_experiment.ipynb`, on the two-node
GPU cluster, reading the staged local mirror with the notebook's default profiles:

| Step | Time | Measured on |
|---|---|---|
| Seed leg: load, parse, enrich, save the enriched triples | 65.9 min | run 20260910T214553Z |
| Query tables, written inside the seed leg | 10.5 min | the same day's enriched triples, as a standalone job (2026-09-13) |
| Assembly leg: `baseline_1024d` | 59.2 min | run 20260910T214553Z |

Together that is about 2 hours 16 minutes of Spark jobs, and about 2 hours 20 minutes
from launch to the finished report, since the notebook's own start-up and reporting cells
add a few minutes. It is a sum of separate measurements rather than one timed run, so
treat it as a guide: leg times move with the day's data, and on run 20260908T202009Z the
same two legs took 62.0 and 61.1 minutes.

A finished run records its real times. The notebook prints each submission's minutes as
it ends, and `bin/run_cluster_notebook.sh` lists them per submission in the run
directory's `outcome.txt`.

## Scheduled runs

[`bin/daily_run.sh`](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/blob/master/bin/daily_run.sh)
runs one day end to end, and
[`bin/schedule_run.sh`](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/blob/master/bin/schedule_run.sh)
installs a systemd user timer that starts it. The schedule is configuration in a
directory of its own; none of it is in the code.

A day, in order: refuse a checkout with uncommitted changes, check that every source for
the day is there, wait for an idle cluster, stage the sources (from the store first,
when one is set), bring free memory up on every node, run
`bin/run_cluster_notebook.sh --data-date` (which waits out a stall; see
[When the job stalls](#when-the-job-stalls)), publish with `bin/publish_run.py`, copy the
day into the local archive when one is set, trim the store when one is set, and only
after that publish (and that archive) went through, prune. The launcher and the publish
step are the ones in [Testing](testing.md#driving-a-real-cluster-run).

**The day's tables go up while the graph is built.** Once the leg that writes the
[query tables](../reference/tables.md) has finished, its job manifest records
`tables_started` and `tables_finished`, and the schedule sends the tables with
`bin/publish_run.py --upload-tables` while the launcher carries on. It looks for that
manifest every `PYG_SCHEDULE_RETRY_SECONDS`. The day 2026-10-22's tables were finished
at 07:19 UTC the next morning and went up at 09:41, after the build; now they go up the
next time the schedule looks. If that publish fails, the publish after the run sends them. If the
build fails after they went up, the night still fails and the run stays, but the day's
tables stay published. A day is published once, so a second run of that day publishes
its `.pt` and skips the tables, and the log says so. For about two hours each night the
newest day of tables is a day ahead of the newest `.pt`.

### Setting one up

A schedule directory holds an untracked `env.sh`, the same contract as a run
directory's
([`bin/profiles/run-env.example.sh`](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/blob/master/bin/profiles/run-env.example.sh)),
written so that one file serves every day:

- **Paths come from the run and the day.** The launcher exports `RUN_ID`, `PYG_RUN_DIR`,
  `PYG_DATA_YEAR`, `PYG_DATA_MONTH` and `PYG_DATA_DAY` before it reads `env.sh`, so the
  source paths, the work directory, the event log and the stall captures are built from
  them instead of naming one run.
- **Yearly files go in `PYG_YEARLY_SOURCE_PREFIXES`.** A feed with one file per year can
  stay on last year's well into the new one, so a run reads the newest year that is not
  after the data day's, and logs which. The seven
  [rate feeds](../reference/sources.md#interest-rates) go here, each under `raw/`:
  `source=fed/feed=prime_rate/`, `source=fed/feed=consumer_credit_terms/`,
  `source=fdic/feed=national_rates/`, `source=fhfa/feed=nmdb_rate/`,
  `source=cfpb/feed=apor_fixed/`, `source=cfpb/feed=apor_adjustable/` and
  `source=ncua/feed=rates/`. Each has a file for 2025 or 2026, so none of them skips a
  day: a 2026 day reads FHFA's and NCUA's 2025 files. A checkout from before the rates
  were registered rejects these paths, because no source it knows claims them, so add
  them only once the schedule's checkout registers `rates`. Add the 17 rate types to
  `PYG_EXCLUDE_NODE_TYPES` with them, or the build stops at its class check.
- **The housing feeds go in `PYG_HOUSING_PREFIXES`**, not with the yearly files. They
  are not a source, and the job picks each feed's files itself; see
  [The housing feeds](#the-housing-feeds).
- **Daily snapshots go in `PYG_LATEST_SOURCE_PREFIXES`.** A prefix holding one
  `year=YYYY/month=MM/DD.*` file per day, such as the SEC company facts snapshot
  (`raw/source=sec/feed=companyfacts_snapshot/`), is read at the newest day **before**
  the data day and at most `PYG_LATEST_SOURCE_LOOKBACK_DAYS` (default `7`, at least
  `1`) before it, and the run logs which. A day's own snapshot is written that evening,
  after its market closed, so it holds numbers filed after the day's last quote; read
  from the day before, a number filed on the data day first reaches the next day's
  run. A snapshot carries every company's latest numbers forward, so a day whose
  snapshot is late builds from an earlier one. Only when none falls in the look-back is
  the day skipped, as a missing `PYG_SOURCE_PATHS` object skips it, so a day before
  2026-10-05, the day after the first snapshot, skips. The snapshot puts a second day in
  the paths, so the schedule writes the data day into the run's `env.sh` as
  `PYG_PUBLISH_DATA_DAY`. The notebook passes it to the job as `--source_data_day`, the
  job records it in `dataset.json`, and the publish reads it from there.
- **Day files published only on federal workdays go in `PYG_HOLIDAY_OPTIONAL_SOURCE_PATHS`.**
  The SEC filings day file is one: EDGAR takes no filings on a federal holiday, and
  upstream writes no file for a day without filings, but the market can still trade, as
  on Columbus Day and Veterans Day. These are written like `PYG_SOURCE_PATHS` and
  required like them, except on a federal holiday, when a missing one is left out, the
  day builds from the rest, and `daily.log` says so:
  `left out: <path>: 2026-10-12 is Columbus Day, a federal holiday`. The calendar is
  [`bin/federal_holidays.py`](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/blob/master/bin/federal_holidays.py):
  the holidays of 5 U.S.C. 6103(a), one on a Saturday observed on the Friday before and
  one on a Sunday on the Monday after. A Saturday New Year's Day therefore makes the
  Friday before it, Dec 31, a holiday, and the market trades that day. One-off closings,
  such as by executive order, go in `PYG_EXTRA_CLOSED_DAYS`, comma separated and
  written `YYYY-MM-DD`. A market holiday still skips, because its quotes are missing.
- **The schedule block.** `PYG_SCHEDULE_ONCALENDAR`, `PYG_SCHEDULE_UNIT`,
  `PYG_SCHEDULE_DATA_LAG_DAYS` and `PYG_SCHEDULE_RETAIN_RUNS`, and `PYG_PUBLISH_ROOT` with
  its companions: a schedule publishes, and its prune depends on that.
- **An archive, for more days than the work disk keeps.** The work disk holds only the
  newest `PYG_SCHEDULE_RETAIN_RUNS` runs, and the published copies can't be read back
  with the cluster's identity and expire after 21 days. Set `PYG_SCHEDULE_ARCHIVE_ROOT` to
  a folder on a local drive, and after its publish each day is also copied there as real
  files, by `bin/publish_run.py --archive`: the graphs with their node index and
  metadata, and the day's query tables, but not the enriched triples (see
  [The local archive](../reference/layout.md#the-local-archive)). The archive keeps the
  newest `PYG_SCHEDULE_ARCHIVE_DAYS` data days, `100` unless set, and that number must be
  more than `PYG_SCHEDULE_RETAIN_RUNS`. A missing or unmounted drive fails the night
  after its publish: the run stays and nothing is pruned. Unset, nothing changes; unset
  later, nothing more is copied or trimmed, and the drive keeps what it already holds.
- **A store of each day's source files, for staging a day again without S3.** Set
  `PYG_SOURCE_STORE_ROOT` to a folder on a local drive, and `PYG_SOURCE_STORE_SAVE=true`.
  Staging then reads the day from `<root>/day=YYYY-MM-DD/` before S3 and saves what it
  downloads (see [Reading sources from local disk](#reading-sources-from-local-disk)), so
  a day built again later, such as a rebuild after a fix, reads the files its first
  build read. The store keeps the newest `PYG_SCHEDULE_SOURCE_STORE_DAYS` days, `250`
  unless set, about a year of trading days. A full October day is about 8.5 GB, so that
  is about 2.1 TB. An older day loses its `_sources.json` first, then its folder.
  `PYG_SOURCE_STORE_SKIP=true` downloads from S3 even for a day the store holds, for a day
  upstream fixed after it was saved. A missing or unmounted drive fails nothing: staging
  notes it, downloads from S3 and saves nothing. With a store set, the run's `env.sh`
  gets `PYG_STAGE_ENABLED=false`, because the job's own staging checks the copies
  against S3 rather than the store, and would download over a saved yearly file that S3
  has overwritten since. Unset, nothing changes. `--check` says how many of the day's
  sources the store holds. The files the job reads straight from S3 (the company facts
  history, the constituents CSV and the splits files) are not staged, so they are not
  stored.
- **A checkout of its own.** Each day builds from the checkout `PYG_REPO_ROOT` names, and
  the assembly leg packages it more than an hour into the run. Give the schedule a
  detached worktree that nothing else checks out, and move it forward on purpose. The
  worktree has no `.venv` or `dist/`; link both to the main checkout's.
- **A notebook runner of its own.** A day's run directory is new, so it has no
  `runner-venv`. Point `PYG_RUNNER_PYTHON` at a venv with `nbformat` and `nbclient`, and
  `PYG_NOTEBOOK_KERNEL` at a kernel that lives outside every run directory.

```bash
# from the main checkout
git worktree add --detach ~/pyg-daily/repo <commit>
ln -s "$PWD/.venv" ~/pyg-daily/repo/.venv
ln -s "$PWD/dist" ~/pyg-daily/repo/dist

python3 -m venv ~/pyg-daily/runner-venv
~/pyg-daily/runner-venv/bin/pip install nbformat nbclient ipykernel
~/pyg-daily/runner-venv/bin/python -m ipykernel install --user --name pyg-daily-runner

cd ~/pyg-daily/repo
bin/daily_run.sh --check --data-date <a recent day> ~/pyg-daily   # checks, runs nothing
bin/schedule_run.sh --dry-run ~/pyg-daily                         # prints the two units
bin/schedule_run.sh ~/pyg-daily            # turns on linger, installs, starts the timer
```

`--check` reads the settings, the checkout, the kernel and every source for the day, logs
what the day would read and how many of its sources the store holds, and stops.

A user's systemd timer fires only while that user has a login session, unless *linger* is
on for the user. `bin/schedule_run.sh` turns linger on (`loginctl enable-linger`) before it
writes anything, so a new machine ends up with a timer that fires with nobody logged in.
Where the system wants root for that, the script installs nothing and says to run
`sudo loginctl enable-linger <user>` first. A day can also be run by hand, the same way the timer
runs it, with `bin/daily_run.sh --data-date YYYY-MM-DD <schedule-dir>`.

### What a day leaves, and what it removes

- **Logs.** `<schedule-dir>/daily.log` has a line per step, and each day's run directory,
  `runs/<RUN_ID>/`, holds its copy of `env.sh` and everything the launcher and the
  publish step leave. Under the timer, `journalctl --user -u pyg-daily` has the same lines.
- **Exit codes.** `0` published (and archived); `1` the staging, the run, the publish or
  the archive failed, and the run stays, though tables that went up before that stay
  published; `2` refused before the run started; `3` skipped,
  because a source is not there — upstream is late, the market was shut, or a
  holiday-optional source is missing on a day that isn't a federal holiday. The unit counts `3` as success, so a
  late upstream write does not read as a failed unit.
- **Only what the schedule made is removed.** The newest `PYG_SCHEDULE_RETAIN_RUNS` runs
  are kept whole. An older run loses its work directory and its run directory together,
  once `bin/publish_run.py --published` finds it listed at the destination; a run that is
  not listed stays. With an archive set, its day must be in the archive too
  (`bin/publish_run.py --archived`); a run whose day is not, such as one from a night the
  drive was missing, stays until it is archived by hand with
  `bin/publish_run.py <run-dir> --archive <root>`. The archive itself drops its days past
  the newest `PYG_SCHEDULE_ARCHIVE_DAYS`, each day's marker first, then its tables and its
  run. The staged mirror is shared with runs started by hand, so the
  schedule keeps its own list of the copies its staging downloaded,
  `<schedule-dir>/mirror-downloads.tsv`, and removes only those, once no day it runs reads
  them. Runs started by hand, their work directories and whatever they staged are never
  touched, and are cleaned up by hand. The store, when one is set, drops its days past
  the newest `PYG_SCHEDULE_SOURCE_STORE_DAYS`, whichever staging saved them.

### When the job stalls

The [stall watchdog](testing.md#watching-a-long-run-for-a-stall) saves thread dumps when
a stage stops finishing tasks. When one of its captures lands, the launcher does one of
two things:

- **It stops waiting**, by default. It writes `99` to `run.done`, records the outcome so
  far and exits. The job is left running, so someone can look at it while it is stuck.
  This suits a run started by hand that someone is watching.
- **It keeps waiting**, with `PYG_STALL_KEEP_WAITING=true` in `env.sh`. It logs the
  capture and waits for the job to finish. Then it finishes as it does after any run:
  `run.done` gets the notebook's exit code, the outcome is recorded and the run's
  checkpoints are removed. The leg caps, `PYG_SEED_TIMEOUT` and `PYG_EXPERIMENT_TIMEOUT`,
  still end a leg that never recovers.

Either way, `run.log` and `outcome.txt` say when each stall was captured, and
`<run-dir>/stalls-captured` lists them, one line each.

Scheduled runs keep waiting: `bin/daily_run.sh` writes `PYG_STALL_KEEP_WAITING=true` into
each run's `env.sh`. A stall can clear on its own. When an executor freezes, Spark drops
it once its heartbeat times out, and the job carries on without it. In a rebuild of
2026-10-15, the watchdog captured a stall 55 minutes into the enrichment job, Spark
dropped the frozen executor 5 minutes later, and the job finished with both submissions
ok. Stopping at the capture would have cost the day, because the unit stops everything
still running when `bin/daily_run.sh` exits. A day whose run had a capture says so in
`daily.log`, whether or not it went on to publish:

```text
a stall was captured at 02:04:41 and the launcher waited for the job; see <run-dir>/stalls/stall-20261020T060439Z-stage5509
```

### Timing and cost

- **The timer fires on this host's clock.** A run missed while the host was down starts
  once it is back up, but only one: the day is worked out when the run starts, so run any
  days missed in between by hand, with `--data-date`.
- **Staging a new day downloads it once per node.** Where object-storage egress is billed,
  that download is what a day costs; a day already staged on a node is not fetched again.
  With a store set and `PYG_SOURCE_STORE_SAVE=true`, a new day is downloaded once, by the
  host that runs the schedule, and a day the store holds costs no download at all.
- **The hour matters less than it did.** The constituents CSV is read from the data day's
  dated copy first, so what time the run starts only matters when that copy is missing.

To stop a schedule, `systemctl --user disable --now pyg-daily.timer`, then remove the two
unit files from `~/.config/systemd/user/`.

## Sizing a large run

Every default above is a **floor**, chosen so that a run on unfamiliar hardware fails
safe rather than fast. A full-day, multi-source run needs more than the floor, and
[`bin/profiles/large-run.env`](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/blob/master/bin/profiles/large-run.env) carries that sizing. Source
it before the variables that identify your cluster:

```bash
. bin/profiles/large-run.env
. ~/my-cluster.env          # master URL, driver host, bucket paths — NOT tracked
bin/submit_spark_job.sh --mode full ...
```

The split is deliberate: the profile holds only *how big the job is*, so it names no
host, address, bucket, account or path and is safe to track. Anything identifying a
deployment stays in an untracked file sourced afterwards.

**Why the floors stay low even though a large run needs more.** The two GPU fractions
guard a *hardware* constraint, not a workload one — on a unified-memory GPU the pool is
host RAM (see prerequisite 3), so raising the default would reserve more of the host on
every run, including the kilobyte-fixture cluster smoke test. Workload size is the wrong
axis to set them on, which is why the profile opts in per run instead.

**The symptom that says the pool is too small.** Task slots per executor are
`min(cores/task.cpus, gpu/task.gpu)` — at the `GPU_PER_TASK` default of `0.125` that is
**8 tasks sharing one RMM pool regardless of core count**, so adding cores does not
relieve GPU pressure. Under-sizing shows up in the *executor* log (not the driver's) as:

```
[RMM] [error] [A][Stream 0][Upstream 220200960B][FAILURE maximum pool size exceeded]
```

Measured on a four-source day whose market source alone parses to 345M triples: 215,144
such lines from a single executor, rising hour over hour, until it stalled inside block
eviction for 173s and was evicted at the stock `120s` timeout. Because
`localCheckpoint` blocks have no replica, eviction destroyed the blocks that executor
held and the job aborted with `Checkpoint block rdd_N not found` after 2h35m. Raising
`NETWORK_TIMEOUT` buys tolerance for the stall; raising the fractions addresses the
cause. The profile does both.

Read executor-side logs at `$SPARK_HOME/work/<app-id>/<executor-id>/stderr` — the driver
log cannot distinguish a hung executor from a dead one, and the difference decides
whether more memory or a longer timeout is the fix.

**Where the loaded frame's partition count comes from.** The triples are unioned with the
datatype markers `literal_datatype_observations()` derives, and a union's partition count
is the *sum* of its children's. The marker frame ends in `distinct()`, which is a shuffle,
and a shuffle lands on `spark.sql.shuffle.partitions` — 200 by default — however few rows
survive it. That union used to happen inside each loader, so every source contributed its
file-scan partitions **plus 200**, for a frame whose row count is bounded by distinct
(predicate, datatype) pairs. Measured on five sources: 160 scan partitions and 1,000
marker partitions, and because the union is cached and read by every enrichment phase,
every stage that read it inherited all 1,160. Two changes closed that: the marker frame is
coalesced to one partition where it is built, and `load_source_triples` now derives the
markers from the cached parse and unions them once for the whole run rather than once per
source. What remains is the scan partitioning of the actual data.

**What that is worth — measure it, do not estimate it.** On a cluster run the coalesce took
the seed leg from 661,509 tasks to 151,808, and its wall clock from 174.5 to 168.2 minutes.
Almost all of the removed tasks were empty: they held a task slot for 3.3 ms each, 1,600s in
total, which is 2% of the run's slot time, against 430 ms for a task that does real work. An
earlier estimate of 60–80 minutes came from costing the empty tasks at the average across
*all* tasks — a blend of those two populations that overstates them by about 24x. Task
counts and task cost are separate measurements, and on this pipeline they differ by two
orders of magnitude. The reason to fix the partition count is that nothing bounds it: it
grows with every source added, and every enrichment stage reads the result.

**The same fork also cost a second parse, which was the expensive half.** Building the
markers from the *uncached* frame planned two independent legs per source, so the rdflib
UDF ran over every source twice — once for the triples, once for the markers — and the
`cache()` further down sat below the fork and never applied. Deriving them from the cached
parse instead took the load phase from 1,346.3s to 727.7s on identical input, and folded
two stages of 9.17 and 9.29 task-hours into one of 9.35.

That change moves the triple count slightly, and the move is correct. Markers now
deduplicate once per *source*, where they used to deduplicate once per *file path*, so a
source that ships ten files and declares the same (predicate, datatype) in each
contributes one marker row instead of ten. On a four-source day this is 9 rows out of
322.7M, all of them from the ten-file source, and `duplicates_within_source` falls by the
same 9. Distinct triples are unchanged, so no graph built either side of it differs.

The lesson generalizes past this one frame: a small `distinct()`, `groupBy` or join
*inside a branch you are about to union* costs the whole downstream pipeline that branch's
shuffle width, not just its own stage. Adaptive query execution hides it locally — AQE
coalesces the tiny exchange away — so it shows up only at cluster scale.

