# Metadata Files

Every PyG build produces seven JSON metadata files written alongside the `.pt` file (locally, and mirrored to S3 when an archive is configured). Six of them are schema-level: they enable downstream training and inference code to consistently use the `HeteroData` object without re-running the pipeline.

The seventh, [`checksums.json`](#checksumsjson), is written last and is not schema-level. It records the size and SHA-256 of the `.pt` and of the other six, so a consumer can tell the bytes it fetched are the bytes the job wrote — which matters here because the `.pt` is a pickle and loading one is running whatever is inside it.

## Output Location

Written under `--local_work_dir` (and mirrored under the S3 archive bucket/key when `--s3_archive_bucket` is set).

The period is written as Hive-style partition directories (`year=2024/month=12`) derived from `--time_period`. Everything a build produces stays under that one directory, so a period can be copied, archived or deleted as a unit:

```
<local_work_dir>/pyg/year=2024/month=12/
├── hetero_data.pt
├── metadata/
│   ├── graph_schema.json
│   ├── feature_spec.json
│   ├── normalization.json
│   ├── encoding_config.json
│   ├── ontology_schema.json
│   ├── slot_mapping.json
│   └── checksums.json
└── node_index/
    └── part-*.parquet
```

Spark's partition discovery reads `key=value` directory names into real columns, so the tabular artifacts read as partitioned tables across every period they hold — a filter on `year`/`month` becomes a PartitionFilter and unmatched periods are never opened:

```python
# enriched triples: the subtree is uniformly Parquet, so read it directly
spark.read.parquet(f"{work_dir}/enriched")
# columns: [subject, predicate, object, year, month]

# node_index: pass basePath, since the period directory also holds the
# .pt blob and the JSON metadata
spark.read.option("basePath", f"{work_dir}/pyg") \
     .parquet(f"{work_dir}/pyg/year=*/month=*/node_index")
# columns: [node_type, node_id, uri, year, month]
```

A `--time_period` that is not `YYYY-MM` is written as a single path segment instead, unpartitioned. There is no `day=` level: `--time_period` is monthly, so it would carry one value per month — path depth with no pruning benefit. The day a build's data was cut from is in its `graph_schema.json` instead, as [`build_metadata.day`](#which-date-is-which).

For experiment variants (non-default `--pyg_filename`), the metadata and node-index directories are named after the output file stem, so two variants in one period cannot overwrite each other:

```
<local_work_dir>/pyg/year=2024/month=12/
├── hetero_data_512d.pt
├── hetero_data_512d_metadata/
│   ├── graph_schema.json
│   └── ...
└── hetero_data_512d_node_index/
    └── part-*.parquet
```

The metadata and node-index directories are derived automatically from the `.pt` filename (`--pyg_filename`, and the S3 `--s3_pyg_key` when archiving) by `derive_metadata_prefix()` / `derive_node_index_prefix()` in `metadata_writer.py`. No additional configuration is required.

## The `latest` Alias — a Consumer-Facing Contract

The period layout above is addressable only by a reader who already knows which period is newest. A consumer fetching one fixed URL cannot list the storage to find out, and should not be able to. Every build therefore also writes `graph_schema.json` to a fixed segment that always names the most recent build:

```
<local_work_dir>/pyg/latest/metadata/graph_schema.json
```

This is the **stable key**. It is the same layout as a period path with `year=YYYY/month=MM` replaced by `latest`, so a consumer URL differs from a period URL by exactly one segment. Treat the following as the contract:

| property | guarantee |
|---|---|
| key | `<base>/pyg/latest/metadata/graph_schema.json` |
| content | byte-identical to that build's period-partitioned copy |
| freshness | overwritten by every build; always the most recent |
| variants | a non-default `--pyg_filename` aliases to `<base>/pyg/latest/{stem}_metadata/graph_schema.json`, so variants never collide |
| scope | **only** `graph_schema.json` — there is no `.pt`, no node index and no `checksums.json` under `latest/` |

Only the schema is aliased because it is the only artifact with an external reader. Copying all seven metadata files would advertise `latest/` as a complete build, which it is not.

One consequence to know about: a consumer pinned to the alias has nothing to verify its copy against. The record beside a build covers that build's period directory, and the alias is a copy of one file out of it. Verify against the period copy, or treat the alias as a pointer to which period to fetch rather than as the artifact itself.

`--s3_archive_bucket` mirrors the period copy using the same relative shape — `s3_pyg_key` defaults to `pyg/{period_partition}/{pyg_filename}` — so the archive and work-dir layouts already agree segment for segment. The alias is written to the work dir only; making it reachable to an external consumer (public-read, CORS, CDN) is a hosting concern outside this repository.

> **Edge case:** `--time_period latest` is a legal non-monthly label that renders to this same directory. The collision is benign — that period copy already *is* the newest build — and the alias write is skipped on the equality rather than duplicating it.

## Published Runs

A finished run can be copied to a separate prefix for consumers by [`bin/publish_run.py`](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/blob/master/bin/publish_run.py), after the run ends. [Publishing a finished run](../operations/testing.md#publishing-a-finished-run) covers running it. The job never writes this layout itself. One run is one folder, holding every variant the run built:

```
<prefix>/<dataset>/year=YYYY/month=MM/<run_id>/
├── index.json
├── 1024d/
│   ├── hetero_data_1024d.pt
│   ├── graph_schema.json
│   ├── ...
│   ├── checksums.json
│   └── node_index/
│       └── part-*.parquet
├── enriched/
│   ├── dataset.json
│   └── triples/
│       └── part-*.parquet
└── manifests/
    └── *.json
```

**One graph per run, with edge features.** There is no separate graph without edge
features: it is this one with `edge_attr` ignored. A model that does not pass
`edge_attr` to its layers already ignores it. To drop the tensors from a loaded graph:

```python
import torch

data = torch.load("1024d/hetero_data_1024d.pt", map_location="cpu",
                  weights_only=False, mmap=True)
for edge_type in data.edge_types:
    if "edge_attr" in data[edge_type]:
        del data[edge_type].edge_attr
```

The node features, the node index and the encoding digest match what a build with
`edge_feature_config.enabled: false` writes. Check the `.pt` against
[`checksums.json`](#checksumsjson) before loading it: `torch.load` with
`weights_only=False` runs whatever the pickle contains.

The published layout is the work directory with four changes:

1. the period moves above the run id and is dropped below it, so `enriched/year=YYYY/month=MM/triples/` becomes `enriched/triples/`
2. `hetero_data_<v>_metadata/*.json` becomes `<v>/*.json`
3. `hetero_data_<v>_node_index/` becomes `<v>/node_index/`
4. `hetero_data_<v>.pt` keeps its name, inside `<v>/`

`<dataset>` names the source set, from the job's `--dataset` or, when the job had none, `PYG_PUBLISH_DATASET`. `<run_id>` is the time the run started, in UTC. Left out: `pyg/latest/`, which means nothing inside a folder for one run, `checkpoints/`, and Hadoop's `.crc` files.

Unlike `--s3_archive_bucket`, which mirrors one build's `.pt`, metadata and manifest from inside the job in the work-directory shape, this copies a whole finished run: every variant, the node index, the enriched Parquet and the manifests.

**`index.json`** is written last, so a run folder without one is a publish that did not finish. It records `run_id`, `dataset`, `time_period`, `data_day` (the day the sources were cut from, which `month=` cannot show), `sources`, `source_of_run` (the run directory's name), `published`, each variant's folder, its `notebook_label` (the notebook's name for the leg that built it) and its `sources_in_graph`, and the files each variant folder holds. The run's `sources` is what it read; a variant's `sources_in_graph` is what reached that `.pt`, copied from its [`graph_schema.json`](#what-the-graph-is-made-of) — two variants of one run can differ, and a variant built before schema 1.4 has no key rather than a guessed one. A [schedule](../operations/running-a-job.md#scheduled-runs) publishes a run a day into the same `month=` folder, so `data_day` is what tells a month's runs apart.

**The query tables go somewhere else.** They are keyed by day rather than by
run, and they outlive it — see [Query tables](tables.md). `index.json` names
them and the root they went to, so a consumer holding a run can find them.

**`checksums.json` keeps the work directory's names.** Its paths are relative to the period directory, so inside a published variant folder `hetero_data_<v>_metadata/<name>` is `<v>/<name>`. Every entry resolves by its last path segment:

```python
import hashlib, json
from pathlib import Path

variant = Path("1024d")
record = json.loads((variant / "checksums.json").read_text())
for name, entry in record["artifacts"].items():
    body = (variant / name.rsplit("/", 1)[-1]).read_bytes()
    assert hashlib.sha256(body).hexdigest() == entry["sha256"], name
```

## File Descriptions

### `graph_schema.json`

Complete inventory of every node type and edge type in the graph. The entry point for any consumer of the graph.

**Schema version: `1.10`.** Every step since 1.1 has been additive: each field keeps the name and meaning it had, so the version says what is *there*.

| Version | What it changed |
|---|---|
| `1.10` | adds `build_metadata.build_finished_timestamp`, when the build finished: once its `.pt` was written. See [Which date is which](#which-date-is-which) |
| `1.9` | adds `build_metadata.market_coverage.stocks_without_company`, the stocks none of whose snapshots links to a company. See [What the graph is made of](#what-the-graph-is-made-of) |
| `1.8` | adds `build_metadata.market_coverage`, how complete the day's market data was: its snapshots, and the stocks, stocks with options and option rows in each. See [What the graph is made of](#what-the-graph-is-made-of) |
| `1.7` | adds each node type's `stored_dim`, how many columns its `x` has, and `build_metadata.node_feature_dim`, the layout's width. Since [#443](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/issues/443) one type's `x` is narrower than the layout |
| `1.6` | `build_metadata.sources` and `sources_in_graph` may name a feed beside its source: `sec-companyfacts` beside `sec`. See [What the graph is made of](#what-the-graph-is-made-of) |
| `1.5` | adds `build_metadata.day` — the day the graph's data was cut from, which is the [query tables](tables.md)' `day`. See [Which date is which](#which-date-is-which) |
| `1.4` | adds `build_metadata.sources_in_graph` and `build_metadata.excluded_node_types` — what this graph holds, as against what the run read |
| `1.3` | adds `build_metadata.dataset` and `build_metadata.sources` — what the graph was built from. Below 1.3 the file cannot say, so an empty `sources` there means "this build did not record it", not "no sources" |
| `1.2` | adds `relation_groups` and the `index` / `relation_group` / `src_type_index` / `dst_type_index` fields |
| `1.1` | node-type `has_features` changed meaning — see below |

Check the `version` field before relying on any of them, and compare it a part at a time: `1.10` is the first two-digit minor version, and compared as text or as one number it sorts below `1.9`. At 1.3 and below the only account of what the graph is made of is `sources`, which is the set the run **read** — see [What the graph is made of](#what-the-graph-is-made-of).

**Contents:**
- Every node type with its count, source ontology URI, category tag, `has_features`, and `stored_dim`
  - `stored_dim` (1.7) is how many columns the type's `x` has, read off the assembled `x` the way `has_features` is, so it cannot disagree with the `.pt`. It is `build_metadata.node_feature_dim` for every type but a trimmed one. On the nightly's layout `market_quotes_OptionSnapshot` stores 173 of 1024 positions, and on 2026-10-09 it was 10,715,848 of the graph's 10,898,124 nodes. [`feature_spec.json`](#trimmed-node-types) says how to rebuild the full vector. A collector that never reached assembly reports `0`.
  - `has_features` means the type carries **literal-value features**: a non-zero `literal_values` segment (the last of the three node-vector segments). On the e2e fixtures 76 of 100 node types qualify; the other 24 are pure taxonomy types (`EconomicSector`, `GeographicRegion`, `TimePeriod`, …) that carry ontology structure but no measurements.
  - It cannot usefully mean "a feature tensor exists" — `constructor.py` gives *every* node type an `x`, falling back to a zeros placeholder — nor "any non-zero value", since the `ontology_structure` segment is populated for every typed node. Literal values are the segment that actually varies between types.
  - **Through schema `1.0` this field was `count > 0`** — the node count, not features at all. It was therefore true for essentially every type, and `summary.node_types_with_literal_features` was identical to `total_node_types` by construction (a real build reported 100 and 100). A consumer filtering node types on `has_features` against a 1.0 artifact gets every type back.
  - Caveat: a type whose literal values all normalize to exactly 0.0 (a constant numeric property under z-score) reads as `false`. That is the honest answer to "does this type carry usable literal signal", but it is not the same question as "were literals present in the source".
- Every edge type as a full three-part tuple with its count, predicate URI, origin, whether it has edge features, and if so the feature dimension
  - Edge-type `has_features` was always correct — it comes from `edge_feature_flags`, which reflects whether `edge_attr` was actually produced (23 of 499 on the same build).
  - `origin` is one of **`raw`** (the relationship was stated in the source RDF), **`enrichment`** (this pipeline inferred it), or **`unification`** (a cross-source identity link). Enrichment adds ~91,000 triples on top of the raw data, so some edges are reported facts and others are derived — a distinction a model consumer should weight differently. Classified by `classify_edge_origin()` in `rdf_utils.py` from the predicate namespace **and both endpoint node types**, since the pipeline marks its output in two places: inferred links carry a minted *predicate* (under `jefflevesque.com/ontology/bls/`, …), while unification links carry a minted *node* but a standard predicate (`unified:November owl:sameAs cpi:November`). Checking the predicate alone reports every unification edge as `raw`.
  - Deliberately three values rather than separating intra- from cross-source enrichment: those share a namespace, so nothing at this layer can tell them apart, and a field promising a distinction it never emits is worse than a narrower honest one. It records *that* an edge was derived, not *why* — per-edge lineage is a much larger change, worth building only once a model's predictions need explaining.
- **`relation_groups`** (1.2): which edge types are the same relation and may **share GNN weights**. A PyG edge type is `(src_type, relation, dst_type)` and a heterogeneous conv allocates one weight matrix per edge type, so a relation spanning many endpoint pairs multiplies out — on the e2e fixtures **69 relations produce 770 edge types**, and a single `HeteroConv` 1024→128 over that is ~101M parameters for ~10k edges, with 67 edge types holding exactly one edge.
  - The `.pt` cannot collapse them: `edge_index` values are node IDs **local to their node type**, so `(cpi_Category, r, X)` and `(eci_Industry, r, X)` sharing a key would put two ID spaces in the same row. The multiplicity is forced by the container, so the pipeline publishes the grouping instead of leaving a consumer to guess it by string-splitting edge-type keys.
  - Each group carries `edge_types` (the keys it covers), `edge_type_count`, summed `count`, `predicate_uri`, `origin`, `has_features` and `feature_dim`. The grouping **partitions** the edge types — every key is in exactly one group.
  - `origin` is the one group field whose edge types can genuinely disagree, since origin reads the endpoints and a group spans endpoint pairs by definition: `jolts:hasIndustry` is `raw` across 21 of its edge types and `enrichment` on the one leaving a pipeline-minted node. Such a group reports **`mixed`**, meaning *ask the edge types* — deliberately not a fourth origin value, so a consumer switching on `origin` cannot read it as a trust level. Naming one member's origin instead is how the field was wrong before: `origin` was keyed by relation name, so all of a relation's edge types collapsed to whichever the builder wrote last, and 3 edge types (90 edges) published `raw` for links the pipeline had inferred.
  - Nothing is lost by tying: each edge type also carries `src_type_index` / `dst_type_index` into the node-type table (whose entries now carry a stable `index`, assigned by sorted name), so a shared relation weight can still condition on endpoint type through a node-type embedding — one table of *N* types rather than *N×M* matrices.
- Summary statistics: total node types, total edge types, total relation groups, total nodes, total edges, edge types with features
- Build metadata: time period, the day its data was cut from, when the build started and (1.10) finished, dataset name, pipeline config, `node_feature_dim` (1.7), three fields saying [what the graph is made of](#what-the-graph-is-made-of), and `market_coverage` (1.8), how complete the day's market data was
  - `node_feature_dim` is the node layout's width, `feature_spec.json`'s `total_dim`. Always present. A type whose `stored_dim` is below it is trimmed. `pipeline_config.feature_config.vector_dim` stays the echo of what the job was handed, the way `excluded_node_types` sits beside `pipeline_config.exclude_node_types`.

**Generated by:** `constructor.py` after HeteroData assembly, from `node_mapper.node_counts`, `node_mapper.get_type_uri_mapping()`, `edge_mapper.build_edge_indices()`, and `edge_feature_extractor.get_edge_classification()`. The per-type `has_features` flag is read off the assembled feature tensors themselves (`MetadataCollector.register_node_literal_features`), and `stored_dim` off the assembled `x` (`register_node_feature_widths`), so neither can drift from the `.pt` it describes.

**Changes between builds:** Yes — counts change every time period; new types may appear when new data sources are added.

#### What the graph is made of

Three `build_metadata` fields answer three different questions, and a consumer asking "what is in this `.pt`" wants the second:

- **`sources`** (1.3) — the sources the run **read**, carried over from the enriched output's `dataset.json`. A `pyg_only` leg reads it back to learn what the Parquet it is assembling was built from, so it stays the read set and is never narrowed.
- **`sources_in_graph`** (1.4) — the sources that **reached this `.pt`**. Derived from the node types actually built: each type's `source_type_uri` is matched against the registered vocabularies, longest prefix first.
- **`excluded_node_types`** (1.4) — the node types the run was **told to leave out**. Always present, `[]` when there were none. `pipeline_config.exclude_node_types` is the same list echoed from the job's config, but only when the job was given one, so an absent key there means either "nothing was excluded" or "this build predates the setting".

From 1.6 both lists may name a **feed** beside its source. A run that read the [SEC company facts snapshot](sources.md#sec-company-facts) lists `sec-companyfacts` after `sec` in `sources`, and a graph holding `companyfacts_CompanyFact` nodes lists it in `sources_in_graph`. A graph with SEC issuers but no facts lists `sec` alone. A feed's name is never a source's, so a reader matching names against the five sources has to allow for it.

The shared vocabularies — `temporal`, `unified`, GeoSPARQL, OWL, RDFS — belong to no source, so the four `temporal_Source*` types name none. A graph holding nothing else reports `[]` rather than crediting whichever source was read.

**The case they exist for.** The daily run reads NOAA and excludes every node type NOAA has, so a 1.4 build of it records two fields that disagree by a whole source:

```json
"sources": ["bls", "market", "noaa", "sec"],
"sources_in_graph": ["bls", "market", "sec"],
"excluded_node_types": ["cap_Area", "cap_Geocode", "cap_Info", "weather_WeatherAlert"]
```

The run published on 2026-09-18 is that graph: 149 node types and 822 edge types, and not one of them is NOAA's. Before 1.4 a reader had `sources` and the exclusion list and had to combine them, which takes knowing that NOAA has exactly four node types — against the 155 the last unfiltered build held, four excluded types read as a trim rather than as the whole source.

`sources_in_graph` is read off the node types that were built rather than off the exclusion list, so it is still right when a source leaves for a reason nobody configured. A source whose data never arrived upstream, or one filtered out some other way, contributes no node types and no exclusion entry: the exclusion list says nothing, and this field says it is gone.

**Why weather is excluded.** A `.pt` covers one day, the one its [`day`](#which-date-is-which) names, and alerts share no nodes between days, so in a one-day graph every alert is an island. On 2026-09-09, the last build that kept them, NOAA's four types were 4,711 nodes of 9,447,814 (0.05%) across 9 edge types, only two of which leave NOAA: 454 `affectsRegion` edges into BLS regions and 1,596 `observedInPeriod` edges into the day. What an alert is actually about is free text, and the `.pt` carries none. The [query tables](tables.md) keep all of it and [Questions](questions.md#weather-against-regional-economics) answers the weather questions from there. **This depends on the one-day window**: a graph accumulating days would give alerts recurrence through region and event type, and the decision would be worth measuring again. Which types a run drops is set per run — see [`PYG_EXCLUDE_NODE_TYPES`](../operations/running-a-job.md#node-types-kept-out-of-the-pt).

**Why the SEC filings' XBRL facts are excluded.** The daily run also leaves out `filings_XbrlFact` and `filings_XbrlDimension`, so its `excluded_node_types` names them beside NOAA's four. A company's numbers come from the [SEC company facts snapshot](sources.md#sec-company-facts) instead, as `companyfacts_CompanyFact` nodes. The filings feed puts every number on one predicate, `filings_hasValue`, so EPS and revenue would share one scale, and it has a company's numbers only on the day the company files. The snapshot has a property per concept and period length, for every company every day. It leaves out the concepts the facts measure too, `sec_codes_XbrlConcept`: only the facts link to them, so they would have no edge. The [query tables](tables.md) keep the XBRL facts and their concepts.

**How complete the market day was.** The fields above say which sources reached the graph, not how much of a source arrived. A day's market folder passes the nightly's source check with anything in it, so a partial day builds and publishes like any other. On 2026-10-16 upstream fetched the option chains of 138 of the 503 stocks, and in that day's graph the other 365 look like stocks with no options. From 1.8, `market_coverage` counts what the run read. A snapshot is one capture time, which the stock and option rows taken in it share.

- **`constituents`**: how many stocks the day's constituents CSV lists, the number to read the others against. `null` when the run read no CSV.
- **`snapshots`**: how many snapshots the day has.
- **`stocks`**, **`stocks_with_options`** and **`option_rows`**: each the lowest across the day's snapshots. `stocks_with_options` counts the distinct underlying symbols the options name, so an option that names none counts only in `option_rows`.
- **`stocks_without_company`** (1.9): the stocks none of whose snapshots links to a company, by symbol and sorted; `[]` when every one does. A ticker the company map cannot resolve shows nowhere else. Until the map read the constituents CSV's `quote_symbol`, BRK/B and BF/B were two: the CSV's `Symbol` spells them BRK.B and BF.B, and on 2026-10-16 none of their 40 snapshots had a company link. The nightly's log names them on its market line.
- **`by_snapshot`**: the same three for each snapshot, with its `capture_time`, in time order.

They are counts, not a verdict: how thin is too thin depends on what a reader wants. The field is `null` when the run read no market source, or when its enriched output was written before 1.8; `sources` names `market` only in the second case. Coverage recorded before 1.9 has no `stocks_without_company`. The day's [marker](tables.md#the-day-marker) carries `snapshots`, `stocks` and `stocks_with_options`. 2026-10-15 measured this way:

```json
"market_coverage": {
  "constituents": 503,
  "snapshots": 20,
  "stocks": 503,
  "stocks_with_options": 502,
  "option_rows": 549749,
  "by_snapshot": [
    {"capture_time": "2026-10-15T13:40:40.103Z", "stocks": 503, "stocks_with_options": 502, "option_rows": 550054},
    ...
  ]
}
```

The snapshot count has already changed for two reasons that nothing recorded. 2026-10-12 has 18 because its 17:00 UTC snapshot is missing, and from 2026-10-13 a day has 20 because it also has one at 20:00 UTC. With `by_snapshot` the two read differently: one day is missing a time the days around it have, and the other adds one.

#### Which date is which

`build_metadata` carries four dates, and only `day` says which day of data the graph holds:

- **`day`** (1.5) — the day the data was cut from, as `YYYY-MM-DD`. It is the same value as the query tables' `day`, so a `.pt` and [its day's tables](tables.md#the-tables-and-the-pt) join on it by plain equality.
- **`time_period`** — the month the build is filed under, the `year=`/`month=` in its path.
- **`build_timestamp`** — when the graph build started, in UTC. Despite the name, not when it finished.
- **`build_finished_timestamp`** (1.10) — when the graph build finished, in UTC, written the same way: once its `.pt` was written, because writing it is the slow part and a build that dies writing has not finished. The work directory's copy of this file, the `latest` alias and any archive copy all carry the one value `checksums.json` digests. Builds before 1.10 have no finish.

A run writes the day's [query tables](tables.md) before it builds a `.pt`, so their times come first. They are in the [day's marker](tables.md#the-day-marker) as `tables_started` and `tables_finished`, not in this file.

`index.json`'s `data_day` is the run's copy of `day`. [`bin/publish_run.py`](../operations/testing.md#publishing-a-finished-run) works it out again from the run's source paths, and refuses a variant whose `day` names a different day.

The run time cannot stand in for the day. A [scheduled run](../operations/running-a-job.md#scheduled-runs) takes today less a lag, and a run given `--data-date` takes any day it is given. The nightly run that started 2026-09-25 at 05:00 UTC has a `time_period` of `2026-09` and a `build_timestamp` of 06:23 UTC that morning, and its data was cut from 2026-09-24, the day its tables were published under.

`day` is `""` when the run has no single day and `--source_data_day` gives none: its source paths name no day, or more than one, or it is a `pyg_only` leg over enriched output written before 1.5. Nothing guesses one. A `pyg_only` leg, which builds every published `.pt`, reads the day from the enriched output's `dataset.json`, written beside the Parquet by the leg that cut it, so a `.pt` cannot carry a day other than its data's. Builds before 1.5 have no `day` at all; a published one's day is its run's `data_day`.

A scheduled build's `companyfacts_CompanyFact` nodes are the one part not cut from `day`. They come from the [SEC company facts snapshot](sources.md#sec-company-facts) dated the day before, because a day's own snapshot is written after its market closed. A number filed on `day` first reaches the next day's build.

---

### `feature_spec.json`

Defines the structure of the 1024-d node feature vector and the 32-d edge feature vectors. Tells training code what each segment means and how to route dimensions through the model architecture.

**Contents:**
- Total node feature dimension with all segment and sub-segment boundaries (start index, end index, dim, name, type)
- Flag indicating structural dimensions are shared within a node type
- `node_features.trimmed_node_types`: the node types whose `x` stores only some of the positions, described below. `{}` when none is trimmed
- Total edge feature dimension with all segment and sub-segment boundaries
- List of edge types that carry features and list that do not
- Per-relation derivation method (temporal, option_stock, escalation, correlation)

**Generated by:** `constructor.py` from `feature_extractor.get_layout().to_dict()` and `edge_feature_extractor.get_layout().to_dict()`

**Changes between builds:** Rarely — only when the feature vector design changes (new segment layout, different dimensions). The one part that changes daily is a trimmed type's `check`.

#### Trimmed node types

Since version 1.1, `node_features.trimmed_node_types` names the node types whose `x`
does not hold all `total_dim` positions. On the nightly's layout that is
`market_quotes_OptionSnapshot`, which stores 173 of 1024: the other 851 hold the
same thing on every option row (see
[One type stores only the positions that vary](../design/node-features.md#one-type-stores-only-the-positions-that-vary)).
Every type not listed stores all `total_dim`. From schema 1.7, `graph_schema.json` gives
every type's [`stored_dim`](#graph_schemajson), so a reader holding only that file can
tell which `x` is narrower; this list is what rebuilds it.

```json
"trimmed_node_types": {
  "market_quotes_OptionSnapshot": {
    "stored_dim": 173,
    "kept_positions": [258, 260, 278, ...],
    "zero_positions": [0, 1, 2, ...],
    "constant_positions": [[18, 1.0], [20, 1.0], ...],
    "copied_positions": [[341, 278], [382, 323], ...],
    "check": {
      "rows_checked": 10715848,
      "positions_checked": 851,
      "violations": []
    }
  }
}
```

| Field | Meaning |
|---|---|
| `stored_dim` | How many columns `x` has |
| `kept_positions` | `x[:, i]` holds position `kept_positions[i]`, in increasing order |
| `zero_positions` | Positions that hold 0 on every row |
| `constant_positions` | `[position, value]`: the position holds `value` on every row |
| `copied_positions` | `[position, twin]`: the position always holds what kept position `twin` holds |
| `check` | Whether this build's dropped positions really held those values |

To rebuild the full vector:

```python
import json
import torch

node = json.load(open("feature_spec.json"))["node_features"]
entry = node["trimmed_node_types"]["market_quotes_OptionSnapshot"]
x = data["market_quotes_OptionSnapshot"].x

full = torch.zeros(x.shape[0], node["total_dim"], dtype=x.dtype)
full[:, entry["kept_positions"]] = x
for position, value in entry["constant_positions"]:
    full[:, position] = value
for position, twin in entry["copied_positions"]:
    full[:, position] = full[:, twin]
```

`full` then equals what an untrimmed build writes, exactly, as long as `check`
lists no violations. Rebuilding 10.7M option rows takes 43.9 GB, so a model that
shares one input layer across types can use the kept columns and a fixed bias
instead; see the design page linked above.

**The check.** Each build compares the dropped positions with what the list says
they hold: zeros stay 0, constants stay constant, and copies equal their twin. It
runs in the same pass that collects the kept positions, so it costs no extra read
of the option rows. A position that broke is listed in `violations` with how many
rows it broke on, and logged as a warning:

```json
"violations": [
  {"position": 18, "expected": 1.0, "rows_affected": 12},
  {"position": 300, "expected": 0.0, "rows_affected": 5040},
  {"position": 341, "copy_of": 278, "rows_affected": 3}
]
```

On those rows, the rebuilt vector holds the listed value where the source data
held something else. The build does not fail, because a failed leg would block
that night's publish, tables included. A consumer that needs the exact vectors
should skip a day whose check lists violations. A violation that keeps coming back
means the data changed shape, and the list in `spark_jobs/pyg_builder/feature_trim.py`
needs the position moved to `kept`, which is a deliberate change of the layout.

---

### `normalization.json`

Per-property normalization statistics used to z-score numeric literal values during feature encoding. Required to encode new data into the same feature space the model was trained on.

**Contents:**
- Normalization method (z-score)
- Per-property statistics: predicate URI, mean, standard deviation, count of non-null values
- List of zero-variance properties (sigma was 0, set to constant 1.0)

**Precision:** Statistics are rounded to 12 significant digits on write. `stddev` is a parallel reduction, and parallel float reductions are not order-deterministic — two runs over identical data could otherwise differ in the last ULP of a float64, making the file non-reproducible byte-for-byte. The rounding is far below float32 feature precision, so feature tensors are unaffected (they compared equal even when this file did not).

**Generated by:** `feature_extractor._collect_normalization_metadata()` during the stats aggregation pass — a single-pass `groupBy().agg()` on the numeric literals DataFrame, collecting one row per predicate (typically <200 rows)

**Changes between builds:** Yes — distribution statistics shift every time period as new data arrives. A model trained on December 2024 normalization stats expects inference data normalized with those same stats.

---

### `encoding_config.json`

Every parameter needed to deterministically reproduce the hash-based encoding. If any of these values change, the same ontology class or property hashes to different vector positions and the trained model breaks.

**Contents:**
- Hash algorithm name (`spark_murmur3`)
- Per-segment encoding parameters: dimension, number of hash functions, seed values
- Class identity seeds, class hierarchy seeds and decay function, and the ontology membership rule: the fixed slots of the first 26 namespaces and the seed that places any later namespace
- Property presence seeds and encoding convention (1.0 present, -1.0 absent, 0.0 not in schema)
- Domain/range seeds, numeric value hashing seed, categorical value hashing seeds
- Edge feature encoding parameters: relation classification fragments, temporal normalization divisor, ratio clamp value, cross-property derivation seeds
- Total node and edge feature dimensions (`node_features.total_dim`, `edge_features.total_dim`)
- `node_features.trimmed_node_types`: each trimmed node type's kept positions and what its dropped ones hold, the same lists `feature_spec.json` gives without the check. Absent when no type is trimmed, so a build with trimming off has the digest it had before trimming existed
- `checksum` — a **SHA-256 digest of the encoding contract**: everything above, hashed together. This is a *contract* hash, not a data hash, so rebuilding a different time period with the same settings yields the same digest, while changing any seed, dimension, segment boundary, fixed namespace slot or trimmed position list changes it. Registering a source that brings no new relation fragments does not, since it moves no slot. A deployed model can compare the digest it was trained against with the one shipped alongside a graph and refuse to run on a mismatch — otherwise it would load cleanly and return plausible, silently wrong numbers, with every feature in a different slot than the weights expect.

> **Note:** this field previously held only `{"total_node_feature_dim": N}` — a dimension, not a checksum, which detected nothing (two builds with different seeds but the same vector width compared equal). It was also lost to a key collision when the node and edge configs were merged. The digest is now computed once over the merged config, so both halves contribute.

**Generated by:** `constructor.py` by merging `feature_extractor.get_encoding_config()` and `edge_feature_extractor.get_encoding_config()`; the digest is stamped by `MetadataCollector`, the only place that sees the whole contract

**Changes between builds:** Rarely — only when the encoding scheme is redesigned. Should be identical across all time periods that feed the same model.

---

### `ontology_schema.json`

Frozen snapshot of the ontology structure at build time. Contains the class hierarchies, property definitions, domain/range declarations, and namespace mappings used to compute the structural and schema segments of the feature vector.

**Contents:**
- Per node type (keyed by PyG name): source type URI, ordered superclass chain with depths, namespace, defined properties with their range types
- URI-to-PyG-name mapping for all type URIs encountered
- Namespace prefix table
- `ontology_mapping_enabled` / `ontology_mapping_evidence` — whether the ontology-mapping phase ran over the triples this build read, and what that verdict was based on
- `hierarchy_source` / `property_schema_source` / `property_hierarchy_source` — where each axiom set came from, or why there is none
- `provenance` — per axiom set, whether it was **declared by the source**, **curated**, or **observed**
- `property_schema_coverage` — how many predicates got a domain and a range, and which ones did not
- `derived_axioms` — per axiom set: how many axioms each derivation route produced (including `declared`), and which axioms those were

**Provenance: derived is not declared.** No source in this project declares `rdfs:subClassOf`, `rdfs:domain`, `rdfs:range` or `rdfs:subPropertyOf` — verified across the real 130k-triple run and both fixture sets. All four are therefore *derived* by `OntologyMapper`, and once in the graph a derived axiom is shaped exactly like a declared one. They do not license the same reasoning: "this property is used on class C in this month's data" is weaker than "this property's domain is C", and a property seen with one class here could be broader in general.

| Axiom set | Derivation routes |
|---|---|
| `class_hierarchy` | `curated class mappings` + `class naming` |
| `property_hierarchy` | `curated property mappings` (shared `PROPERTY_MAPPINGS` targets) |
| `property_domain` | `observed subject types` |
| `property_range` | `observed object types` + `declared literal datatype` |

**The `*_source` fields name the route, not the predicate.** `hierarchy_source` used to read `"rdfs:subClassOf"` — true of the predicate the encoder consumed, and false as an answer to "did a source declare this hierarchy". It now reads like `derived: curated class mappings (24), class naming (11)`, or `mixed: …` when a source genuinely declares some. Only a set with no derivation markers at all still reports the bare predicate name. Empty sets keep their existing "no rdfs:subClassOf in source data…" reason — that is about *absent data*, which provenance does not change.

**Counting axioms in an enriched graph does not answer "does any source declare them."** Since the mapper emits them, an enriched build of a day with SEC filings contains 35 `rdfs:subClassOf` triples (24 curated, 11 from class naming) and zero of them came from a source. `derived_axioms.<set>.counts.declared` is the field that answers it, and it is `0` on every build since the derivations landed.

**Curated and guessed edges are separated.** The two are not equally trustworthy: a person chose each curated edge, while the naming rules produced `AllItemsLessShelter -> Shelter` and three more inversions before the negating-qualifier guard caught them. The guard missed "Non" until [#485](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/issues/485), so every published day with SEC filings up to that fix carries `NonDerivativeTransaction -> DerivativeTransaction` and `NonDerivativeHolding -> DerivativeHolding`: a Form 4 trade or holding in the company's own shares listed as a kind of one in its options, warrants or convertibles. `derived_axioms.class_hierarchy.axioms` lists the edges of each route, and every entry in a node type's `superclass_chain` carries its own `provenance` — so chasing a wrong superclass tells you whether to edit `CLASS_MAPPINGS` or fix a naming rule, without reading the code. Links at `depth > 1` report `"transitive closure of the direct edges"`, since they are this pipeline's closure rather than asserted edges with a route of their own.

**Why some predicates get no domain or range.** `rdfs:domain` is an axiom with *intersection* semantics: asserting `p rdfs:domain A` and `p rdfs:domain B` says every subject of `p` is both an A and a B. Measured over the fixtures, 77 of 160 predicates are used on more than one class (`market:askPrice` on `EquitySnapshot` and `OptionSnapshot`; `rdfs:label` on 68), so emitting both would state something false. A predicate with more than one candidate therefore gets **no axiom**, and `property_schema_coverage` names it. Range applies the same rule across both routes at once, which also rules out the two predicates used with entities *and* literals (`cpi:hasMonth` is 189 typed URIs and 11 literals).

Skipping costs less than the count suggests: a predicate used on one class carries real signal about that class, while one used on 22 says little that `class_identity` does not already encode about the node itself.

**Measured coverage** over the committed fixtures of BLS, SEC, market and NOAA (both loaders — 169 data predicates after enrichment):

| | Covered | Gap | Why the gap |
|---|---|---|---|
| `rdfs:domain` | 83 (49.1%) | 86 | 77 predicates are used on more than one class; the rest carry no typed subject |
| `rdfs:range` | 135 (79.9%) | 34 | 16 ambiguous (several object classes, or entity *and* literal use); the remainder are CAP predicates whose URI objects are never typed in these fixtures |

Every one of those gaps is listed by URI in `property_schema_coverage.without_domain` / `without_range`, so it is a known set rather than something to be inferred from a thin sub-segment. Resulting occupancy, against 0.00% for all three before this: `class_hierarchy` 1.25%, `domain_range` 2.83% (carried by 77 of 102 node types), `property_hierarchy` 2.31%.

**Reading an empty hierarchy.** When every `superclass_chain` is `[]`, `ontology_mapping_enabled` tells you which of the two causes you are looking at, because they demand opposite responses:

| `ontology_mapping_enabled` | Meaning | What to do |
|---|---|---|
| `true` | The mapping phase ran and the sources genuinely declare no subsumption | Nothing — that is the data |
| `false` | The hierarchy was never computed; `class_hierarchy` (48 of 1024 dims, 4.69% of every node vector) is structurally zero | Re-run enrichment with `--enable_ontology_mapping true` |

The flag arrived in schema `version` `1.1`, `provenance` / `property_schema_coverage` in `1.2`, and the route-aware `*_source` strings plus `derived_axioms` in `1.3`; a `1.0` file predates all of them and its empty hierarchy stays ambiguous. It is detected from the triples — the presence of `owl:equivalentProperty` / `owl:equivalentClass`, which only `OntologyMapper` emits — rather than read off a config flag. That is the only signal that stays truthful in `pyg_only` mode, where enrichment ran in a separate job and this job's own `--enable_ontology_mapping` describes a phase it never reaches. For the same reason a `pyg_only` job manifest records `"enable_ontology_mapping": null` rather than the inert flag — that field says nothing about the enriched Parquet the run consumed, and this file is what answers the question for it.

**Generated by:** `feature_extractor._collect_ontology_schema_metadata()` — collects from small distinct/aggregated DataFrames: type URIs (~500 rows), class hierarchy transitive closure (~5000 rows), property schema (~500 rows). All collect calls target aggregated DataFrames, never raw triples.

**Changes between builds:** Sometimes — when new data sources or ontologies are added. If the ontology structure changes between the training build and an inference build, the structural segment of the feature vector will differ. This file lets you detect that.

---

### `slot_mapping.json`

Maps specific vector dimensions back to their semantic meaning. Purely for interpretability — no training or inference code depends on this file.

**Contents:**
- Per numeric property: predicate URI, local name, hash slot within the numeric sub-segment, global dimension index
- Per categorical property: predicate URI, local name, hash slots (multiple due to multi-hot), global dimension indices
- Per class: class URI, PyG name, hash slots in the class identity sub-segment, global dimension indices
- Per superclass: which slots in the hierarchy sub-segment each superclass contributes to
- Per namespace: which slot in the ontology source sub-segment each namespace occupies
- Hash collision report: collision counts and rates per sub-segment. For `class_identity` (slot mapping **1.1**) this reports *separability* rather than slot occupancy — see below.

> **`class_identity` in the collision report (slot mapping 1.1).** Class identity is a **multi-hot** code: each class occupies `num_hashes` slots and is identified by the *set*, not by any single slot. Slot reuse is therefore not identity loss. Through slot mapping 1.0 this sub-segment reported `collisions` / `collision_rate` computed as raw slot occupancy, which reads as lost identity and is misleading: with more hash entries than dimensions, pigeonhole forces a high value however healthy the code is. A real build with 44 classes × 4 hashes into 64 dims reported `collision_rate: 0.67` while every one of the 44 codes was distinct, the code matrix was full rank, and its condition number was ~12 — identity fully recoverable.
>
> Those keys are now `slot_reuse` / `slot_reuse_rate`, and the fields that do bound identity are reported alongside: `distinct_codes`, `classes_sharing_a_code` (classes that are genuinely indistinguishable), `max_pairwise_slot_overlap`, `capacity_classes`, `headroom_classes`, `code_matrix_rank`, `rank_deficiency`, and `linearly_separable`.
>
> **`linearly_separable` is measured, not inferred.** It was previously computed as `num_classes <= dim and not classes_sharing_a_code` — two conditions that are each *necessary* but not together *sufficient*, reported under the name of a rank test. Distinct codes inside the ceiling can still be linearly dependent: the 4-hot codes `{0,1,2,3}`, `{0,1,4,5}`, `{2,3,6,7}`, `{4,5,6,7}` are pairwise distinct and fit in 8 dims, yet A + D − B − C = 0, so one class is exactly a blend of the others and no linear readout can recover it. That build reported `linearly_separable: true` and shipped. The field is now the measured rank of the `num_classes × dim` code matrix (`code_matrix_rank == total_classes`), with `rank_deficiency` giving how many classes are unrecoverable.
>
> This also means `capacity_classes` is a **ceiling, not a guarantee** — `d` 4-hot codes drawn into `d` dims measure rank `d−2`, so plan headroom rather than aiming at the limit.
>
> A build that is not separable — over-subscribed, sharing a code, or rank-deficient — now **raises `ClassIdentityCapacityError`** instead of logging. A warning was the wrong severity: the artifact ships, every consistency check passes, and the only symptom is a model that never learns to tell two classes apart, weeks downstream with nothing pointing back at the build. `feature_config.allow_class_identity_oversubscription=true` restores warn-and-continue. Approaching the limit (past 85% of the segment width) still only warns.

**Generated by:** `feature_extractor._collect_slot_mapping_metadata()` — computes approximate slot assignments on the driver using a Python hash approximation of Spark's murmur3. The approximation may not match exactly for all inputs; this file is for interpretability only and is never used by training or inference code.

**Changes between builds:** Only when the encoding config or ontology schema changes. If neither changes, the slot mapping is identical across time periods.

### `node_index/` (Parquet)

The identity map: which real-world entity each row of the graph is. `hetero_data.pt` stores only `x` and `num_nodes` per node type, so without this the graph is **anonymous** — row 5 of `cpi_Index` is a specific CPI series and nothing else on disk records which one.

The six JSON files above are all schema-level: together they answer *"what does column 37 mean?"*. This is the one artifact that answers *"who is row 5?"*.

**Contents:** one row per node — `node_type`, `node_id`, `uri`. Sorted by `(node_type, node_id)` and coalesced to a single file so the artifact is content-stable run to run.

**Why Parquet, not an eighth JSON:** production volume is 322.7M triples for a single four-source day, so this can reach millions of rows. A single JSON would be hundreds of MB and would need parsing in full to resolve one entity; Parquet supports predicate pushdown and matches how the rest of the pipeline stores bulk data.

**Needed for:**
- **Training** — labels arrive keyed by entity; without this there is nothing to join them on, so a target tensor aligned to the graph cannot be built
- **Inference** — to look up a specific entity's row, and to attribute a prediction ("row 5 scores 0.93") back to something meaningful
- **Rebuilds** — node IDs come from `row_number()` over a `uri`-ordered window, so they are deterministic for a given input, but adding or removing one entity shifts every row below it. A model trained on one period cannot be applied to the next without each build's own map.

**Generated by:** `constructor._node_index()`, written by `save_node_index()` in `build_graph.py`. Written by Spark directly from the executors, so it lands in object storage when `--local_work_dir` is an `s3a://` URI (as on the cluster) — it is not part of the boto3 mirror, being a distributed dataset rather than a driver-side blob.

**Changes between builds:** Every build — it is per-period by nature.

### `checksums.json`

What a build wrote, how big each file was, and its SHA-256. Written last, into the same metadata directory, so a period directory can be checked against itself:

```json
{
  "algorithm": "sha256",
  "written": "2026-09-09T23:14:02Z",
  "artifacts": {
    "hetero_data.pt":             {"bytes": 45566402048, "sha256": "…"},
    "metadata/graph_schema.json": {"bytes": 184320,      "sha256": "…"}
  }
}
```

**Why it exists:** nothing else a build produced could be checked after the fact. A truncated upload, a half-copied period directory and a deliberately swapped file all read as a valid build. The last case is not a hypothetical inconvenience — `hetero_data.pt` is a pickle and every reader loads it with `torch.load(..., weights_only=False)`, so a replaced artifact runs whatever code is in it on whoever trains against the graph. Checking the digest first is what makes that risk manageable.

**Paths are relative to the period directory**, not to the metadata directory the file sits in and not absolute. The period directory is the unit that gets copied, archived or deleted, so relative names keep resolving after a copy. A variant build (`--pyg_filename hetero_data_512d.pt`) records `hetero_data_512d.pt` and `hetero_data_512d_metadata/…`, in that variant's own metadata directory — two variants in one period cannot overwrite each other's record.

**What it does not answer:** whether a rebuild would produce these bytes. `torch.save` is not byte-stable across environments and `normalization.json` is documented as non-reproducible byte-for-byte in the last digit of a float. This says *"is this the file the job wrote"*, which is the question a consumer actually has.

**Not covered:** `node_index/part-*.parquet`. Spark writes those from the executors, so digesting them would mean the driver re-reading every part file — real cost on a 322.7M-triple day.

**Verifying a copy:**

```python
import hashlib, json
from pathlib import Path

period = Path("pyg/year=2024/month=12")
record = json.loads((period / "metadata" / "checksums.json").read_text())
for name, entry in record["artifacts"].items():
    body = (period / name).read_bytes()
    assert hashlib.sha256(body).hexdigest() == entry["sha256"], name
```

**On S3:** the mirror carries its own copy of the record, over its own objects, so an archived period prefix verifies the same way. Every upload also sets `ChecksumAlgorithm="SHA256"`, so S3 checks the transfer on receipt and `HeadObject` returns a digest without downloading the object. For the `.pt` that stored value is a checksum *of the part checksums* with a `-N` suffix, because an upload that size is multipart — the whole-file digest is the one in `checksums.json`. (The same reason ETag is not a content hash.)

**Not tamper evidence.** The same role writes the data and the digests, so this detects corruption, not an adversary who can write to the bucket.

**Generated by:** `write_checksums_to_local()` / `write_checksums_to_s3()` in `metadata_writer.py`, from digests taken during each write by `save_pyg_local()`, `save_pyg_to_s3()` and the metadata writers. The same block is also recorded in the job manifest under `result.artifacts`.

**Changes between builds:** Every build.

---

## Consumer Matrix

| File | Training (model init) | Inference (encode new data) | Inference (model load) | Human exploration | Experiment tracking |
|---|---|---|---|---|---|
| `graph_schema.json` | **Yes** — architecture decisions, data splits | **Yes** — validate compatible types | No | **Yes** — first file to read | **Yes** — what each experiment contained |
| `feature_spec.json` | **Yes** — layer construction, conv routing | No | **Yes** — reconstruct same architecture | Occasionally | **Yes** — compare feature designs |
| `normalization.json` | No | **Yes** — scale new data identically | No | No | Occasionally — detect distribution drift |
| `node_index/` | **Yes** — join labels to rows | No | **Yes** — resolve entity ↔ row, attribute predictions | **Yes** — the only way to tell what a row is | No |
| `encoding_config.json` | No | **Yes** — hash to same slots | **Yes** — compare `checksum.contract_digest` and refuse a mismatch | No | **Yes** — the digest identifies the encoding contract exactly |
| `ontology_schema.json` | No | **Yes** — encode new nodes with correct hierarchy | No | Occasionally | **Yes** — detect schema drift |
| `slot_mapping.json` | No | No | No | **Yes** — interpret model attention | No |
| `checksums.json` | **Yes** — check the `.pt` before `torch.load` unpickles it | No | **Yes** — same check on the artifact being loaded | Occasionally — confirm a copy arrived intact | **Yes** — names the exact bytes a run produced |

