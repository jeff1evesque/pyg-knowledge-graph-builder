# Query Tables

The query tables are the part of a run meant for looking things up: ten Parquet
tables and a triple store for each day, holding the enriched data's nodes,
edges and values under their names and URIs, the day's stock splits, the SEC
numbers filed that day, the index constituents' quotes for every minute of
the trading day, and each ZIP code's housing market figures. SQL, SPARQL and an LLM's retrieval
step can all read them. [Questions the tables answer](questions.md) shows what
they answer, and [Using the tables with an LLM](llm.md) shows retrieval.

They are not the `.pt`. A run's `hetero_data_<variant>.pt` is a PyTorch
Geometric graph for training a graph neural network, built over every source
except NOAA weather, the interest rates, and the SEC filings' XBRL facts and
their concepts: numbers without names, in a 42 GB pickle that is deleted with its
run after 21 days. The tables cover every source, weather, rates and XBRL facts
included, and take a company's numbers from the SEC company facts history rather
than from its daily snapshot.
[The tables and the `.pt`](#the-tables-and-the-pt) lists every difference.

They are written by the enriching leg of a run
([`spark_jobs/graph/tables.py`](https://github.com/jeff1evesque/pyg-knowledge-graph-builder/blob/master/spark_jobs/graph/tables.py)),
on by default, and switched off with `--enable_query_tables false`.

| Artifact | Shape | Measured size/day |
|---|---|---|
| `snapshots/` | market quotes, pivoted wide — one row per snapshot | 1.31 GB |
| `edges/` | `(src_type, src_id, relation, dst_type, dst_id)` | 0.67 GB |
| `graph/` | the non-snapshot subgraph as a triple store | 0.19 GB |
| `nodes/` | `(node_type, node_id, uri)` | 0.13 GB |
| `facts/` | every literal a snapshot does not carry, long format | 0.04 GB |
| `entities/` | one row per text-bearing node | ~0.01 GB |
| `edge_types/` | one row per edge type | <0.01 GB |
| `splits/` | the day's stock splits, one row per split | <0.01 GB |
| `companyfacts/` | the SEC numbers filed that day, one row per number | <0.01 GB |
| `minute_quotes/` | the index constituents' quotes, one row per stock per minute | ~0.01 GB, from a synthetic day |
| `housing/` | each ZIP code's housing market figures, one row per feed, ZIP code and period | ~0.01 GB, by December |

## A day at a time, kept for a year

Every table is split into days. A run writes one `day=YYYY-MM-DD` partition of
each table, for the day its data was cut from, and each day is kept for 365
days. A [scheduled run](../operations/running-a-job.md#scheduled-runs) adds a
day every day, so the tables build up to a year of days, and a query can read
one day or all of them.

Three rules on this page mention a day. None of them limits a query to one:

- **Ids join within a day.** `node_id` is renumbered every day, so an `edges/`
  row joins to `nodes/` on the same `day`. Across days, follow an entity by its
  `uri`, which does not change. See [Day-scoped node ids](#day-scoped-node-ids).
- **A query across days sees a node once per day.** Every day is written whole,
  so take each URI's newest day. See
  [Written every day, deduplicated on read](#written-every-day-deduplicated-on-read).
- **`graph/` is one store per day.** A SPARQL query reads one day's store. A
  question across days reads the Parquet tables, or asks each day's store in
  turn. See [`graph/`](#graph).

## Where they are published

Not inside the run folder. Runs expire at 21 days and each day of tables is kept
a year, and S3 applies the **shortest** expiration where two prefix rules
overlap — so a table under the run's prefix would be deleted with the run
whatever a second rule said.

```
<PYG_TABLES_ROOT>/<dataset>/
├── _days/
│   └── 2026-09-10.json        the day's completion marker, written last; see "The day marker"
├── nodes/day=2026-09-10/
├── edges/day=2026-09-10/
├── edge_types/day=2026-09-10/
├── facts/day=2026-09-10/
├── entities/day=2026-09-10/
├── snapshots/day=2026-09-10/
├── splits/day=2026-09-10/
├── companyfacts/day=2026-09-10/
├── minute_quotes/day=2026-09-10/
├── housing/day=2026-09-10/
└── graph/day=2026-09-10/
```

`bin/publish_run.py` sends them there, with its own sync and its own guard;
see [Publishing a finished run](../operations/testing.md#publishing-a-finished-run).
A [scheduled run](../operations/running-a-job.md#scheduled-runs) sends them as soon
as they are written, while its graph is still being built. A day that already has
its marker is never sent again: the destination takes writes and listings but not
deletes, so a rewritten day whose part-file count went down would leave the old
parts behind and a reader would see their rows twice. A second run of the day skips
its tables, so that day's tables and `.pt` come from different runs. A day whose
publish was interrupted has no marker, and running the same command again finishes
it, including when the run folder itself had already gone up.

The run's own `index.json` names the tables and their root, so a consumer
holding a run can find them.

## The day marker

A day's marker says the day is complete, which run published it and when, when
the run wrote its tables, which sources they hold, and how complete its market
data was. The public
knowledge graph api on
jefflevesque.com reads `run_id` and `published` from every marker, so treat the
following as the contract:

| field | guarantee |
|---|---|
| `day` | the day, `YYYY-MM-DD`, the same as the marker's file name |
| `run_id` | the run that published the day, as its id: the UTC time it started, `YYYYMMDDTHHMMSSZ`. It is the same id the run's builds are [published](outputs.md#published-runs) under |
| `tables_started` | when the run began writing the day's tables, in UTC, as `YYYY-MM-DDTHH:MM:SSZ`. Present only when the run recorded it |
| `tables_finished` | when the run had written the last of them, in the same form and on the same terms. A run writes the tables before it builds its `.pt`, so both come before the `.pt`'s [`build_timestamp`](outputs.md#which-date-is-which), and both come before `published` |
| `published` | when the upload that finished the day started, in UTC, as `YYYY-MM-DDTHH:MM:SSZ`. It is not when the tables were written, which is `tables_finished`. The day became readable later, once that upload was checked and the marker went up |
| `sources` | the name of every source whose data the day's tables hold, sorted. It has each source the run read, which for a run of all five is `bls`, `market`, `noaa`, `rates` and `sec`, and `sec-companyfacts` beside `sec` when the run read the [SEC company facts snapshot](sources.md#sec-company-facts). `rates` is one name for all seven [rate feeds](sources.md#interest-rates). It has `stock-split` when the day has a [`splits/`](#splits) partition, `sec-companyfacts` when it has a [`companyfacts/`](#companyfacts) partition, `minute-quotes` when it has a [`minute_quotes/`](#minute_quotes) partition, and `housing` when it has a [`housing/`](#housing) partition, even an empty one. None of these feeds is a source of the graph, but their rows are in the tables. A feed read into a table of its own later is listed the same way, by its name |
| `market_coverage` | how complete the day's market data was: `snapshots`, how many the day has, and `stocks` and `stocks_with_options`, the stocks and the stocks with an option quoted in the thinnest of them. Counts, not a verdict: a partial day publishes like any other, and this is where it shows. Present only when the run read a market source and recorded its coverage. The run's [`graph_schema.json`](outputs.md#what-the-graph-is-made-of) has every snapshot's counts |
| written | once and last, after every table of the day; never rewritten |

A marker published before `sources`, `market_coverage`, or `tables_started` and
`tables_finished` were added lacks them, because markers are never rewritten. The marker also lists the day's
`tables` and counts its `files`. They describe the upload and carry no
guarantee.

## Reading them

Any engine that reads Hive-partitioned Parquet can query them: DuckDB, Spark,
Athena or pyarrow. Each `day=` directory becomes a `day` column. The SQL on this
page runs as written once each table is a view over all its days, as in DuckDB:

```sql
CREATE VIEW nodes AS FROM read_parquet('<root>/nodes/*/*.parquet', hive_partitioning = true);
CREATE VIEW edges AS FROM read_parquet('<root>/edges/*/*.parquet', hive_partitioning = true);
CREATE VIEW facts AS FROM read_parquet('<root>/facts/*/*.parquet', hive_partitioning = true);
```

`<root>` is `<PYG_TABLES_ROOT>/<dataset>`, on S3 or copied to local disk. On S3,
DuckDB also needs its `httpfs` extension and credentials, which
[Using the tables with an LLM](llm.md#a-worked-example) sets up.

- **Read only days that have a marker.** A day without `_days/<day>.json` is
  still being published, and its parts may be incomplete.
- **Reading needs its own access.** The identity that publishes the tables
  cannot read them back.
- **`graph/` is not Parquet.** It is a store directory: copy one day of it to
  local disk and open it with pyoxigraph, as [`graph/`](#graph) shows.

## Day-scoped node ids

**Edges from day D may only be joined to `nodes/` from day D.** That limits a
join, not a query: a query over many days joins each day's `edges/` to that
day's `nodes/`, as the `day` conditions below do, and follows an entity from one
day to the next by its `uri`.

`node_id` is `row_number()` over a uri-ordered window within a node type, so a
URI's id changes whenever the node set changes — which is every day. An edge
row carries ids and not URIs, because URIs would multiply the table several
times over, and that is the price. The numbering runs over every node, the ones
the tables [leave out](#companyfacts) included, so the ids a type keeps are the
`.pt`'s and can have gaps.

```sql
SELECT e.relation, n.uri AS source, m.uri AS target
FROM   edges e
JOIN   nodes n ON n.day = e.day AND n.node_type = e.src_type AND n.node_id = e.src_id
JOIN   nodes m ON m.day = e.day AND m.node_type = e.dst_type AND m.node_id = e.dst_id
WHERE  e.day = DATE '2026-09-10'
```

Without the `WHERE` line, the same query reads every day.

## Written every day, deduplicated on read

There is no upsert. Merging into a published table means reading it back, and
the builder identity has no read on the published prefix. Every day is written
whole, and a consumer takes each URI's rows from the newest day that has it:

```sql
SELECT * FROM (
  SELECT *, RANK() OVER (PARTITION BY uri ORDER BY day DESC) AS rn
  FROM   facts
) WHERE rn = 1
```

`RANK`, not `ROW_NUMBER`: a node has a row per value in `facts/`, and
`ROW_NUMBER` would keep one of them and drop the rest.

This is one rule rather than a "stable versus daily" split because no split is
right for every source. Measured churn between two days: BLS repeats 99.9% of
its nodes, SEC 5.4%, NOAA none at all. BLS costs 21 copies of ~97K rows a month,
which is nothing.

## The tables

### `nodes/`

`(node_type, node_id, uri)`, sorted by `(node_type, node_id)` so a reader after
one type skips the rest. It covers every node the sources carried, NOAA weather
included, except the SEC company facts snapshot's `companyfacts_CompanyFact`
nodes; see [`companyfacts/`](#companyfacts).

### `edges/`

`(src_type, src_id, relation, dst_type, dst_id)`, sorted by edge type. Every
triple whose subject and object are both nodes. A triple pointing at a literal
is a fact; a triple pointing at a URI nothing typed is neither, and appears in
no table.

### `edge_types/`

`(src_type, relation, dst_type, count, predicate_uri, origin, relation_group)`,
one row per edge type — 838 on 2026-09-09.

This is what keeps `edges/` readable once its run has expired. A relation name
alone says neither which predicate it came from nor whether the link was
observed in a source or inferred by this pipeline, and `graph_schema.json`,
which does, is deleted with its run after 21 days.

`origin` is keyed by the **full** edge type rather than by the relation name,
because it depends on the endpoints as well as the predicate: the same relation
is `raw` from a source-typed subject and `enrichment` from one this pipeline
minted. Its three values are `raw`, `enrichment` and `unification`.

**8-K items and XBRL concepts.** Upstream links each 8-K to the items it
reports, and each XBRL fact to the concept it measures, without typing the item
or the concept. The builder types both, so each link is an edge:

| `src_type` | `relation` | `dst_type` |
|---|---|---|
| `filings_SECFiling` | `filings_hasForm8KItem` | `sec_codes_Form8KItem` |
| `filings_XbrlFact` | `filings_hasConcept` | `sec_codes_XbrlConcept` |

On 2026-10-22 the filings stated 708 item links, from 302 8-K filings to 19
items, and 95,090 concept links, to 6,574 concepts. Both edge types are `raw`: the
filings state the links, and only the types come from the builder. The types
have a vocabulary of their own, `sec_codes`, because a type from
`sec_enrichment` would make both links `enrichment`. A day built before the
builder typed them has neither the edges nor the nodes.

A few facts' values become edges too. An extensible-enumeration fact's value
names a concept, and upstream writes it as that concept's URI in text, so it
matches the concept's node: on 2026-10-22, 133 facts linked to a concept
through `filings_XbrlFact --filings_hasValue--> sec_codes_XbrlConcept`.

### `facts/`

`(node_type, uri, predicate, predicate_name, value, is_numeric)` — every literal
a node other than a market snapshot carries, one row per value.

Long, not wide, because wide would mean about 150 tables: the median type here
holds two literal predicates, the widest (`filings_SECFiling`) holds 21,
and 119 of 155 types hold under a thousand nodes. A new source appears in this
table with no code change.

`predicate` is the full URI, which joins to `ontology_schema.json`;
`predicate_name` is the short name a query is written against. `is_numeric` is
per value: whether that value parses as a finite number.

**8-K items and XBRL concepts.** An item node carries its number in
`sec_codes_hasItemNumber`, and a concept node its name in
`sec_codes_hasConceptName`. Each also has an `rdfs_label`: `Item 2.02` for an
item, and the name again for a concept. Both are codes, so `is_numeric` is
false for `2.02` as it is for `us-gaap:Revenues`.

An item number is the SEC's own label for the kind of event an 8-K reports:

| Item | Meaning |
|---|---|
| 1.01 | entered a major agreement |
| 2.02 | results of operations: the quarterly or yearly earnings release |
| 5.02 | a director or officer left or joined, or an officer's pay changed |
| 7.01 | information shared under Regulation FD, often an investor presentation |
| 8.01 | other events |
| 9.01 | financial statements and exhibits attached |

A concept's name is `prefix:Name` without the taxonomy's year, the form an XBRL
dimension's axis and member text already uses. A standard taxonomy keeps its
usual prefix, read off the URI: `us-gaap`, `dei`, `srt`, `ecd`, `ffd`, `oef`,
`ifrs-full` and so on. There is one node per concept URI, so
`http://fasb.org/us-gaap/2025#Revenues` and
`http://fasb.org/us-gaap/2026#Revenues` are two nodes, both named
`us-gaap:Revenues`. A company's own concepts are all `ext:Name`, whichever
company defined them, so one `ext:` name can stand for two companies'
different concepts. On 2026-10-22 the 6,574 concepts had 6,203 names: 3,127
standard ones, 305 of them under more than one taxonomy year, and 3,076 `ext:`
ones.

### `entities/`

`(node_type, uri, text)` — one row per node that carries text, its text-bearing
values joined in predicate order.

What comes out is the text that exists. On 2026-09-09 that is 12,607 nodes
across 49 node types, mostly names and labels; of the 990 nodes with 300 or more
characters, 901 are weather alert descriptions. Rendering a node and its
neighbourhood into a real sentence is what would make a vector index over this
useful, and it is separate work. This repository writes the table and embeds
nothing; [Using the tables with an LLM](llm.md#embedding-entities) covers
embedding it.

### `snapshots/`

Market quotes, pivoted wide: `(node_type, uri, <one column per property>)`,
sorted by the underlying ticker.

Wide earns its keep here and nowhere else — two node types, 10.2M rows a day, 45
stable columns, 77.8% populated (measured 2026-09-17). Numeric properties are
`double` columns and the rest are strings, decided per property: a property is
numeric when more than half of its values parse as numbers. IDs are strings
however many of them parse: `market_quotes_cusip` holds each CUSIP exactly as
upstream wrote it, letters and leading zeros included. A snapshot missing a
property gets a null, not a dropped row.

**Quotes only, not everything in a market namespace.** Market enrichment mints
a handful of hub nodes — the GICS sector nodes, which carry a
`relationConfidence`, and the moneyness classes. They are neither big nor a
time series: eight sector nodes against 10,174,755 quotes on 2026-09-17. They
go where every other node goes, so their values are in `facts/` and their
triples in `graph/`. Pivoting them in here put a
`market_enrichment_relationConfidence` column on the table that was null on
every quote row.

The sort is what makes a ticker query cheap. There are 525 underlying tickers
and 19 snapshots a day, a median 13,224 rows per ticker, so a single-ticker
filter wants 0.14% of a day. Parquet prunes row groups on min/max statistics:
sorted, a 30-day ticker query reads a few hundred MB; unsorted, every ticker
appears in every row group and the same query reads all 39 GB.

**Prices are as quoted, and never adjusted.** A day is published once and never
rewritten, so a stock split shows up as the price changing scale overnight.
[`splits/`](#splits) says when, and by how much.

### `splits/`

`(ticker, ratio, shares_after, shares_before, split_date)`, one row per stock
split the upstream split feed lists for the day, sorted by ticker. It is not
built from the triples. The feed is read directly, as the constituents list is,
so no split is in `nodes/`, `edges/`, `graph/` or the `.pt`.

- **`split_date` is the last trading day at the old price.** The new price
  starts on the next trading day. Measured against the quotes for KLAC, DD,
  CRWD, MNST and APH in 2026: each changed scale on the next trading day.
- **The ratio is new shares to old.** `4:1` is `shares_after` 4 and
  `shares_before` 1, and an earlier price is adjusted by multiplying it by
  `shares_before / shares_after`. `ratio` keeps the feed's text, and both
  numbers are null when it does not parse, as with a bare `:`.
- **Every split in the market, not only quoted companies'.** In 2026 the feed
  listed 19 to 49 splits a month, about one a month on a company in the index.
  `ticker` is upper case, as `snapshots/` spells a symbol, so the two join on
  it.
- **An empty partition means no splits that day.** The partition is written
  whenever the feed was read, rows or not. A day with no `splits/` partition was
  not read: no location was set, the month's file was missing, or the file was
  last written before the day began, which means the feed did not run for that
  day. The run's log says which.
- **The feed can be wrong.** HON's 1:2 dated 2026-06-26 matches no price change:
  HON's last price stayed between 222 and 237 from 06-24 to 07-06. The table
  publishes what the feed says, and
  [a query](questions.md#a-split-in-the-price-series) can check a split against
  the price.

### `companyfacts/`

`(cik, entity_name, taxonomy, concept, unit, period_start, period_end, value, fy,
fp, form, accn, filed, status, first_filed, prior_value, property, length)`, one
row for each number a filing made that day reported for the first time or
changed, sorted by company, concept and period. It is read from the SEC company
facts history, one Parquet file per year, and not built from the triples, so no
row of it is in `nodes/`, `edges/`, `graph/` or the `.pt`.
[SEC company facts](sources.md#sec-company-facts) describes the feed.

- **A number is on the day it was filed.** `filed` is the partition's day. A
  filing reports earlier periods again beside the new one, and a number it
  repeats unchanged is left out, so each number is here once, on the day it was
  first filed. On 2026-08-04, the busiest day of 2026, that kept 11,919 of the
  21,573 rows filed.
- **`status` is `new` or `changed`.** `new` is the first time a number was filed
  for that company, concept, unit and period. `changed` is a later filing giving
  a different number for them, and `prior_value` holds the one before.
  `first_filed` is the day the first of them was filed.
- **`property` and `length` name the number plainly.** `property` is one of 27
  names such as `revenue`, `netIncome` or `epsDiluted`, so a query can ask for
  revenue without knowing each company's tag. `length` is `quarter`, `year` or
  `balance` (a balance sheet number, as of `period_end`), and empty for a period
  that is neither, such as six months to date. Concepts no property names leave
  both empty: 44,487 of the 358,654 rows kept for 2026 have a `property`. A 10-K
  reports the year, not its fourth quarter.
- **A company is its CIK.** `cik` is ten digits, the same as an issuer's
  `filings_hasIssuerCik` in `facts/`.
  [A company's numbers, as filed](questions.md#a-companys-numbers-as-filed)
  starts from a ticker.
- **An empty partition means nothing was filed that day.** Upstream rewrites the
  year's file at 23:15 Eastern, Monday to Saturday, adding what was filed that
  day, and leaves it as it is on a day nothing new was filed, so rows are picked
  by `filed` alone. The scheduled run starts at 1 AM Eastern, after that write.
  A day with no `companyfacts/` partition was not read: no location was set, the
  year's file was missing, or it could not be read. The run's log says which.
- **It starts on the first day a run reads the history.** Each day holds only
  that day's filings, and is published once, so a number filed before then, or
  added upstream later for an earlier day, is not in the tables.
- **The snapshot's facts are not here.** The SEC company facts snapshot restates
  every company's latest numbers each day for the `.pt`. In the tables they
  would repeat every day until a company files again, so no table holds a
  `companyfacts_CompanyFact` node, edge or value. Nor do they hold the period
  days only those facts were dated to, each a `temporal_SourceDay` and its
  `bls_enrichment_UnifiedDay`, which nothing else would point at: on 2026-10-05,
  213 of the 277 source days. A day a filing or a quote is dated to stays.

### `minute_quotes/`

`(ticker, capture_time, quote_time, trade_time, bid, ask, bid_size, ask_size,
last, mark, open, high, low, prev_close, volume, net_change,
net_percent_change)`, one row per stock per minute of the trading day, sorted by
ticker, then minute. It is read from the upstream minute feed, which polls the
index constituents' quotes once a minute and writes each poll as a Parquet
file named for its minute. It is not built from the triples, so no row of it is
in `nodes/`, `edges/`, `graph/` or the `.pt`.
[Questions the tables answer](questions.md#one-stock-minute-by-minute) has the
queries.

- **A full day is 391 minutes**, 9:30 AM to 4:00 PM Eastern, about 503 stocks
  each: about 196,000 rows. An early-close day ends with the 12:59 PM minute,
  210 minutes. No published day held the feed when this was written, so the
  sizes here come from a synthetic day of that shape.
- **Times are UTC, as text.** `capture_time` is the minute the poll was due,
  taken from the name of that minute's file. `quote_time` and `trade_time` are the times of the stock's last quote and last
  trade, which the feed gives in epoch milliseconds. All three read
  `YYYY-MM-DDTHH:MM:SS.mmmZ`, as `snapshots/` writes `market_quotes_captureTime`,
  so they compare as text. 10:31 AM Eastern is `14:31` UTC while daylight time is
  on and `15:31` the rest of the year.
- **`ticker` is spelled as in `snapshots/`.** Upper case, as
  `market_quotes_symbol` spells it, so the two join on it.
- **Prices are as quoted, and never adjusted**, as in `snapshots/`: `bid`, `ask`,
  `last`, `mark`, and the day's `open`, `high` and `low`. `prev_close` is the
  previous day's close, and `net_change` and `net_percent_change` are measured
  against it.
- **`volume` is the day's running total**, as the feed gives it. What traded in a
  minute is the difference from the minute before:
  `volume - lag(volume) OVER (PARTITION BY ticker, day ORDER BY capture_time)`.
- **A day is the feed's folder for that date.** The feed dates its folders in
  UTC, and the trading day falls inside one UTC date all year.
- **One row per stock per minute.** A stock that appears twice in a minute is
  kept once, the first time it is read, and the run logs how many it dropped. A
  minute whose poll failed has no file and no rows, and a minute whose poll
  partly failed has only some of the stocks. A file that cannot be read, or is
  not named for a minute, is left out and logged, and the rest of the day is
  kept.
- **A day with no `minute_quotes/` partition was not read:** no location was
  set, the day's folder held no files, the folder could not be listed, or no
  file in it could be read. The run's log says which. An empty partition means
  the files were read and held no rows.
- **The feed's raw JSON is not kept.** It is the bulk of each file and answers
  nothing a lookup asks.
- **One file a day, in row groups of about 1 MB.** Each row group holds a run of
  about 14 tickers, and its min and max let a reader after one ticker skip the
  rest. On the synthetic day that was 37 row groups and 8.4 MB, against 7.1 MB
  in one row group a reader would have to read whole.
- **It starts on the first day a run reads the feed.** Days before the feed
  began are not filled in.

### `housing/`

`(feed, zip_code, region_id, state, county, city, metro, period_end, value,
first_stored, base_date)`, one row for each figure the twelve housing feeds give
a ZIP code for a month or a week, sorted by feed, ZIP code, period and
`base_date`. It is read from the feeds' yearly Parquet files and not built from
the triples, so no row of it is in `nodes/`, `edges/`, `facts/`, `entities/`,
`graph/` or the `.pt`. [Housing market feeds](sources.md#housing-market-feeds)
describes the feeds, and
[Questions the tables answer](questions.md#one-zip-code-through-the-year) has
the queries.

`feed` says what `value` is. Every feed covers single-family homes and condos,
and `rent` apartments too:

| `feed` | Period | `value` |
|---|---|---|
| `home_value` | month | the typical value of a home in the middle third of values, in dollars |
| `home_value_forecast` | month | the forecast change in `home_value` from `base_date` to `period_end`, in percent |
| `rent` | month | the typical rent of a house, condo or apartment, in dollars a month |
| `sale_price` | month | the median sale price, in dollars |
| `asking_price` | month | the median asking price of the homes listed for sale, in dollars |
| `asking_price_weekly` | week | the same, by week |
| `for_sale` | month | how many homes were listed for sale |
| `for_sale_weekly` | week | the same, by week |
| `new_listings` | month | how many homes were newly listed |
| `price_cuts` | month | the share of listed homes whose price was cut, from 0 to 1 |
| `price_cuts_weekly` | week | the same, by week |
| `days_to_pending` | month | the median number of days from listing to a pending sale |

- **`zip_code` is text, with its leading zeros:** `02139`. Upstream writes it
  that way, and the run pads a shorter one with zeros, so every feed's ZIP codes
  match. 29,855 ZIP codes are in at least one feed. Not every feed covers every
  ZIP code: `home_value` covers 29,820 and `days_to_pending` 3,579, and a ZIP
  code a feed leaves out has no rows in it.
- **`period_end` is the period's last day.** A month is dated by its last day,
  `2026-10-31`, and a week by the Saturday it ends on, `2026-11-21`. The monthly
  feeds line up on it, and so do the weekly ones, but a week does not line up
  with a month.
- **A day holds the whole year so far.** Every day reads each feed's file for
  the day's year again, so its table repeats every period the files held that
  night, and the next day's adds what upstream stored since. On 2026-12-06 that
  was January to October for the monthly feeds, to September for `sale_price`,
  and the weeks to 2026-11-21. From January to March a day reads last year's
  file too, and holds last year's periods as well. So the newest day is enough
  for this year. A query across days sees each figure once per day. Keep each
  from its newest day, as
  [Written every day, deduplicated on read](#written-every-day-deduplicated-on-read)
  does for a URI, with `feed`, `zip_code`, `period_end` and `base_date` in place
  of `uri`.
- **Only the forecast has a `base_date`.** It is the month the forecast was
  made, dated by its last day, and `home_value_forecast` has a row for one,
  three and twelve months after it. Upstream files each row under the year it
  forecasts, so a day reads next year's file too, when there is one. On
  2026-12-04 the table held one forecast, made in October 2026: `base_date`
  2026-10-31, and `period_end` 2026-11-30, 2027-01-31 and 2027-10-31. Every other
  row's `base_date` is null.
- **A day holds periods after it.** A forecast is always about later periods.
  And a day built well after it, as a rebuilt day is, reads the files as they
  are then, so it holds every feed's later periods too. To read a day as it
  stood, keep the rows whose `period_end` is on or before the day, and keep a
  forecast by its `base_date`. Even then, a rebuilt day keeps figures that came
  out after it: a month's figures come out weeks after it ends, and on
  2026-12-06 the newest month was October. `first_stored` is the day upstream
  first stored a row, but it only tells from 2026-12-03 on: every row in the
  2026 files was first stored that day.
- **A name upstream left empty is null.** `metro` is null for a ZIP code outside
  any metro: 6,248 of the 29,820 in `home_value`. `city` is null on 528 rows.
  `state` is the two-letter code, such as `MA`, and `region_id` is upstream's own
  id for the ZIP code, as text.
- **Each figure once.** When upstream has stored a figure twice, for the same
  feed, ZIP code, period and `base_date`, the row stored first is kept, since
  upstream never replaces a stored value, and the run logs how many it dropped. A
  row with no ZIP code, no period end or no number is skipped and counted in the
  log. Neither happened on 2026-12-04.
- **A day with no `housing/` partition was not read:** no feeds were set, or
  none could be read. A feed with no file for the day's year or before, or a file
  that cannot be read, is left out and the other feeds are kept, so a day can
  hold fewer than twelve. The run's log says which. An empty partition means the
  files were read and held no rows.
- **One file a day, sorted by feed and ZIP code.** Its row groups hold about
  9,000 rows each, and their min and max let a reader after one ZIP code skip
  most of them: 297 of the 313 on 2026-12-04, a day of 2,869,869 rows in
  11.5 MB. The three weekly feeds are 63% of the rows and about 4 MB.
- **No older history.** Upstream's files go back to 1996 for `home_value`, and
  to 2008 or later for the others. A day reads its own year's files, and last
  year's only from January to March, so earlier years are in no day's table.
- **Nothing of it reaches the `.pt`.** The feeds become no node type, so the
  `.pt`'s class list and its `contract_digest` are the same with them or without.

### `graph/`

The non-snapshot subgraph as a [pyoxigraph](https://pyoxigraph.readthedocs.io/)
store, one per day — a directory, not a Parquet file.

`edges/` and `nodes/` answer a one-hop question well and a longer one
awkwardly. Every extra hop is one more join of `edges/` to `nodes/` on the same
`day`, and a path whose length is not known in advance needs a recursive query.
SPARQL states the whole path as one pattern instead. Speed is not the problem. On
2026-09-09 the two-hop traversal from weather alerts to the regions they affect,
and on to the BLS measurements for those regions, returned its 38,352 pairs in
0.05 s from a local copy of `edges/`, and in 10 ms from the store, which held
1,413,546 triples in 185 MB. The store also keeps what no table can: a triple
whose object is a URI nothing typed, such as a weather alert's severity, is in
`graph/` and nowhere else.

```python
import pyoxigraph

store = pyoxigraph.Store.read_only("graph/day=2026-09-10")
for row in store.query("""
    SELECT ?measurement WHERE {
      ?alert       <https://jefflevesque.com/ontology/bls/enrichment/affectsRegion> ?region .
      ?measurement <https://jefflevesque.com/ontology/bls/enrichment/hasRegion>     ?region
    }
"""):
    print(row["measurement"].value)
```

**The store is one day; the Parquet tables are every day.** A day's store is
about 185 MB, so 30 days of stores would be about 5.6 GB and a year about
68 GB. The store therefore supplements the tables rather than replacing them:
open one day's store for a multi-hop question about that day, and read `edges/`
and `nodes/` for anything spanning more.

**No snapshot enters it.** At the store's rate, about 131 bytes a triple, the
quotes' ~415M triples a day would be about 54 GB, and they are a time series of
numbers carrying one edge per snapshot — not a shape a triple store earns
anything on.

Market's *hub* nodes do, and that is the point of them: `EquitySector`
`relatedToEconomicSector` `EconomicSector` is how market reaches the economic
sectors, and a multi-hop question about that route is the kind of question the
store exists for. A handful of hubs costs the store nothing.

Market *terms* appear as well, which is different again. The statements about the
vocabulary — the derived `rdfs:subClassOf` hierarchy, the observed domains and
ranges, the provenance markers — have predicate and class URIs as their subjects
rather than entities, so they describe no source's data and belong to none of
them. They are the store's schema, a few hundred triples, and most of what makes
a SPARQL query over it worth writing.

The store holds the *enriched* frame's view of the data: literals are the plain
strings the loader converted them to, with their source datatypes already folded
in. It is the same view every other artifact in this pipeline is built from, and
not a re-serialization of the original RDF.

## The tables and the `.pt`

Both are built from the same enriched triples. Everything about how they differ
is here, so the sections above describe the tables alone.

- **Why the tables exist.** The rest of a published run is no easier to query.
  With its node index and 200 Parquet parts of triples a run comes to about
  95 GB, none of it filterable by ticker, by date or by meaning, and the graph's
  70.8 million edges are recoverable only by unpickling the `.pt`. The tables
  are the same data in shapes something can query, about 2.4 GB a day against
  94.9 GB for the run.
- **Coverage.** A run's `.pt`, and its `node_index/`, hold only the node types
  the run builds the `.pt` over, and the scheduled run leaves out NOAA weather,
  the interest rates, the SEC filings' XBRL facts and the concepts they measure,
  which only the facts link to. The tables ignore that setting and cover
  every source. NOAA is 0.05% of the nodes on 2026-09-09, shares nothing between
  days and has no edge to market, so it earns little in a graph neural network
  and still answers state-by-month questions in a table. The rates' 17 node
  types would not fit in the `.pt`'s class list, which is nearly full; see
  [Interest rates](sources.md#interest-rates).
- **A company's numbers.** The `.pt` takes them from the SEC company facts
  snapshot dated the day before its data day, as `companyfacts_CompanyFact`
  nodes: every company's latest numbers, every day. The tables take them from
  the history instead, in [`companyfacts/`](#companyfacts), each number on the
  day it was filed, and hold no `CompanyFact`.
  [SEC company facts](sources.md#sec-company-facts) says why.
- **Which day.** From schema 1.5, a `.pt`'s `build_metadata.day` names the
  tables partition it was built beside; see
  [Which date is which](outputs.md#which-date-is-which). Their counts agree per
  node type, and so do their ids. They differ by the build's
  `excluded_node_types`, which the tables keep, and by the
  `companyfacts_CompanyFact` nodes and the period days only they were dated to,
  which only the `.pt` holds. For 2026-09-24, each of the 151 node types in that day's `.pt` held the same
  count as that day's `nodes/`, and `nodes/` held 4,456 more nodes, all in the
  four NOAA types the build excluded.
- **`nodes/` against `node_index/`.** The same three columns, over every source
  rather than over the node types the `.pt` holds.
- **What counts as a number.** `is_numeric` in `facts/` uses the same test the
  feature extractor types the `.pt`'s numeric segment by, and `snapshots/` types
  its columns by the same majority rule, so the tables and the `.pt` agree. The
  exceptions are IDs and codes, listed in `spark_jobs/utils/spark_rdf_utils.py`.
  An ID, such as a CUSIP, a CIK or a ZIP code, is never a number in either
  table, and the `.pt` keeps its value out of the vector entirely. A code, such
  as a form type, a PPI item code, an 8-K item number or an XBRL concept name,
  is never a number either, but the `.pt` encodes it as a label: Form 4 and
  Form 144 are two forms, not two amounts.
- **Splits, the company facts history, the minute quotes and housing.**
  `splits/`, `companyfacts/`, `minute_quotes/` and `housing/` are in no `.pt`,
  and not in `graph/`. They are read from their feeds rather than built from the
  triples, so a run's graph is the same whether or not it read them.
- **Feature vectors stay in the `.pt`.** The dense node feature matrix is
  38.16 GB for the dominant type, of which 183 of 1024 dimensions vary per row.
- **Retention.** A run, with its `.pt`, is kept 21 days; each day of tables is
  kept a year.

## What is deliberately not here

- **A snapshot's literals in `facts/`, and snapshot subjects in `graph/`.**
  They are in `snapshots/` and in `edges/`. Market's sector and moneyness hub
  nodes are not snapshots and are in `facts/` and `graph/` like anything else.
- **The SEC company facts snapshot's facts.** Each day restates them; the
  numbers are in [`companyfacts/`](#companyfacts) once, on the day they were
  filed.
- **A triple whose object is a URI nothing typed.** It is no edge, and putting a
  dangling pointer in a `value` column would have consumers reading it as a name.
- **Anything that answers a question the data cannot.** See
  [Questions the tables answer](questions.md).
