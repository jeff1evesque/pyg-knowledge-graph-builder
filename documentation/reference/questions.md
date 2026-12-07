# Questions the Tables Answer

Each question below can be answered from the [query tables](tables.md). For
each one, this page gives the tables it reads, the path it follows from one kind
of node to the next, what the tables held on one real day, and how many days of
tables it needs. Every number is measured on the tables published for
**2026-09-09**, built by run `20260913T150428Z`: edge counts from
`edge_types/`, everything else from `nodes/`, `edges/`, `facts/`, `snapshots/`
and `graph/`.

None of these questions uses the `.pt` file.

## Before you start

### The tables, not the `.pt`

A run publishes two different things. This page uses only the first.

| | Query tables | PyG graph (`.pt`) |
|---|---|---|
| What it is | Ten Parquet tables and a triple store, `graph/`: the nodes, the edges between them, their values, the day's stock splits, the SEC numbers filed that day, the index constituents' quotes for every minute of the trading day, and each ZIP code's housing market figures | One PyTorch Geometric `HeteroData` file: a matrix of numbers per node type, and each edge as a pair of row numbers |
| What it is for | Looking things up and answering questions: SQL, SPARQL, or retrieval for an LLM | Training and running a graph neural network |
| Names, text and dates | Yes. Every row carries a URI, and `facts/`, `entities/` and `snapshots/` carry the values | No. A row is a position, and `node_index/` says which entity it is |
| Where | `<PYG_TABLES_ROOT>/<dataset>/<table>/day=YYYY-MM-DD/` | In the run's folder, as `<variant>/hetero_data_<variant>.pt` |
| Kept for | 365 days | 21 days, with its run |
| Covers | Every source the run read: BLS, SEC, market, NOAA weather and the interest rates, with company numbers from the SEC company facts history | Every source except NOAA weather, the interest rates and the SEC filings' XBRL facts, with company numbers from the SEC company facts snapshot — each build names the sources it holds in `graph_schema.json`'s `sources_in_graph` |

Weather is left out of the `.pt` on purpose and kept in the tables. NOAA is
0.05% of the nodes on 2026-09-09, shares nothing between days and has no edge to
market, so it earns little in a graph neural network, and it still answers
weather questions from a table. The same goes for the XBRL facts inside a 10-K
or 10-Q: the `.pt` takes every company's latest numbers from the SEC company
facts snapshot instead, and the tables take each number on the day it was filed
from its history; see [SEC company facts](sources.md#sec-company-facts). The
interest rates are in the tables only too, because the `.pt` has no room for
their node types; see [Interest rates](sources.md#interest-rates). Which
node types a `.pt` leaves out is set per run (`exclude_node_types` in its PyG
config), and the tables ignore that setting. A build says which sources it ended up with in
[`graph_schema.json`](outputs.md#what-the-graph-is-made-of)'s `sources_in_graph`
— read that rather than `sources` beside it, which is what the run read, weather
and rates included. [Query tables](tables.md) describes the tables, and
[Metadata files](outputs.md) describes the `.pt`.

### How far back you can ask

**A day's tables are kept for 365 days.** Nothing expires after one day. Each
run publishes the tables for the day its data was cut from, under
`day=YYYY-MM-DD`, and a [scheduled run](../operations/running-a-job.md#scheduled-runs)
publishes one day every day, so the history you can query grows by a day each
day, up to a year.

What one day's tables hold depends on the source:

| Source | One day's tables hold |
|---|---|
| SEC filings | the filings dated that day |
| SEC company facts | the numbers filed that day, each once, in `companyfacts/` |
| Market | that day's 19 snapshots, every 20 minutes from 9:40 AM to 3:40 PM ET |
| Minute quotes | that day's quotes for the index constituents, every minute from 9:30 AM to 4:00 PM ET, in `minute_quotes/` |
| Housing | each ZIP code's figures for every month or week of the year so far, and the home value forecasts, in `housing/` |
| NOAA | that day's weather alerts |
| BLS | every series with its own history; most run from January 2026 to July or August |

So a question about one day reads one `day=` partition, and a question about a
week reads seven. Across days, follow an entity by its URI: node ids are
renumbered every day, so they only join within a day. `graph/` is one store per
day, so a multi-hop question over several days opens several stores. Each
question below ends with the days it needs.

Days before the first published day can be built by running the pipeline for
them, as far back as each source's raw archive goes. Filings built that way
carry acceptance times; how far back the market and weather archives go has not
been measured.

### Asking with an LLM

The tables can be the retrieval side of retrieval-augmented generation (RAG)
with any LLM. Nothing in this repository calls an LLM, builds embeddings or
serves the tables. Your code queries the tables, writes the rows it gets back as
text, and gives that text and the question to the LLM you choose. Each
question on this page is the query half of that.
[Using the tables with an LLM](llm.md) works one through end to end.

The `.pt` is no use to an LLM: it holds numbers without names.

### Reading a path

Each question's path is a table of edge types, and each row is stored in
`edges/` exactly as written: **From** is `src_type`, **Edge** is `relation` and
**To** is `dst_type`. Every edge points from From to To. A path can still walk
an edge backwards. To go from a company to its option snapshots, take the
`OptionSnapshot`, `refersToCompany`, `UnifiedCompany` row and join on its To
side.

Names on this page are short. In the tables, each one carries the prefix of the
vocabulary it comes from:

| Prefix | Short names on this page |
|---|---|
| `market_quotes_` | `OptionSnapshot`, `EquitySnapshot`, and the `snapshots/` columns `strikePrice`, `mark`, `openInterest`, `volatility`, `captureTime`, `quoteTime` and `tradeTime` |
| `market_enrichment_` | `EquitySector`, `Moneyness`, `hasUnderlyingEquity`, `hasMoneyness`, `callSpreadWith`, `putSpreadWith`, `straddleWith`, `sharesSubIndustryWith`, `relatedToEconomicSector`, and `belongsToSector` from a snapshot |
| `bls_enrichment_` | `EconomicSector`, `GeographicRegion`, `refersToCompany`, `affectsRegion`, `hasRegion`, `leadsTo`, and `belongsToSector` from a company or a BLS series |
| `sec_enrichment_` | `UnifiedCompany`, `UnifiedPerson` |
| `filings_` | `SECFiling`, `Issuer`, `ReportingOwner`, `NonDerivativeTransaction`, `XbrlFact`, `hasIssuer`, `hasReportingOwner`, `hasNonDerivativeTransaction`, `hasXbrlFact`, and the `facts/` values `hasTransaction...`, `hasAcceptanceDateTime`, `hasFilingDate`, `hasReportingOwnerCik` and `hasBusiness...` |
| `weather_` | `WeatherAlert` |
| `cap_` | `Info`, `hasInfo` |
| `owl_` | `sameAs` |

So `OptionSnapshot` is `market_quotes_OptionSnapshot` in `nodes/` and `edges/`,
and `strikePrice` is the column `market_quotes_strikePrice`. A day's
`edge_types/` lists the full name of every edge type.

## The questions

### Everything about one ticker

*What do the tables hold about one company, starting from its ticker?*

Reads `edges/` and `nodes/`, with `snapshots/` for the quotes and `facts/` for
the filings' values.

| From | Edge | To | Edges on 2026-09-09 |
|---|---|---|---:|
| `OptionSnapshot` | `refersToCompany` | `UnifiedCompany` | 9,214,506 |
| `OptionSnapshot` | `hasUnderlyingEquity` | `EquitySnapshot` | 9,214,506 |
| `OptionSnapshot` | `belongsToSector` | `EquitySector` | 9,214,506 |
| `UnifiedCompany` | `belongsToSector` | `EconomicSector` | 1,508 |
| `Issuer` | `refersToCompany` | `UnifiedCompany` | 2,005 |
| `SECFiling` | `hasIssuer` | `Issuer` | 3,547 |
| `SECFiling` | `hasXbrlFact` | `XbrlFact` | 7,185 |
| `SECFiling` | `hasNonDerivativeTransaction` | `NonDerivativeTransaction` | 42 |

From one ticker this reaches the company's option chain, its underlying equity,
its GICS sector, its BLS economic sector, its filings, the XBRL facts inside
them and any insider trades they report. The day held 2,408 `UnifiedCompany`
nodes.

The ticker-to-company join is the part a consumer would otherwise have to
build, and `refersToCompany` is that join, already done. Market is not in
`graph/`, so this is a chain of one-hop joins over the same day's `edges/` and
`nodes/`. The numbers the company reported are in `companyfacts/`; see
[A company's numbers, as filed](#a-companys-numbers-as-filed).

**Days needed:** one.

### A company's numbers, as filed

*What revenue has Microsoft reported this year, and when did each number become
public?*

Reads `companyfacts/`, and `facts/`, `edges/` and `nodes/` to find the company
from its ticker.

`companyfacts/` is keyed by CIK, which a company's issuer carries as
`filings_hasIssuerCik`. From a ticker, take the company that carries it and the
issuer that refers to it, on any one day:

```sql
CREATE VIEW companyfacts AS FROM read_parquet('<root>/companyfacts/*/*.parquet', hive_partitioning = true);

WITH company AS (
  SELECT n.node_type, n.node_id
  FROM   facts f
  JOIN   nodes n ON n.day = f.day AND n.uri = f.uri
  WHERE  f.day = DATE '2026-10-05' AND n.day = DATE '2026-10-05'
    AND  f.predicate_name = 'bls_enrichment_ticker' AND f.value = 'MSFT'
), issuer AS (
  SELECT n.uri
  FROM   edges e
  JOIN   company c ON e.dst_type = c.node_type AND e.dst_id = c.node_id
  JOIN   nodes n   ON n.node_type = e.src_type AND n.node_id = e.src_id
  WHERE  e.day = DATE '2026-10-05' AND n.day = DATE '2026-10-05'
    AND  e.src_type = 'filings_Issuer' AND e.relation = 'bls_enrichment_refersToCompany'
)
SELECT DISTINCT f.value AS cik
FROM   facts f
JOIN   issuer i ON f.uri = i.uri
WHERE  f.day = DATE '2026-10-05' AND f.predicate_name = 'filings_hasIssuerCik';
```

Keep the day and `e.src_type` filters. `refersToCompany` also links each of a
day's option snapshots to its company, 9,214,506 of them on 2026-09-09, and a
query that joins before filtering builds every one: one run of this query
without the filters took over 100 GB of memory before it was stopped. With
them it answers `0000789019` in 0.05 s on a local copy of 2026-10-05.

Then the company's numbers, each on the day it was filed:

```sql
SELECT filed, form, fp, period_start, period_end, length, value, status, prior_value
FROM   companyfacts
WHERE  cik = '0000789019' AND property = 'revenue'
ORDER  BY filed, period_end;
```

No published day holds `companyfacts/` yet, so these are Microsoft's rows filed
in 2026 as the table keeps them, from the history upstream wrote on 2026-10-07:

| filed | form | fp | period | length | value |
|---|---|---|---|---|---:|
| 2026-01-28 | 10-Q | Q2 | 2025-07-01 to 2025-12-31 | | 158,946,000,000 |
| 2026-01-28 | 10-Q | Q2 | 2025-10-01 to 2025-12-31 | `quarter` | 81,273,000,000 |
| 2026-04-29 | 10-Q | Q3 | 2025-07-01 to 2026-03-31 | | 241,832,000,000 |
| 2026-04-29 | 10-Q | Q3 | 2026-01-01 to 2026-03-31 | `quarter` | 82,886,000,000 |
| 2026-07-29 | 10-K | FY | 2025-07-01 to 2026-06-30 | `year` | 331,839,000,000 |

Each number is there once. Those filings also reported earlier periods again,
such as the same quarter a year before, and those repeats are left out. An empty
`length` is a period that is neither a quarter nor a year, here six and nine
months to date. A 10-K reports the year and not its fourth quarter, so the
quarter to 2026-06-30 is the year less the nine months.

What it does not answer:

- **A number filed before the first day a run read the history.** Each day
  holds that day's filings only, so the table fills in from that day on.
- **Two companies by ticker.** On 2026-10-05 the route above reached 498 of the
  500 companies the history covers. The company nodes of Berkshire Hathaway
  (`BRK.B`) and Brown-Forman (`BF.B`) carry no ticker, so start from their CIKs,
  `0001067983` and `0000014693`.
- **A concept no property names.** 44,487 of the 358,654 rows kept for 2026 carry
  a `property`. For the rest, ask by `taxonomy` and `concept`, the company's own
  XBRL tag.

**Days needed:** every day in the window. A number is published only on the day
it was filed, so a year of revenue takes a year of `companyfacts/` partitions.
A day with no partition was not read, so a series cannot vouch for it.

### Insider disclosure against the peer group

*An officer of a chip maker reports a trade on a Form 4. Did the option chains
of its sub-industry peers move differently from its own?*

Reads `edges/`, `nodes/`, `facts/` and `snapshots/`.

| From | Edge | To |
|---|---|---|
| `SECFiling` (the Form 4) | `hasIssuer` | `Issuer` |
| `Issuer` | `refersToCompany` | `UnifiedCompany` |
| `SECFiling` (the Form 4) | `hasReportingOwner` | `ReportingOwner` |
| `SECFiling` (the Form 4) | `hasNonDerivativeTransaction` | `NonDerivativeTransaction` |
| `UnifiedCompany` | `sharesSubIndustryWith` | `UnifiedCompany` |
| `OptionSnapshot` | `refersToCompany` | `UnifiedCompany` |

The form names its issuer, the issuer is a company, the company has peers, and
every company's option snapshots point at it. The trade itself is in `facts/`,
on the `NonDerivativeTransaction`: `hasTransactionAcquiredDisposedCode` (A or
D), `hasTransactionShares`, `hasTransactionPricePerShare` and
`hasTransactionDate`.

What 2026-09-09 held:

- **The peer group is real and fully quoted.** NVDA reaches 13 peers through
  `sharesSubIndustryWith`, every one with option snapshots: ADI, AMD, AVGO,
  FSLR, INTC, MCHP, MPWR, MRVL, NXPI, ON, QCOM, SWKS and TXN. The grouping is
  GICS's and is taken as given, which is why First Solar is in it. Equipment
  makers are a separate sub-industry (AMAT, KLAC, LRCX, Q and TER), so they are
  not peers under this edge.
- **Each pair is stored once.** None of the 1,424 `sharesSubIndustryWith` edges
  has a reverse edge, so a company's peers are on both sides of it: look for
  the company as From and as To.
- **The issuer resolves from the form itself.** 537 of the day's 553 ownership
  forms (Forms 3, 4 and 5 and their amendments) name an issuer with a trading
  symbol. On the 58 forms that carry a reporting owner, the owner's own CIK is
  also a `hasIssuer` target, so join through the issuer that has the symbol.
- **Trade details are the limit.** Only 58 of the 553 forms carry a reporting
  owner, and 44 filings carry 63 transactions between them. Of the 60 ownership
  forms about a quoted company, one carries a trade: a sale of 2,000 KEYS shares
  at $326.10, dated 2026-09-04.

**Days needed:** one, for the question as asked. Following the peers' chains
over the days after the trade needs those days' tables too.

### One director, several boards

*Did one director trade at two of their own companies in the same week?*

Reads `edges/`, `nodes/` and `facts/`.

| From | Edge | To |
|---|---|---|
| `SECFiling` (a Form 4) | `hasReportingOwner` | `ReportingOwner` |
| `SECFiling` (a Form 4) | `hasIssuer` | `Issuer` |
| `Issuer` | `refersToCompany` | `UnifiedCompany` |
| `UnifiedPerson` | `sameAs` | `ReportingOwner` |

The owner's CIK is `hasReportingOwnerCik`, in `facts/`. A `UnifiedPerson` is one
person, with the URI `Person_{CIK}`: the SEC linker
(`enrichment/intra_source/sec_linker.py`) mints one when the same CIK appears on
more than one reporting-owner node, with a `sameAs` edge to each of them.

This one needs no market data, so it is not limited to the 93 companies both
sides share. It is also a question no single-source API answers, because it
needs one person's identity across filings.

What 2026-09-09 held: 54 reporting owners, each on one company's filings, so no
multi-board case and no `Person_{CIK}` node. Owner coverage bounds it too: 58 of
553 ownership forms carry an owner at all.

**Days needed:** seven, for "the same week", since each day's tables hold that
day's filings.

### The insider price against the option surface

*Did the insider sell into strikes the market had already crowded?*

Reads `edges/`, `nodes/`, `facts/` and `snapshots/`.

| From | Edge | To |
|---|---|---|
| `SECFiling` (a Form 4) | `hasNonDerivativeTransaction` | `NonDerivativeTransaction` |
| `SECFiling` (a Form 4) | `hasIssuer` | `Issuer` |
| `Issuer` | `refersToCompany` | `UnifiedCompany` |
| `OptionSnapshot` | `refersToCompany` | `UnifiedCompany` |
| `OptionSnapshot` | `hasMoneyness` | `Moneyness`: `AtTheMoney`, `InTheMoney` or `OutOfTheMoney` |

The trade's `hasTransactionPricePerShare` and `hasTransactionDate` are in
`facts/`. Each snapshot's `strikePrice`, `mark`, `openInterest` and `volatility`
are columns of `snapshots/`.

What 2026-09-09 held: one priced trade on a quoted company, the KEYS sale above.

**The two sides are not the same day.** A Form 4 reports a trade already made.
The day's 63 transactions are dated 2026-08-27 to 2026-09-08 and none is dated
2026-09-09, so every trade predates the snapshots published with it. Against the
same day's chain, the KEYS sale is compared with the market five days later.

**Days needed:** the day the form was filed, for the trade, and the day of the
trade, for the option chain it should be compared with.

### Weather against regional economics

*Which BLS series cover the states a severe weather alert hit?*

Reads `graph/`, because the severity is only there. Without the severity, the
same path runs over `edges/` and `nodes/`.

| From | Edge | To |
|---|---|---|
| `WeatherAlert` | `affectsRegion` | `GeographicRegion` |
| a BLS series, such as a state's labor force | `hasRegion` | `GeographicRegion` |
| `WeatherAlert` | `hasInfo` | `Info` |

The severity is one more hop, from the `Info` through `hasSeverity` to `Minor`,
`Moderate`, `Severe` or `Extreme`, and it is in `graph/` only.

What 2026-09-09 held: 902 alerts. 361 of them reach 43 of the 50 state regions
through 454 `affectsRegion` edges, and those states carry 3,620 BLS
measurements, mostly state labor-force and employment series. Severity splits
into Minor 527, Moderate 254, Severe 106, Extreme 3 and unknown 12. The 92
severe or extreme alerts that reach a state cover 2,203 measurements.

**Severity is in `graph/` only.** It points at a URI no source types, so it is
neither an edge nor a fact and appears in no table. The filtered question is a
query against the store. `graph/` is a directory rather than Parquet, so copy
the day to local disk first:

```bash
aws s3 sync <PYG_TABLES_ROOT>/<dataset>/graph/day=2026-09-09/ graph/day=2026-09-09/
```

```python
import pyoxigraph

store = pyoxigraph.Store.read_only("graph/day=2026-09-09")
for row in store.query("""
    PREFIX cap: <https://jefflevesque.com/ontology/noaa/cap-model/>
    PREFIX bls: <https://jefflevesque.com/ontology/bls/>
    SELECT DISTINCT ?measurement WHERE {
      ?alert cap:hasInfo ?info .
      ?info  cap:hasSeverity ?severity .
      FILTER(?severity IN (cap:Severe, cap:Extreme))
      ?alert       bls:affectsRegion ?region .
      ?measurement bls:hasRegion     ?region
    }
"""):
    print(row["measurement"].value)
```

Counted, that query returns 2,203 measurements in 8 ms. Without the severity
filter the same two hops give 38,352 pairs, in 10 ms from `graph/` and in
0.05 s from a local copy of `edges/`.

**Days needed:** one. Alerts share no nodes between days, so weather over time
needs one day's tables per day. Each BLS series carries its own history.

### Filings against the market clock

*Where does each filing fall against the day's option snapshots?*

Reads `edges/`, `nodes/`, `facts/` and `snapshots/`.

| From | Edge | To |
|---|---|---|
| `SECFiling` | `hasIssuer` | `Issuer` |
| `Issuer` | `refersToCompany` | `UnifiedCompany` |
| `OptionSnapshot` | `refersToCompany` | `UnifiedCompany` |

**Both sides carry a clock time.** 2,402 of the day's 2,403 filings carry
`hasAcceptanceDateTime`, to the second, in `facts/`. Snapshots carry
`captureTime`: 19 a day, every 20 minutes from 9:40 AM to 3:40 PM ET, with
`quoteTime` and `tradeTime` in epoch milliseconds, in `snapshots/`.

`hasFilingDate` is not the clock. It has one value for the whole day, and EDGAR
dates a late filing to the next business day, so the filings dated 2026-09-09
were accepted between 5:31 PM ET on 2026-09-08 and 9:55 PM ET on 2026-09-09.

Acceptance times are not limited to new days. Upstream added them to its whole
stored filing history on 2026-09-12, so any day built after that carries them,
however old the day. Run `20260910T214553Z` read this same day before then and
found no clock time on any filing.

When the day's filings were accepted (ET):

| window | all filings | filings on quoted companies |
|---|---:|---:|
| before the 9:30 open, including the evening before | 534 | 54 |
| 9:30 to the first snapshot | 19 | 9 |
| between the first and last snapshot | 739 | 237 |
| last snapshot to the 4:00 close | 65 | 14 |
| 4:00 to 5:30 PM | 805 | 144 |
| after 5:30 PM | 240 | 29 |

What that makes askable on one day:

- *What did the option chain do in the snapshot after a filing, against the
  snapshot before it?* 237 filings from 23 quoted companies sit between two
  snapshots.
- *Did a filing land before or after the close?* 1,045 of the day's filings
  were accepted after 4:00 PM.
- *Which filings land while EDGAR is open and the market is not?* A filing
  outside the snapshot window lacks a snapshot before or after it that day, so
  it has to be left out rather than matched to the nearest one.

What the clock does not buy:

- **Anything finer than the snapshots.** They are 20 minutes apart, so two
  filings inside one interval cannot be told apart. Stocks have a quote every
  minute in `minute_quotes/`; see
  [The minutes after a release](#the-minutes-after-a-release).
- **Cause.** "The chain moved in the next snapshot" fits the filing moving it
  and both reacting to something else equally well.
- **BLS.** BLS carries no clock time, so this is a filings-and-market question.

**The overlap is 93 companies, and that is a ceiling.** Market quotes 499 equity
symbols, which resolve to 496 companies (FOX and FOXA, GOOG and GOOGL, NWS and
NWSA each share one). The filings name 2,005 `UnifiedCompany` nodes, insiders
named as issuers on ownership forms among them, and 93 are also quoted. Every
quoted symbol already resolves, so no ticker map raises the overlap; only the
list of quoted symbols bounds it.

The cross-sectional form needs no clock: *did the 93 companies that filed show
different option volume or implied vol than the 403 quoted companies that did
not?*

**Days needed:** one.

### Option structure, already computed

*Which at-the-money straddles on energy names have implied vol above their
sector's?*

Reads `edges/`, `nodes/` and `snapshots/`.

| From | Edge | To | Edges on 2026-09-09 |
|---|---|---|---:|
| `OptionSnapshot` | `callSpreadWith` | `OptionSnapshot` | 4,551,393 |
| `OptionSnapshot` | `putSpreadWith` | `OptionSnapshot` | 4,551,393 |
| `OptionSnapshot` | `straddleWith` | `OptionSnapshot` | 4,658,496 |
| `OptionSnapshot` | `hasMoneyness` | `Moneyness` | 9,317,030 |
| `OptionSnapshot` | `belongsToSector` | `EquitySector` | 9,214,506 |

The pipeline derives the spread and straddle pairings as edges, and
`hasMoneyness` points into 3 `Moneyness` nodes. The pairing, the moneyness
bucket and the sector are all edges. Comparing implied vol with the sector's is
still an aggregate over `snapshots/` (`volatility`) at query time.

**Days needed:** one.

### Sectors where the three sources meet

*Which economic sectors can one question about BLS, filings and market data
cover?*

Reads `edges/` and `nodes/`.

Company joins stop at 93. Sector joins do not, because all three sources reach
the BLS `EconomicSector` nodes, each by its own route:

| Source | From | Edge | To | Sectors reached |
|---|---|---|---|---:|
| BLS | a BLS series | `belongsToSector` | `EconomicSector` | 25 |
| filings | `UnifiedCompany`, from its SIC code | `belongsToSector` | `EconomicSector` | 7 |
| market | `EquitySector` | `relatedToEconomicSector` | `EconomicSector` | 15 |

A snapshot reaches its `EquitySector` through `belongsToSector` first.

All three reach six: ConstructionTrades, Financial, Manufacturing,
NaturalResources, Retail and Transportation. The market route is a similarity
link rather than membership, so a rollup that unions the routes mixes two kinds
of claim.

**Days needed:** one, for one month. BLS is monthly, so a three-source question
resolves at the month, and a year of days gives about twelve points.

### A split in the price series

*Did a quoted company split its stock in the window, and what is its price
series adjusted for the split?*

Reads `splits/` and `snapshots/`.

`snapshots/` keeps prices as quoted, so a split shows up as the price changing
scale overnight. `splits/` says when, and by how much. `split_date` is the last
trading day at the old price, and a price on or before it is adjusted by
multiplying it by `shares_before / shares_after`. A price takes every split on
or after its own day:

```sql
CREATE VIEW splits    AS FROM read_parquet('<root>/splits/*/*.parquet',    hive_partitioning = true);
CREATE VIEW snapshots AS FROM read_parquet('<root>/snapshots/*/*.parquet', hive_partitioning = true);

SELECT q.day, q.market_quotes_captureTime AS captured, q.market_quotes_lastPrice AS price,
       q.market_quotes_lastPrice * coalesce((
         SELECT product(s.shares_before / s.shares_after)
         FROM   splits s
         WHERE  s.ticker = q.market_quotes_symbol AND s.split_date >= q.day
       ), 1) AS adjusted
FROM   snapshots q
WHERE  q.node_type = 'market_quotes_EquitySnapshot' AND q.market_quotes_symbol = 'APH'
ORDER  BY captured;
```

The feed can be wrong, so a split is worth checking against the price. The
day's last price on `split_date` and on the next trading day should differ by
the ratio. `unexplained` is what is left of the move once the ratio is taken
out, near 1 when the split accounts for it:

```sql
WITH last AS (
  SELECT market_quotes_symbol AS ticker, day,
         arg_max(market_quotes_lastPrice, market_quotes_captureTime) AS price
  FROM   snapshots
  WHERE  node_type = 'market_quotes_EquitySnapshot'
  GROUP  BY ALL
)
SELECT s.ticker, s.ratio, s.split_date,
       d0.price AS on_split_date, d1.price AS next_day,
       round(d1.price / d0.price * s.shares_after / s.shares_before, 2) AS unexplained
FROM   splits s
JOIN   last d0 ON d0.ticker = s.ticker AND d0.day = s.split_date
JOIN   last d1 ON d1.ticker = s.ticker
             AND d1.day = (SELECT min(day) FROM last l
                           WHERE l.ticker = s.ticker AND l.day > s.split_date);
```

No published day holds a quoted company's split yet, so these numbers come from
the quote files upstream, one midday snapshot a day. APH's 2:1 dated 2026-09-02
went from 158.50 to 80.76, an `unexplained` of 1.02. HON's 1:2 dated 2026-06-26
went from 228.13 to 236.60, an `unexplained` of 0.52: the feed lists a split the
price never made.

Most rows are not about quoted companies. The feed covers the whole market, 19
to 49 splits a month in 2026, and about one a month is on a company in the
index. A split on a ticker `snapshots/` does not carry joins to nothing.

**Days needed:** every day in the window. A split is published only on its own
day, so adjusting a price takes every `splits/` partition from the price's day
to the end of the window. A day with no partition was not read, so an adjusted
series cannot vouch for it.

### One stock, minute by minute

*What did AAPL's bid, ask and price do from 10:00 to 10:30 AM, and how much
traded each minute?*

Reads `minute_quotes/`.

No published day held minute quotes when this question and the four after it
were written, so they give no counts from the tables. Their queries were run
in DuckDB against a synthetic day of the table's shape. `capture_time` is UTC,
so the view adds `et`, the same time in Eastern, which all five use:

```sql
CREATE VIEW minutes AS
SELECT *, timezone('America/New_York', capture_time::TIMESTAMPTZ) AS et
FROM   read_parquet('<root>/minute_quotes/*/*.parquet', hive_partitioning = true);

SELECT strftime(et, '%H:%M') AS minute, bid, ask, last,
       volume - lag(volume) OVER (ORDER BY et) AS traded
FROM   minutes
WHERE  day = DATE '2026-10-28' AND ticker = 'AAPL'
QUALIFY et::TIME BETWEEN TIME '10:00' AND TIME '10:30'
ORDER  BY et;
```

`volume` is the day's running total, so what traded in a minute is the
difference from the minute before. `QUALIFY` picks the 31 minutes after that
difference is taken, so 10:00 gets its own from 9:59.

**Days needed:** one.

### Every stock at one minute

*What were every stock's bid and ask at 10:31 AM?*

Reads `minute_quotes/`, through the `minutes` view above.

```sql
SELECT ticker, bid, ask, last, mark
FROM   minutes
WHERE  day = DATE '2026-10-28' AND strftime(et, '%H:%M') = '10:31'
ORDER  BY ticker;
```

A full day has a row for each of about 503 stocks at each minute. A stock the
minute's poll did not return has no row for it.

**Days needed:** one.

### When a stock's spread was widest

*At which minutes was AAPL's bid-ask spread widest for its price?*

Reads `minute_quotes/`, through the `minutes` view.

```sql
SELECT strftime(et, '%H:%M') AS minute, bid, ask,
       round((ask - bid) / ((ask + bid) / 2) * 10000, 1) AS spread_bp
FROM   minutes
WHERE  day = DATE '2026-10-28' AND ticker = 'AAPL' AND bid > 0 AND ask >= bid
ORDER  BY spread_bp DESC, minute
LIMIT  5;
```

The spread is in basis points of the midpoint, so stocks at different prices
compare. For the widest spreads among every stock at one minute, such as
3:55 PM, drop the ticker and keep the minute, as in the question before. A
quote with no bid, or with its ask below its bid, is left out.

**Days needed:** one.

### The stocks most up five minutes after the open

*Which stocks rose most from their opening price to 9:35 AM?*

Reads `minute_quotes/`, through the `minutes` view.

```sql
SELECT ticker, open, last, round((last / open - 1) * 100, 2) AS pct_since_open
FROM   minutes
WHERE  day = DATE '2026-10-28' AND strftime(et, '%H:%M') = '09:35' AND open > 0
ORDER  BY pct_since_open DESC
LIMIT  10;
```

`open` is the day's opening price, as the 9:35 row carries it. The 9:30 row is
the poll at the opening bell, which can come before a stock's first trade, so
it is not the start. `net_percent_change` measures from the previous close
instead, the overnight move included.

**Days needed:** one.

### The minutes after a release

*How did each stock move in the 15 minutes after a 10:00 AM release, and what
did a company's quote do after one of its filings?*

Reads `minute_quotes/`, through the `minutes` view, and for a filing also
`facts/`, `edges/` and `nodes/`.

For a release at a known time, such as an economic report at 10:00, compare
each stock's midpoint the minute before it with the minute you want:

```sql
SELECT ticker,
       any_value(mark) FILTER (strftime(et, '%H:%M') = '09:59') AS at_0959,
       any_value(mark) FILTER (strftime(et, '%H:%M') = '10:15') AS at_1015,
       round((at_1015 / at_0959 - 1) * 100, 2) AS pct
FROM   minutes
WHERE  day = DATE '2026-10-28'
GROUP  BY ticker
ORDER  BY abs(pct) DESC
LIMIT  10;
```

A filing carries its own release time. `filings_hasAcceptanceDateTime` in
`facts/` is when EDGAR accepted it, to the second, and the `Issuer` it points at
carries its ticker as `filings_hasIssuerTradingSymbol`. This lists a quoted
company's minutes from the one before each of its filings to 15 after:

```sql
WITH accepted AS (
  SELECT uri AS filing, value::TIMESTAMPTZ AS accepted
  FROM   facts
  WHERE  day = DATE '2026-10-28' AND predicate_name = 'filings_hasAcceptanceDateTime'
), form AS (
  SELECT uri AS filing, value AS form
  FROM   facts
  WHERE  day = DATE '2026-10-28' AND predicate_name = 'filings_hasSubmissionType'
), ticker AS (
  SELECT f.uri AS filing, s.value AS ticker
  FROM   edges e
  JOIN   nodes f ON f.day = e.day AND f.node_type = 'filings_SECFiling' AND f.node_id = e.src_id
  JOIN   nodes i ON i.day = e.day AND i.node_type = 'filings_Issuer'    AND i.node_id = e.dst_id
  JOIN   facts s ON s.day = e.day AND s.uri = i.uri
              AND s.predicate_name = 'filings_hasIssuerTradingSymbol'
  WHERE  e.day = DATE '2026-10-28' AND e.relation = 'filings_hasIssuer'
)
SELECT t.ticker, f.form,
       strftime(timezone('America/New_York', a.accepted), '%H:%M:%S') AS accepted_et,
       strftime(m.et, '%H:%M') AS minute, m.mark
FROM   accepted a
JOIN   form f USING (filing)
JOIN   ticker t USING (filing)
JOIN   minutes m ON m.day = DATE '2026-10-28' AND m.ticker = t.ticker
             AND m.capture_time::TIMESTAMPTZ BETWEEN a.accepted - INTERVAL 1 MINUTE
                                                 AND a.accepted + INTERVAL 15 MINUTE
WHERE  f.form NOT IN ('424B2', 'FWP')
ORDER  BY t.ticker, a.accepted, m.et;
```

Name the node types in the joins to `nodes/`, as above. Joined on
`e.src_type` and `e.dst_type` instead, DuckDB cannot skip the day's quote
nodes: on 2026-10-26 that version ran for minutes and used 98 GB of memory
before it was stopped. This one took under a second on a local copy of the
day.

Most filings in market hours are routine. On 2026-10-26, 218 filings on
companies in the index were accepted between 9:30 AM and 4:00 PM Eastern: 182
424B2 and 11 FWP, prospectuses for notes a bank sells, 24 insider forms 3, 4 and
144, and one PX14A6G. None was an 8-K. The query leaves the prospectuses out.

What the minutes do not buy:

- **Anything finer than a minute.** For a filing accepted at 11:03:11, the
  11:03 row was polled before it and the 11:04 row is the first after.
- **A share class's filings.** Filings spell a share class with a hyphen, such
  as `UHAL-B`, and the quotes with a slash, as in `BRK/B`, so those filings
  join to no minutes.
- **Cause.** A move after a filing fits the filing moving it and both reacting
  to something else equally well.

**Days needed:** one per release day.

### One ZIP code through the year

*How did home values, rents, the homes for sale and price cuts move in ZIP code
02139 this year?*

Reads `housing/`.

No published day held `housing/` when this question and the two after it were
written. Their queries were run in DuckDB against a `housing/` partition for
2026-12-04, written by the job's own code from the feeds' files as they were on
2026-12-06, and their numbers come from it. All three use this view:

```sql
CREATE VIEW housing AS
FROM read_parquet('<root>/housing/*/*.parquet', hive_partitioning = true);

SELECT period_end,
       round(any_value(value) FILTER (feed = 'home_value'))          AS home_value,
       round(any_value(value) FILTER (feed = 'rent'))                AS rent,
       any_value(value) FILTER (feed = 'for_sale')                   AS for_sale,
       round(any_value(value) FILTER (feed = 'price_cuts') * 100, 1) AS pct_cut
FROM   housing
WHERE  day = DATE '2026-12-04' AND zip_code = '02139'
  AND  feed IN ('home_value', 'rent', 'for_sale', 'price_cuts')
GROUP  BY period_end
ORDER  BY period_end;
```

A ZIP code is text, so `'02139'` keeps its leading zero. Every monthly feed
dates a month by its last day, so the four feeds line up on `period_end`. In
Cambridge, 02139, the typical home value rose from $975,707 in January to
$1,015,551 in July and fell back to $992,745 in October, and the typical rent
rose from $3,139 to $3,527 in May. Each feed means something different by
`value`; [`housing/`](tables.md#housing) lists them. Not every feed covers every
ZIP code: 02139 has no `sale_price` or `days_to_pending` rows.

The weekly feeds date each week by the Saturday it ends on, so they do not line
up with the months. Read them on their own.

**Days needed:** one, the newest. Every day holds each feed's whole year so far,
so the newest day has the year. Last year's periods are in last year's days, and
in this year's to the end of March.

### A metro's home value forecast

*Which ZIP codes around Boston are forecast to gain the most value over the next
year?*

Reads `housing/`, through the `housing` view above.

```sql
SELECT f.zip_code, f.city, round(h.value) AS home_value, f.value AS pct_12_months
FROM   housing f
JOIN   housing h ON h.day = f.day AND h.feed = 'home_value'
              AND h.zip_code = f.zip_code AND h.period_end = f.base_date
WHERE  f.day = DATE '2026-12-04' AND f.feed = 'home_value_forecast'
  AND  f.metro = 'Boston-Cambridge-Newton, MA-NH'
  AND  f.period_end = last_day(f.base_date + INTERVAL 12 MONTH)
ORDER  BY pct_12_months DESC, f.zip_code
LIMIT  5;
```

A forecast's `base_date` is the month it was made, dated by its last day. It has
a row for one, three and twelve months after that, and each row's `value` is the
forecast change in the typical home value by then, in percent. So the
twelve-month row is the one whose `period_end` is twelve months after
`base_date`, and the value it starts from is `home_value`'s for `base_date`.

On 2026-12-04 the only forecast was made in October 2026. For the median ZIP
code it forecast no change by November, 0.3% by January 2027 and 1.3% by
October 2027. Around Boston it covered 274 ZIP codes, and New Castle, 03854,
led at 2.4% on a typical value of $2,569,038.

A forecast is about periods after the day. To ask what was known on a day, keep
a forecast by its `base_date`, not its `period_end`.

**Days needed:** one.

### Where sellers are cutting prices

*In which metros did the most listings take a price cut in the latest week?*

Reads `housing/`, through the `housing` view.

```sql
SELECT coalesce(metro, '(no metro)') AS metro, count(*) AS zips,
       round(median(value) * 100, 1) AS pct_cut
FROM   housing
WHERE  day = DATE '2026-12-04' AND feed = 'price_cuts_weekly'
  AND  period_end = DATE '2026-11-21'
GROUP  BY ALL
HAVING count(*) >= 50
ORDER  BY pct_cut DESC, metro
LIMIT  8;
```

`value` is a share from 0 to 1, so the query turns it into a percent. A metro's
`pct_cut` is the median of its ZIP codes' shares, so a small ZIP code counts as
much as a big one. In the week to 2026-11-21, 42 metros had 50 ZIP codes or more
in the feed, and Columbus, OH led them at 12.5%: in at least half of its 61 ZIP
codes, 12.5% or more of the listings had a price cut. A ZIP code outside any
metro has a null `metro`, so `coalesce` gives those a group of their own: 986
of the week's 11,907 ZIP codes, at 4.1%.

**Days needed:** one.

## What the tables do not answer

Stated plainly so nobody builds a product promise on it.

- **Macro or weather data against one company's price.** BLS reaches market
  through 570 `leadsTo` edges into equity sectors, and through the calendar.
  NOAA has no edge to market at all and shares only the calendar day. Sector
  grain works (above), but a sector-level association is not a company-level
  one.
- **Housing against anything else.** `housing/` is not part of the graph. No ZIP
  code is a node, so nothing in the tables links one to a BLS region, a weather
  alert or a company.
- **Where a company's assets are.** Filings carry `hasBusinessState` (2,221 of
  2,403), `hasBusinessLocation` (1,872) and `hasEntityIncorporationState`
  (1,753) in `facts/`, and no enrichment step reads them yet. They are stated
  per filing, and ownership forms name the insider as well as the company, so a
  headquarters should come from a company's own filings; that gives 38 of the
  496 quoted companies on this day. No source here carries facility locations,
  so regional exposure can be approximated by headquarters but not measured.
- **Search over prose.** `entities/` holds text for 12,607 nodes across 49 node
  types, mostly names and labels. Of the 990 nodes with 300 or more characters,
  901 are weather alert descriptions. An embedding index over it finds a node by
  name, not an answer to a question.
