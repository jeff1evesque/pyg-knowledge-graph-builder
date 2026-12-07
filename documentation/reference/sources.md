# Data Sources

The pipeline ingests RDF from five sources: BLS economic series, SEC filings,
intraday market snapshots, NOAA weather alerts, and interest rates. One mapper
is written per published table, and the chart below is all 101 of them for the
first four sources — hover a bar for the category behind it. The rates are
seven feeds, described under [Interest rates](#interest-rates).

<div>
<svg viewBox="0 0 780 296" xmlns="http://www.w3.org/2000/svg" role="img"
     aria-labelledby="srcTitle srcDesc"
     style="width:100%;height:auto;display:block;margin:1.2rem auto">
  <title id="srcTitle">Mappers per source</title>
  <desc id="srcDesc">101 mappers across four sources. BLS is ten
    categories holding 97 published tables between them: EMPSIT 27, JOLTS 15,
    ECI 14, XIMPIM 11, CPI 8, PPI 7, WKYENG 6, METRO 4, LAUS 3, REALER 2. SEC
    contributes two, filings and the companyfacts snapshot, and market quotes
    and NOAA alerts one each.</desc>

  <style>
    .cap  { font: 600 11px var(--md-text-font-family, system-ui, sans-serif);
            fill: var(--md-default-fg-color--light, #5a5a5a);
            letter-spacing: .07em; }
    .lbl  { font: 600 11px var(--md-text-font-family, system-ui, sans-serif);
            fill: var(--md-default-fg-color, #1a1a1a); }
    .sub  { font: 400 10.5px var(--md-text-font-family, system-ui, sans-serif);
            fill: var(--md-default-fg-color--light, #5a5a5a); }
    .val  { font: 600 10.5px var(--md-text-font-family, system-ui, sans-serif);
            fill: var(--md-default-fg-color, #1a1a1a); text-anchor: middle; }
    .tick { font: 600 10px var(--md-text-font-family, system-ui, sans-serif);
            fill: var(--md-default-fg-color--light, #5a5a5a);
            text-anchor: middle; }
    .frame { fill: transparent; pointer-events: all;
             stroke: var(--md-default-fg-color--lightest, #d8d8dc);
             transition: stroke 120ms; }
    .axis { stroke: var(--md-default-fg-color--lightest, #d8d8dc); }
    .bar  { fill: var(--md-primary-fg-color--light, #5d6cc0);
            transition: fill 120ms; }
    .hit  { fill: transparent; pointer-events: all; }
    .lead { stroke: var(--md-accent-fg-color, #526cfe); stroke-dasharray: 3 3;
            opacity: 0; transition: opacity 120ms; }
    .tip  { opacity: 0; pointer-events: none; transition: opacity 120ms; }
    .tipbox { fill: var(--md-default-bg-color, #fff);
              stroke: var(--md-accent-fg-color, #526cfe); }
    .col:hover .bar  { fill: var(--md-accent-fg-color, #526cfe); }
    .col:hover .lead { opacity: .6; }
    .col:hover .tip  { opacity: 1; }
    .grp:hover .frame { stroke: #3aa76d; }
  </style>

  <text class="cap" x="12" y="22">MAPPERS PER SOURCE &#183; 101 TOTAL</text>

  <g class="grp">
    <rect class="frame" x="12" y="44" width="548" height="240" rx="8"/>
    <line class="axis" x1="26" y1="234" x2="546" y2="234"/>
    <text class="cap" x="26" y="270">BLS &#183; 10 CATEGORIES &#183; 97 TABLES</text>

    <g class="col">
      <rect class="hit" x="26" y="46" width="52" height="212"/>
      <line class="lead" x1="52" y1="44" x2="52" y2="186"/>
      <rect class="bar" x="40" y="186" width="24" height="48" rx="2"/>
      <text class="val" x="52" y="180">8</text>
      <text class="tick" x="52" y="250">CPI</text>
      <g class="tip">
        <rect class="tipbox" x="12" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="24" y="21">Consumer Price Index</text>
        <text class="sub" x="24" y="36">8 tables &#183; 8 mappers</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="78" y="46" width="52" height="212"/>
      <line class="lead" x1="104" y1="44" x2="104" y2="192"/>
      <rect class="bar" x="92" y="192" width="24" height="42" rx="2"/>
      <text class="val" x="104" y="186">7</text>
      <text class="tick" x="104" y="250">PPI</text>
      <g class="tip">
        <rect class="tipbox" x="12" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="24" y="21">Producer Price Index</text>
        <text class="sub" x="24" y="36">7 tables &#183; 7 mappers</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="130" y="46" width="52" height="212"/>
      <line class="lead" x1="156" y1="44" x2="156" y2="150"/>
      <rect class="bar" x="144" y="150" width="24" height="84" rx="2"/>
      <text class="val" x="156" y="144">14</text>
      <text class="tick" x="156" y="250">ECI</text>
      <g class="tip">
        <rect class="tipbox" x="24" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="36" y="21">Employment Cost Index</text>
        <text class="sub" x="36" y="36">14 tables &#183; 14 mappers</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="182" y="46" width="52" height="212"/>
      <line class="lead" x1="208" y1="44" x2="208" y2="72"/>
      <rect class="bar" x="196" y="72" width="24" height="162" rx="2"/>
      <text class="val" x="208" y="66">27</text>
      <text class="tick" x="208" y="250">EMPSIT</text>
      <g class="tip">
        <rect class="tipbox" x="76" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="88" y="21">Employment Situation</text>
        <text class="sub" x="88" y="36">27 tables &#183; 27 mappers</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="234" y="46" width="52" height="212"/>
      <line class="lead" x1="260" y1="44" x2="260" y2="144"/>
      <rect class="bar" x="248" y="144" width="24" height="90" rx="2"/>
      <text class="val" x="260" y="138">15</text>
      <text class="tick" x="260" y="250">JOLTS</text>
      <g class="tip">
        <rect class="tipbox" x="128" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="140" y="21">Job Openings and Labor Turnover</text>
        <text class="sub" x="140" y="36">15 tables &#183; 15 mappers</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="286" y="46" width="52" height="212"/>
      <line class="lead" x1="312" y1="44" x2="312" y2="216"/>
      <rect class="bar" x="300" y="216" width="24" height="18" rx="2"/>
      <text class="val" x="312" y="210">3</text>
      <text class="tick" x="312" y="250">LAUS</text>
      <g class="tip">
        <rect class="tipbox" x="180" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="192" y="21">Local Area Unemployment Statistics</text>
        <text class="sub" x="192" y="36">3 tables &#183; 3 mappers</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="338" y="46" width="52" height="212"/>
      <line class="lead" x1="364" y1="44" x2="364" y2="210"/>
      <rect class="bar" x="352" y="210" width="24" height="24" rx="2"/>
      <text class="val" x="364" y="204">4</text>
      <text class="tick" x="364" y="250">METRO</text>
      <g class="tip">
        <rect class="tipbox" x="232" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="244" y="21">Metropolitan Area Statistics</text>
        <text class="sub" x="244" y="36">4 tables &#183; 4 mappers</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="390" y="46" width="52" height="212"/>
      <line class="lead" x1="416" y1="44" x2="416" y2="222"/>
      <rect class="bar" x="404" y="222" width="24" height="12" rx="2"/>
      <text class="val" x="416" y="216">2</text>
      <text class="tick" x="416" y="250">REALER</text>
      <g class="tip">
        <rect class="tipbox" x="284" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="296" y="21">Real Earnings</text>
        <text class="sub" x="296" y="36">2 tables &#183; 2 mappers</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="442" y="46" width="52" height="212"/>
      <line class="lead" x1="468" y1="44" x2="468" y2="198"/>
      <rect class="bar" x="456" y="198" width="24" height="36" rx="2"/>
      <text class="val" x="468" y="192">6</text>
      <text class="tick" x="468" y="250">WKYENG</text>
      <g class="tip">
        <rect class="tipbox" x="336" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="348" y="21">Weekly Earnings</text>
        <text class="sub" x="348" y="36">6 tables &#183; 6 mappers</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="494" y="46" width="52" height="212"/>
      <line class="lead" x1="520" y1="44" x2="520" y2="168"/>
      <rect class="bar" x="508" y="168" width="24" height="66" rx="2"/>
      <text class="val" x="520" y="162">11</text>
      <text class="tick" x="520" y="250">XIMPIM</text>
      <g class="tip">
        <rect class="tipbox" x="388" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="400" y="21">Import/Export Price Indexes</text>
        <text class="sub" x="400" y="36">11 tables &#183; 11 mappers</text>
      </g>
    </g>
  </g>

  <g class="grp">
    <rect class="frame" x="584" y="44" width="184" height="240" rx="8"/>
    <line class="axis" x1="598" y1="234" x2="754" y2="234"/>
    <text class="cap" x="598" y="270">ONE OR TWO EACH</text>

    <g class="col">
      <rect class="hit" x="598" y="46" width="52" height="212"/>
      <line class="lead" x1="624" y1="44" x2="624" y2="228"/>
      <rect class="bar" x="612" y="222" width="24" height="12" rx="2"/>
      <text class="val" x="624" y="216">2</text>
      <text class="tick" x="624" y="250">SEC</text>
      <g class="tip">
        <rect class="tipbox" x="492" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="504" y="21">Filings and company facts (XBRL)</text>
        <text class="sub" x="504" y="36">2 of 10 SEC feeds &#183; 2 mappers</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="650" y="46" width="52" height="212"/>
      <line class="lead" x1="676" y1="44" x2="676" y2="228"/>
      <rect class="bar" x="664" y="228" width="24" height="6" rx="2"/>
      <text class="val" x="676" y="222">1</text>
      <text class="tick" x="676" y="250">Market</text>
      <g class="tip">
        <rect class="tipbox" x="504" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="516" y="21">Intraday equity and option snapshots</text>
        <text class="sub" x="516" y="36">1 mapper</text>
      </g>
    </g>

    <g class="col">
      <rect class="hit" x="702" y="46" width="52" height="212"/>
      <line class="lead" x1="728" y1="44" x2="728" y2="228"/>
      <rect class="bar" x="716" y="228" width="24" height="6" rx="2"/>
      <text class="val" x="728" y="222">1</text>
      <text class="tick" x="728" y="250">NOAA</text>
      <g class="tip">
        <rect class="tipbox" x="504" y="4" width="264" height="38" rx="4"/>
        <text class="lbl" x="516" y="21">US weather alerts, CAP format</text>
        <text class="sub" x="516" y="36">1 mapper</text>
      </g>
    </g>
  </g>
</svg>
</div>

**BLS** is the only source split into categories — ten of them, 97 published
tables between them. **SEC** is two feeds of ten: `feed=filings` and
`feed=companyfacts_snapshot` are the ones carrying RDF, and a source path naming
any of the other eight is rejected before the job starts. Feeds are matched as
whole path segments, so `feed=companyfacts`, the snapshot's history, which holds
no RDF, is one of the eight. It is read on its own instead, for the
[`companyfacts/`](tables.md#companyfacts) query table. **Market** is a single flat vocabulary, `EquitySnapshot` and
`OptionSnapshot` with every field a direct property, covering ~500+ tickers with
full options chains (~500K+ symbols per snapshot) at ~39 snapshots a day on
20-minute intervals during market hours. **NOAA** is US weather alerts in CAP
format. **Rates** is seven interest rate feeds from five publishers, which the
scheduled run reads into the query tables only.

Stock splits are read as well, but not as a source. The split feed is plain
Parquet, read directly into the [`splits/`](tables.md#splits) query table the way
the constituents list is read, so it never enters the triples or the `.pt`. The
SEC company facts history is read the same way, into
[`companyfacts/`](tables.md#companyfacts), and so is the one-minute quote feed,
the index constituents' quotes for every minute of the trading day, into
[`minute_quotes/`](tables.md#minute_quotes). So are the twelve
[housing market feeds](#housing-market-feeds), each ZIP code's figures by month
or by week, into [`housing/`](tables.md#housing).

> **Measured volume:** one four-source day loads **322.7M triples** and enriches
> to **421.4M**. Market is 99.5% of that; BLS 1.3M, SEC 198K, NOAA 143K.

### SEC company facts

The `.pt` and the query tables take a company's numbers from different SEC feeds:

| SEC data | In the `.pt` | In the query tables |
|---|---|---|
| Filings, issuers, 8-K items, insider transactions and acceptance times, from `feed=filings` | yes | yes |
| The XBRL facts inside a 10-K or 10-Q, from `feed=filings` (`filings_XbrlFact`, `filings_XbrlDimension`, and the concepts they measure, `sec_codes_XbrlConcept`) | no, in the scheduled run | yes |
| Each company's latest numbers, from `feed=companyfacts_snapshot` (`companyfacts_CompanyFact`) | yes, from the snapshot dated the day before | no |
| Every number as it was filed, from `feed=companyfacts` | no | yes, in [`companyfacts/`](tables.md#companyfacts), on the day it was filed |

#### The snapshot, in the `.pt`

`feed=companyfacts_snapshot` is a daily snapshot of every S&P 500 company's
latest XBRL numbers. Each row is one `CompanyFact` under
`ontology/sec/companyfacts/` (prefix `companyfacts`, so the node type is
`companyfacts_CompanyFact`, with entities under `id/sec/companyfacts/`): one
company's number for one concept and period, under one value property per
concept and period length, such as `revenueQuarter` or `assets`.

Through 2026-10-05 that was 39 properties and 15,618 rows a day. From 2026-10-06
upstream adds 43 more, worked out from a year of history: growth against the
same quarter or year a year earlier (`revenueQuarterGrowth`, `revenueYearGrowth`),
trailing 12-month totals (`revenueTrailing12`), and the days since the company's
last 10-K or 10-Q and until its next, the next one estimated from the same
report a year earlier (`daysSinceReport`, `daysToNextReport`). The 2026-10-06
snapshot holds 32,263 rows for 500 companies.

**Each property gets its own scale.** A property is its own predicate, so the
`.pt` scales it against the same property at the other companies: EPS against
EPS, revenue against revenue, and a new property from the day it appears. The
filings feed's XBRL facts put every number on one predicate, `filings_hasValue`.
On 2026-10-05 its 2,209 numeric values ran from −355,647,000 to
1,887,814,313,346, so scaled as one property they put EPS of about $1.50 on the
same scale as revenue of about $100B. They also reach a `.pt` only on the day
their filing was filed: Apple's newest 10-Q was filed 2026-07-31, so a 10-day
window that misses that day holds no Apple numbers from the filings feed. So the
scheduled run leaves `filings_XbrlFact`, `filings_XbrlDimension` and the
concepts the facts measure, `sec_codes_XbrlConcept`, out of the `.pt` (see
[`PYG_EXCLUDE_NODE_TYPES`](../operations/running-a-job.md#node-types-kept-out-of-the-pt)),
and the snapshot gives every company's numbers every day.

**A run reads the snapshot dated the day before its data day.** A day's
snapshot is written that evening, at 23:16 ET on 2026-10-05 and on 2026-10-06,
so it holds numbers filed after the day's last market snapshot at 3:40 PM. Read
on its own day, a 10-Q accepted at 4:05 PM would be in a `.pt` whose market data
ends before it. A number filed on the data day first reaches the next day's
`.pt`, and `daysSinceReport` and `daysToNextReport` count from the snapshot's
day. [Scheduled runs](../operations/running-a-job.md#setting-one-up) says how the
file is picked.

A fact points at the filings vocabulary's own `Issuer_{cik}` through
`aboutIssuer`, and the row restates that issuer with its type and
`hasIssuerCik`, so every company reaches `UnifiedCompany` every day, not only on
the days it files. On the day it was filed, a fact also points at
`{accession}_Filing` through `reportedIn`. Its `periodEnd` and `filedOn` dates
put it on the period spine at the day it is about and the day it became public.

Through 2026-10-05 that added about 15,600 nodes to a day's ~10.7 million (the
build of 2026-10-02), 0.15% more, and about 65 MB to its 48 GB `.pt`. From
2026-10-06 it is about 32,300 nodes; no build with them has been measured yet.
The vocabulary takes a hashed ontology-source slot and brings no relation
fragments, so `contract_digest` is unchanged. A run that read it lists
`sec-companyfacts` in its `sources`, and a graph holding its nodes lists it in
`sources_in_graph`; see [Outputs](outputs.md).

#### The history, in the query tables

`feed=companyfacts` is the snapshot's history: one Parquet file per year,
`YYYY.snappy.parquet`, from 2009, holding every number the same companies'
filings reported, under the year each was filed. It carries no RDF, so it is
never a source path. A run reads the data day's year file on the driver, as it
reads the split feed, and writes the rows filed that day to
[`companyfacts/`](tables.md#companyfacts). Upstream rewrites the file at 23:15
Eastern, Monday to Saturday, in the same run that writes the snapshot, and only
when something new was filed; the scheduled run reads it at 1 AM.

A filing reports earlier periods again beside the new one, so the history holds
a number once for every filing that reported it. Upstream marks a number a
filing gave again, unchanged, as `status = 'repeated'`: 317,283 of the 675,937
rows filed in 2026, on 2026-10-07. Those rows are left out, so each number is in
the tables once, on the day it was first filed, and again only on a day a filing
changed it. `property` and `length` name 27 of the concepts plainly, such as
`revenue` and `quarter`, so a query can ask for revenue without knowing each
company's tag. 44,487 of the 358,654 rows kept for 2026 carry one.

The snapshot's `CompanyFact` nodes are in no table, and neither are the period
days only they were dated to. A snapshot restates every company's latest
numbers each day, so they would land in every day's tables until the company
files again: the 2026-10-05 snapshot matched 2026-10-04's on all 15,618 rows.
The issuers it names stay, as they are the filings feed's own.
A day whose tables have a `companyfacts/` partition lists `sec-companyfacts` in
its [day marker](tables.md#the-day-marker)'s `sources`.

### Interest rates

Seven interest rate feeds from five publishers make up one source, `rates`.
Upstream started them on 2026-12-03, with their history backfilled. Each feed is
one Parquet file per year, `<year>.snappy.parquet`:

| Feed | Path | Period | Files | Rows in the newest file |
|---|---|---|---|---|
| Federal Reserve prime rate | `raw/source=fed/feed=prime_rate/` | day | 1955 to 2026 | 239 |
| Federal Reserve G.19 consumer credit terms | `raw/source=fed/feed=consumer_credit_terms/` | month | 1972 to 2026 | 15 |
| FDIC national rates | `raw/source=fdic/feed=national_rates/` | month | 2021 to 2026 | 121 |
| FHFA national mortgage rates (NMDB) | `raw/source=fhfa/feed=nmdb_rate/` | month | 1998 to 2025 | 324 |
| CFPB average prime offer rates (APOR), fixed | `raw/source=cfpb/feed=apor_fixed/` | week, per loan term | 2017 to 2026 | 2,450 |
| CFPB APOR, adjustable | `raw/source=cfpb/feed=apor_adjustable/` | week, per loan term | 2017 to 2026 | 2,450 |
| NCUA credit union and bank rates | `raw/source=ncua/feed=rates/` | quarter | 2008 to 2025 | 92 |

The rows were counted on 2026-12-06. FHFA and NCUA have no 2026 file yet, so
their newest file is 2025's.

Each row's Turtle is one observation, with the nodes it links to typed beside
it. An NCUA row is two observations, a credit union's rate and a bank's. The
prime rate on 2026-01-02:

```turtle
@prefix fed: <https://jefflevesque.com/ontology/fed/rates/> .
@prefix rates: <https://jefflevesque.com/ontology/rates/common/> .
@prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://jefflevesque.com/id/fed/rates/prime_rate/RIFSPBLP_N.B/2026-01-02> a fed:PrimeRateObservation ;
    fed:seriesCode "RIFSPBLP_N.B"^^xsd:string ;
    rates:firstStored "2026-12-03"^^xsd:date ;
    rates:forDay <https://jefflevesque.com/id/rates/common/day/2026-01-02> ;
    rates:forProduct <https://jefflevesque.com/id/rates/common/product/prime_rate> ;
    rates:ratePercent 6.75 .

<https://jefflevesque.com/id/rates/common/day/2026-01-02> a rates:Day .

<https://jefflevesque.com/id/rates/common/product/prime_rate> a rates:Product ;
    rdfs:label "Prime rate"@en .
```

Every observation has its rate in `ratePercent`, and the day upstream first
stored it in `firstStored`: 2026-12-03 for the backfilled history. It links to
its period, a `Day`, `Month` or `Quarter` under `id/rates/common/`, whose URI
ends in its date: `day/2026-01-02`, `month/2026-11`, `quarter/2025-Q1`. An APOR
week is dated by the day it starts. The Federal Reserve's, FDIC's and NCUA's
observations also link to a `Product` there, such as `product/prime_rate`. Each
publisher adds a little of its own:

- A Federal Reserve observation has a series code, `seriesCode`. A credit card
  rate also links to an `AccountGroup`: all credit card accounts, or the
  accounts assessed interest.
- An FDIC observation has the day the rate was released, `releaseDate`, and four
  more numbers: `nationalRateCap`, `nationalRatePlus75bps`, `treasuryYield` and
  `treasuryYieldCapAdjusted`.
- An FHFA observation links to a `Market` instead of a product, and the market
  links to its `LoanType` and `LoanPurpose`. Its `ratePercent` is averaged over
  loans, and its `rateByAmount` is weighted by loan amount.
- An APOR observation has its loan term in years, `termYears`, from 1 to 50, and
  links to its `InputSurvey`. Only the 15- and 30-year fixed terms link to a
  product.
- An NCUA observation links to its `InstitutionType`, `bank` or `credit_union`,
  and has an `asOf` date.

The terms are under six vocabularies, which give these node types:

| Namespace | Node types |
|---|---|
| `ontology/rates/common/`, all five publishers | `rates_common_Day`, `rates_common_Month`, `rates_common_Quarter`, `rates_common_Product` |
| `ontology/fed/rates/` | `fed_rates_PrimeRateObservation`, `fed_rates_ConsumerCreditRateObservation`, `fed_rates_AccountGroup` |
| `ontology/fdic/rates/` | `fdic_rates_NationalRateObservation` |
| `ontology/fhfa/nmdb/` | `nmdb_RateObservation`, `nmdb_Market`, `nmdb_LoanType`, `nmdb_LoanPurpose` |
| `ontology/cfpb/apor/` | `apor_FixedRateObservation`, `apor_AdjustableRateObservation`, `apor_InputSurvey` |
| `ontology/ncua/rates/` | `ncua_rates_RateObservation`, `ncua_rates_InstitutionType` |

The spec, `spark_jobs/sources/rates.py`, registers all six, and
`ontology/rates/enrichment/` as its enrichment namespace, where nothing is
minted yet. It has no date predicates, no period collector, no linker and no
cross-source steps, so the pipeline adds no links to a rate.

#### In the query tables

A rate lands in the tables as any other node does, with no table code of its
own. Observations, periods, products and the rest are rows in `nodes/`. An
observation's values, its rate and dates among them, are rows in `facts/`, under
names such as `rates_common_ratePercent`, `rates_common_firstStored`,
`fdic_rates_releaseDate` and `ncua_rates_asOf`. Its links are rows in `edges/`,
such as `rates_common_forDay` and `rates_common_forProduct`. The nodes with a
label are in `entities/`: the Federal Reserve's products and account groups, and
FHFA's markets, loan types and loan purposes. All of their triples are in
`graph/`.

**A rate's date is its period.** The temporal unifier reads only a source's date
predicates and period collector, and the rates spec has neither. So a rate is not
on the period spine: its period node is not linked to the unified day, month and
year nodes the other sources share, and `firstStored`, `releaseDate` and `asOf`
are plain values in `facts/`. To date an observation, follow its edge to its
period and read the date at the end of the period's `uri`.

**Every day holds each feed's newest file again.** A run reads the whole file,
so every day's tables repeat all of its rows, as they repeat BLS's. A day with
no new rates still builds, from the same files. A query across days takes each
URI's rows from its newest day, as for any source; see
[Written every day, deduplicated on read](tables.md#written-every-day-deduplicated-on-read).
A day whose tables hold the rates lists `rates` in its
[day marker](tables.md#the-day-marker)'s `sources`.

**A day's tables hold rates dated after the day.** The newest file holds every
row upstream has stored for the year so far, so a day's tables carry
observations dated after it. APOR is published ahead: on 2026-12-06 its 2026
file already held the week of 2026-12-07. A rebuilt past day reads the file as
it is at the rebuild, so it holds every row up to then. Anything reading a day as
of that day, such as a model trained on it, keeps only the observations whose
period is on or before the day. Per feed, it should also keep only what had been
published by then. Only FDIC's `releaseDate` and NCUA's `asOf` say when a rate
came out.

#### Not in the `.pt`

The scheduled run leaves all 17 rate types out of the `.pt` with
[`PYG_EXCLUDE_NODE_TYPES`](../operations/running-a-job.md#node-types-kept-out-of-the-pt),
as it does weather. The `.pt`'s node vector has room for 192 classes, and the
`.pt` for 2026-12-04 used 182, so the 17 would not fit: the build would stop at
its class check. Widening the class list moves every class to a new position,
and the models trained on the `.pt` would have to start over. A left-out type
takes no room, because only the kept nodes' types get a place in the list, and
its values stay out of the normalization.

The source's namespaces take hashed ontology-source slots and bring no relation
fragments, so registering it leaves `contract_digest` unchanged. A run that read
the feeds lists `rates` in its `sources`, and a `.pt` without the rate types
leaves it out of `sources_in_graph`; see [Outputs](outputs.md).

### Housing market feeds

Twelve housing market feeds give each ZIP code's figures by month or by week:
home values and their forecast, rents, sale and asking prices, the homes for
sale, new listings, price cuts and the days to a pending sale. They are not a
source. A run reads their plain Parquet columns on the driver into the
[`housing/`](tables.md#housing) query table, as it reads the SEC company facts
history, so none of their rows becomes a triple, a node or part of the `.pt`.

Each feed is a folder of one Parquet file per year, `feed=<feed>/<year>.snappy.parquet`,
and each row is one ZIP code's figure for one month or one week, filed under
the year of the period it is for:

| Feed | Period | Files | Rows in the 2026 file | ZIP codes |
|---|---|---|---|---|
| `home_value` | month | 1996 to 2026 | 295,320 | 29,820 |
| `home_value_forecast` | month | 2026 and 2027 | 23,218, and 46,610 in 2027's | 23,392 |
| `rent` | month | 2015 to 2026 | 73,117 | 8,355 |
| `sale_price` | month | 2008 to 2026 | 35,981 | 4,673 |
| `asking_price` | month | 2018 to 2026 | 123,218 | 13,604 |
| `asking_price_weekly` | week | 2018 to 2026 | 490,074 | 11,908 |
| `for_sale` | month | 2018 to 2026 | 195,349 | 21,556 |
| `for_sale_weekly` | week | 2018 to 2026 | 829,008 | 20,034 |
| `new_listings` | month | 2018 to 2026 | 112,447 | 13,320 |
| `price_cuts` | month | 2018 to 2026 | 123,500 | 13,606 |
| `price_cuts_weekly` | week | 2018 to 2026 | 494,058 | 11,908 |
| `days_to_pending` | month | 2018 to 2026 | 27,969 | 3,579 |

The files were listed and counted on 2026-12-06, and every row in the 2026 files
was first stored on 2026-12-03. [`housing/`](tables.md#housing) says what each
feed's number is.

**Which files a day reads.** For each feed, a day reads:

- the newest file whose year is not after the day's. A feed keeps reading last
  year's file until its first file for the new year appears, so a December
  posted in January is still read.
- next year's file, when there is one. Only the forecast has one: its rows are
  filed under the year they forecast, so the forecast made in October 2026 has
  its November row in the 2026 file and its January and October 2027 rows in the
  2027 file.
- from January to March, last year's file too. Say upstream stores the week
  ending 2026-12-26 and the week ending 2027-01-02 on the same night, as it can
  when it catches up after a gap. They land in different files, and without last
  year's file the first would be in no day's table.

The run logs which files each feed read. It downloads each file whole, 0.22 GB
for a December day on 2026-12-06, but reads only the plain columns: the ZIP
code and its place names, the period's end, the value, the day upstream first
stored the row and, for the forecast, the month it was made. The Turtle beside them says the
same things, so none of it is parsed, and upstream's record of its own fetch is
left out.

**Every day holds the whole year again.** A run reads the files whole, so every
day's table repeats every row they hold, and a day with no new figures still
builds, from the same files. A rebuilt past day reads the files as they are at
the rebuild, so it holds periods after the day; [`housing/`](tables.md#housing)
says what to keep to read a day as it stood. A day whose tables have a
`housing/` partition lists `housing` in its
[day marker](tables.md#the-day-marker)'s `sources`.

**Nothing reaches the `.pt`.** The feeds register no source and no namespace,
so the `.pt`'s node types, class list and `contract_digest` are what they were
without them, and `PYG_EXCLUDE_NODE_TYPES` needs nothing for them. No ZIP code
is linked to a BLS region, a metro or a county in the graph.
[Running a job](../operations/running-a-job.md#the-housing-feeds) has the
setting that names the feeds.

## Registering a source

Each source is declared once, as a `SourceSpec` in its own module under
`spark_jobs/sources/` (`bls.py`, `sec.py`, `market.py`, `noaa.py`, `rates.py`),
and listed in `REGISTERED` in `spark_jobs/sources/__init__.py`. Registration
order is table order: each source's namespaces follow the previous source's in
`NAMESPACE_PREFIXES`, and its relation fragments follow the previous source's in
the lists the edge encoding config records, so a new source goes at the end.

A namespace's position does not decide its ontology-source feature slot. The
26 slotted vocabularies keep the slots they had, written out in
`ONTOLOGY_NAMESPACE_INDICES`, and a namespace registered later gets its slot
from a seeded hash of its URI. Registering a source moves no slot and leaves
`contract_digest` alone, unless it brings relation fragments, which change how
edges are classified. A node type or relation from a namespace no source
registers fails the build and names the namespace. An exploratory run can set
`allow_unregistered_namespaces` in `pyg_config` to keep them under `unknown_`
names instead.

A source vocabulary is two segments under the base — `ontology/bls/cpi/`,
`ontology/sec/filings/` — and the pipeline mints its own terms one level down
from the source, at `ontology/<source>/enrichment/`. That separation is load
bearing rather than tidy: `classify_edge_origin()` decides observed-versus-
inferred with a prefix test, so an enrichment namespace holding a source
vocabulary inside it would report every reported fact as something the pipeline
invented. `tests/test_namespaces.py` asserts no such prefix relationship exists,
over every pair.

| Field | Required | What it declares |
|---|---|---|
| `name` | Yes | The short name that keys the per-source statistics and the dataset descriptor |
| `path_fragments` | Yes | Fragments that mark an input path as this source's, such as `source=sec` |
| `namespaces` | Yes | `(namespace, prefix)` pairs, in table order. Every namespace the source's node types and relations use, since a build fails on one no source registers |
| `enrichment_namespace` | Yes | Where this pipeline mints the source's enrichment terms. One of `namespaces` |
| `label` | No | How log lines name the source. Defaults to `name` |
| `source_format` | No | `ntriples` or `turtle_parquet` for this source's paths. Empty means `--source_format` |
| `turtle_columns` | No | Parquet columns that may hold this source's Turtle, in the order they are tried. Empty means `triples`, then `rdf_turtle` |
| `check_paths` | No | Rejects a path of this source the job cannot read, before Spark starts. SEC's rejects every feed but `feed=filings` and `feed=companyfacts_snapshot` |
| `canonicalize` | No | The source's identifier repair, applied only to the rows read from its own paths. Only SEC has one |
| `linker` | No | Builds the source's intra-source linker, whose `enrich()` returns new triples |
| `date_predicates`, `temporal_prefix` | No, but both or neither | Predicates whose values are dates, and where the period nodes made from them are minted. One predicate is enough to put a source's entities on the period spine |
| `temporal_collector` | No | Collects the periods a source states as URIs rather than as dates. BLS's reads URIs such as `id/bls/cpi/February` |
| `property_mappings`, `class_mappings` | No | The source's rows of the ontology mapper's property and class tables |
| `relation_fragments` | No | Edge-feature category → fragments of the source's own relation names |
| `cross_source_inputs` | No | Reference tables the source brings to cross-source linking. Market's reads the constituents CSV |
| `entity_namespaces` | No | Namespaces whose URIs are the source's own entities. Cross-source linking counts the source as present when a subject sits under one, so without them the source takes no part in it |
| `sector_keywords` | No | Whether the sector keyword step may classify the source's entities by the words in their URIs. Off by default, because a keyword inside a longer name makes a false claim: `Birmingham_AL` contains the food keyword `ham` |
| `company_keys` | No | The source's side of the company hub: entities that state a CIK, entities that name a ticker, and the ticker-to-CIK pairings it knows |
| `region_keys` | No | The source's side of the region hub: links to state regions, and its own region entities that are census regions |
| `sector_keys` | No | Links placing the source's entities in a sector, each under the predicate it has always used. SEC's come from SIC codes, market's from the GICS crosswalk |
| `cross_source_steps` | No | Steps that pair the source with others by name, such as BLS indicators leading equity sectors. Each runs only when every source it names is present |
| `measurement_types` | No | Source classes that cross-source linking also types as their `class_mappings` target |
| `feeds` | No | Feeds named on their own beside the source, each by a name, a path segment and its namespaces. A run's `sources` names a feed when a path holds its segment, and `sources_in_graph` when a node type sits under one of its namespaces. SEC's is `sec-companyfacts` |

The five registered sources set no `source_format`, because the e2e fixtures hold
market, NOAA and SEC in both formats. A function field imports what it runs inside
its own body. `rdf_utils.py` imports the registry, so a Spark import at the top of
a spec module would reach every module that imports `rdf_utils.py`.

## How a run picks its sources

A run picks its sources by the paths it is given. There is no `--sources` flag.
Each path in `--source_paths` must belong to exactly one registered source:

1. **By fragment.** A path holding a source's fragment is that source's:
   `source=bls`, `source=sec`, `quotes` for market, `/noaa/` for NOAA, and
   `source=fed/`, `source=fdic/`, `source=fhfa/`, `source=cfpb/` or
   `source=ncua/` for the rates. The rates' trailing slash keeps a longer
   partition name that starts with `source=fed` from matching.
2. **By name.** When no fragment matches, a folder or file named after a source
   does, such as `turtle_parquet/bls/cpi` or `ntriples/sec.nt`. Whole names only:
   a bucket called `secure-data` is not SEC.

A path that matches no source, or two, is rejected before Spark starts. Each
picked source's own path check then runs on its paths. The linkers, date links
and cross-source keys of the picked sources are used, and those of the other
sources are not. Cross-source linking runs when at least two picked sources have
data in the run.

A pick never changes the namespace slots, the ontology mapping tables or the edge
relation fragments. Those are built from every registered source, so a run that
leaves out SEC keeps market's and NOAA's slots where they are. `pyg_only` reads no
source paths and picks nothing.

> **Note:** Raw RDF is produced upstream by RML mappers, which are not part of
> this repository. This pipeline assumes the RDF is already in storage, as
> N-Triples files or as Turtle in Parquet, conforming to 100+ domain-specific
> ontologies.
