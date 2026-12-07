# The contract for a run directory's env.sh. Copy this to <run-dir>/env.sh, fill it
# in, and DO NOT track the result:
#
#     cp bin/profiles/run-env.example.sh ~/pyg-runs/issue-NNN/env.sh
#     $EDITOR ~/pyg-runs/issue-NNN/env.sh
#     bin/run_cluster_notebook.sh ~/pyg-runs/issue-NNN
#
# WHY THE SPLIT: everything in a real env.sh is either an address, a path, a storage
# location or this week's intent. None of that belongs in the repository, and all of
# it changes per run. The scripts that read it are tracked and change rarely. Same
# split as bin/profiles/large-run.env, where the sizing is tracked and the identity
# is sourced after it.
#
# RUN_ID is exported by the launcher before this file is sourced, so paths below can
# use it. So is PYG_RUN_DIR, the run directory as an absolute path, and so are
# PYG_DATA_YEAR, PYG_DATA_MONTH and PYG_DATA_DAY when the launcher is given
# --data-date YYYY-MM-DD. Every value here is a placeholder that will fail loudly if
# left as is.

# --------------------------------------------------------------------------- #
# Required
# --------------------------------------------------------------------------- #
export PYG_REPO_ROOT="$HOME/path/to/pyg-knowledge-graph-builder"

# The work directory MUST end in $RUN_ID. The end-of-run checkpoint sweep will only
# delete under a path that does, which is what stops it from ever reaching another
# run's output. A literal path here used to mean the sweep matched nothing at all.
export PYG_WORK_DIR="/path/to/shared/work/issue-NNN/${RUN_ID:?set RUN_ID first}"

export SPARK_HOME=/opt/spark
export SPARK_MASTER_URL=spark://MASTER-HOST:7077
export SPARK_DRIVER_HOST=DRIVER-HOST

# Every node the run touches, comma separated, including this one. The launcher
# traces the network on each, and bin/record_run_outcome.sh reads executor logs from
# each. Addresses or resolvable names, whichever your cluster uses.
export PYG_STAGE_NODES=NODE-1,NODE-2

# What to build the graph from.
export PYG_SOURCE_PATHS="s3a://BUCKET/PREFIX/year=YYYY/month=MM/DD.snappy.parquet"
export PYG_SOURCE_FORMAT=turtle_parquet
export PYG_TIME_PERIOD=YYYY-MM

# Or take the day from --data-date, so this file stays the same from one day to the
# next. The :? stops a launch that forgot the flag here, not at a path with no year.
# export PYG_SOURCE_PATHS="s3a://BUCKET/PREFIX/year=${PYG_DATA_YEAR:?pass --data-date}/month=${PYG_DATA_MONTH}/${PYG_DATA_DAY}.snappy.parquet"
# export PYG_TIME_PERIOD="${PYG_DATA_YEAR}-${PYG_DATA_MONTH}"

# The stock split feed, for the splits/ query table. Not a source path: a day with no
# file is logged and the run goes on without the table. Leave the prefix out when the
# feed's year= folders sit at the bucket's root.
# export PYG_SPLITS_BUCKET=BUCKET
# export PYG_SPLITS_PREFIX=PREFIX

# The SEC company facts history, for the companyfacts/ query table, read the same way
# from one YYYY.snappy.parquet file per year.
# export PYG_COMPANYFACTS_HISTORY_BUCKET=BUCKET
# export PYG_COMPANYFACTS_HISTORY_PREFIX=raw/source=sec/feed=companyfacts

# The one-minute quote feed, for the minute_quotes/ query table, read the same way
# from one folder per day, year=YYYY/month=MM/day=DD/, holding a file per minute.
# export PYG_MINUTE_QUOTES_BUCKET=BUCKET
# export PYG_MINUTE_QUOTES_PREFIX=PREFIX

# The housing feeds, for the housing/ query table, read the same way: one folder per
# feed, each holding one YYYY.snappy.parquet file per year, named for its folder less a
# leading feed=. A feed with no file to read is logged and left out. The scheduled run
# reads all twelve:
# export PYG_HOUSING_PREFIXES="s3a://BUCKET/PREFIX/feed=asking_price/,s3a://BUCKET/PREFIX/feed=asking_price_weekly/,s3a://BUCKET/PREFIX/feed=days_to_pending/,s3a://BUCKET/PREFIX/feed=for_sale/,s3a://BUCKET/PREFIX/feed=for_sale_weekly/,s3a://BUCKET/PREFIX/feed=home_value/,s3a://BUCKET/PREFIX/feed=home_value_forecast/,s3a://BUCKET/PREFIX/feed=new_listings/,s3a://BUCKET/PREFIX/feed=price_cuts/,s3a://BUCKET/PREFIX/feed=price_cuts_weekly/,s3a://BUCKET/PREFIX/feed=rent/,s3a://BUCKET/PREFIX/feed=sale_price/"

# Node types left out of the .pt. The query tables keep them. The scheduled run leaves
# out NOAA weather, the filings feed's XBRL facts and the concepts they measure, and
# every rate feed type, so the rates go to the query tables only; see running-a-job.md.
# export PYG_EXCLUDE_NODE_TYPES=cap_Area,cap_Geocode,cap_Info,weather_WeatherAlert,filings_XbrlFact,filings_XbrlDimension,sec_codes_XbrlConcept,fed_rates_PrimeRateObservation,fed_rates_ConsumerCreditRateObservation,fed_rates_AccountGroup,fdic_rates_NationalRateObservation,nmdb_RateObservation,nmdb_Market,nmdb_LoanType,nmdb_LoanPurpose,apor_FixedRateObservation,apor_AdjustableRateObservation,apor_InputSurvey,ncua_rates_RateObservation,ncua_rates_InstitutionType,rates_common_Month,rates_common_Day,rates_common_Quarter,rates_common_Product

# --------------------------------------------------------------------------- #
# Reading a staged local mirror instead of object storage
# --------------------------------------------------------------------------- #
# export PYG_INPUT_MODE=local
# export PYG_LOCAL_SOURCE_ROOT=/path/to/mirror        # same path on every node

# --------------------------------------------------------------------------- #
# Sizing profiles. Tracked; sourced by the notebook per leg.
# --------------------------------------------------------------------------- #
# export PYG_SEED_PROFILE="$PYG_REPO_ROOT/bin/profiles/large-run.env"
# export PYG_ASSEMBLY_PROFILE="$PYG_REPO_ROOT/bin/profiles/pyg-assembly.env"
# export PYG_PARQUET_PARTITIONS=200

# --------------------------------------------------------------------------- #
# Extra Spark configuration
# --------------------------------------------------------------------------- #
# The event log is the ONLY record of per-stage task concurrency, and
# bin/record_run_outcome.sh reads the run's time window out of the file names there.
# Point it inside the run directory. The launcher creates the directory, because
# Spark refuses to start when it is missing -- one run died 50 seconds in that way.
# export SPARK_EXTRA_CONF="--conf spark.eventLog.enabled=true \
#   --conf spark.eventLog.dir=file://$PYG_RUN_DIR/eventlog \
#   --conf spark.eventLog.compress=true"
# export RAPIDS_EXPLAIN=NONE

# --------------------------------------------------------------------------- #
# Caps. Size these to "obviously hung", not to how long the run should take: the
# notebook kills a leg that hits one, and a cap set to the expected duration kills
# good runs. One 4h seed cap killed a run that needed 4h25m, with nothing written.
# --------------------------------------------------------------------------- #
# export PYG_SEED_TIMEOUT=25200
# export PYG_EXPERIMENT_TIMEOUT=14400
# export PYG_SEED_ONLY=1                              # skip the assembly legs

# --------------------------------------------------------------------------- #
# Stall watchdog. Started by bin/submit_spark_job.sh once per submit; the launcher
# watches this directory. When a capture lands in it, the launcher stops waiting and
# exits 99, and leaves the job running to be looked at. With PYG_STALL_KEEP_WAITING=true
# it notes the capture and waits for the job instead; bin/daily_run.sh sets that for
# every scheduled run.
# --------------------------------------------------------------------------- #
# export PYG_STALL_DUMP_DIR="$PYG_RUN_DIR/stalls"
# export PYG_STALL_SECONDS=300
# export PYG_STALL_FACTOR=2.0
# export PYG_STALL_MAX_CAPTURES=1
# export PYG_STALL_KEEP_WAITING=false

# --------------------------------------------------------------------------- #
# Notebook runner. The runner venv needs nbformat and nbclient, which the job's own
# venv does not carry. A run directory made by bin/daily_run.sh has no venv of its
# own, so a schedule sets PYG_RUNNER_PYTHON, to a venv that outlives every run
# directory. The notebook kernel is found by name, and has to outlive them too.
# --------------------------------------------------------------------------- #
# export PYG_NOTEBOOK="$PYG_REPO_ROOT/notebook/multi_experiment.ipynb"
# export PYG_NOTEBOOK_KERNEL=pyg-notebook-runner
# export PYG_RUNNER_PYTHON="$HOME/pyg-runs/issue-NNN/runner-venv/bin/python"

# --------------------------------------------------------------------------- #
# Network trace. The uplink defaults to whichever interface holds the default
# route; name it only if that is wrong. Fabric interfaces are node-to-node links,
# counted together and reported apart from the uplink.
# --------------------------------------------------------------------------- #
# export PYG_NET_WAN_IFACE=IFACE
# export PYG_NET_FABRIC_IFACES=IFACE-A,IFACE-B
# export PYG_NET_MAX_HOURS=24

# --------------------------------------------------------------------------- #
# Cluster sampler. Both UIs are derived from the two Spark variables above; set
# these only if the UI lives somewhere else.
# --------------------------------------------------------------------------- #
# export PYG_SPARK_MASTER_UI=http://MASTER-HOST:8080
# export PYG_SPARK_DRIVER_UI=http://DRIVER-HOST:4040
# export PYG_SAMPLE_SECONDS=30

# --------------------------------------------------------------------------- #
# The network guard: how bad the round trip to the default gateway has to get, and
# for how many consecutive samples, before the run is killed to protect the network.
# A LAN round trip is sub-millisecond when the forwarding plane is healthy.
# --------------------------------------------------------------------------- #
# export PYG_GATEWAY_RTT_LIMIT_MS=60
# export PYG_GATEWAY_STRIKES=6

# --------------------------------------------------------------------------- #
# Credentials, if the run reads object storage. Values, never keys: this file is
# sourced into the launcher's environment and read by anyone with the run directory.
# --------------------------------------------------------------------------- #
# export AWS_EC2_METADATA_SERVICE_ENDPOINT=http://127.0.0.1:PORT
# export AWS_DEFAULT_REGION=us-east-1

# --------------------------------------------------------------------------- #
# A scheduled day, run by bin/daily_run.sh <schedule-dir>. It reads this file from
# the schedule directory and copies it into each day's run directory, so the paths
# above should be built from RUN_ID, PYG_RUN_DIR and PYG_DATA_* instead of naming
# one run. Leave this block out of a run started by hand.
# --------------------------------------------------------------------------- #
# bin/schedule_run.sh <schedule-dir> turns on linger and installs a user timer from the
# next two, and installs nothing while the calendar is unset. Without a time zone in the
# calendar, the time is this host's.
# export PYG_SCHEDULE_ONCALENDAR="Tue..Sat *-*-* 00:30:00"
# export PYG_SCHEDULE_UNIT=pyg-daily
# export PYG_SCHEDULE_DATA_LAG_DAYS=1           # build the day before today
# export PYG_SCHEDULE_RETAIN_RUNS=3             # the newest runs, kept whole
# It removes only what the schedule made: its own older runs, and the local source
# copies its own staging downloaded. Runs started by hand are cleaned up by hand.
# Prefixes that hold one YYYY.* file per year. Each run reads the newest year that is
# not after the data day's, and logs which: a feed can stay on last year's file well
# into the new year.
# export PYG_YEARLY_SOURCE_PREFIXES="s3a://BUCKET/PREFIX/feed=A/,s3a://BUCKET/PREFIX/feed=B/"
# The scheduled run also reads the seven rate feeds, for the query tables only:
# export PYG_YEARLY_SOURCE_PREFIXES="${PYG_YEARLY_SOURCE_PREFIXES:+$PYG_YEARLY_SOURCE_PREFIXES,}s3a://BUCKET/raw/source=fed/feed=prime_rate/,s3a://BUCKET/raw/source=fed/feed=consumer_credit_terms/,s3a://BUCKET/raw/source=fdic/feed=national_rates/,s3a://BUCKET/raw/source=fhfa/feed=nmdb_rate/,s3a://BUCKET/raw/source=cfpb/feed=apor_fixed/,s3a://BUCKET/raw/source=cfpb/feed=apor_adjustable/,s3a://BUCKET/raw/source=ncua/feed=rates/"
# Prefixes that hold one year=YYYY/month=MM/DD.* snapshot per day. Each run reads the
# newest day before the data day and at most the look-back before it, and logs which.
# The data day's own snapshot is written after its market closed, and a day whose
# snapshot is late builds from an earlier one.
# export PYG_LATEST_SOURCE_PREFIXES="s3a://BUCKET/raw/source=sec/feed=companyfacts_snapshot/"
# export PYG_LATEST_SOURCE_LOOKBACK_DAYS=7
# Day files published only on federal workdays, such as the SEC filings day file: EDGAR
# takes no filings on a federal holiday, though the market may trade. Written like
# PYG_SOURCE_PATHS and required like it, except on a federal holiday
# (bin/federal_holidays.py), when a missing one is left out, the day builds from the
# rest, and the log says so. One-off closings, such as by executive order, are listed in
# PYG_EXTRA_CLOSED_DAYS.
# export PYG_HOLIDAY_OPTIONAL_SOURCE_PATHS="s3a://BUCKET/raw/source=sec/feed=filings/year=${PYG_DATA_YEAR}/month=${PYG_DATA_MONTH}/${PYG_DATA_DAY}.snappy.parquet"
# export PYG_EXTRA_CLOSED_DAYS=YYYY-MM-DD,YYYY-MM-DD
# On a unified-memory host RAPIDS sizes its pool from MemFree; see bin/mem_reclaim.py.
# export PYG_MEMFREE_GATE_GB=90
# export PYG_EXPECTED_WORKERS=2                 # the notebook checks the same count
# export PYG_SCHEDULE_IDLE_WAIT_SECONDS=600
# export PYG_SCHEDULE_RETRY_SECONDS=60
#
# Where a finished day is published, by bin/publish_run.py. A schedule needs it: an
# older run is pruned only once the destination lists it.
# export PYG_PUBLISH_ROOT=s3://BUCKET/PREFIX
# export PYG_TABLES_ROOT=s3://BUCKET/PREFIX
#
# A local archive of each day's graphs and tables as real files, for days the work disk
# no longer keeps (bin/publish_run.py --archive). A folder on a mounted drive; when it
# is not there, the night fails after its publish and prunes nothing. With it set, an
# older run is pruned only once its day is in the archive too. Unset, nothing changes.
# The archive keeps the newest PYG_SCHEDULE_ARCHIVE_DAYS data days (default 100), which
# must be more than PYG_SCHEDULE_RETAIN_RUNS.
# export PYG_SCHEDULE_ARCHIVE_ROOT=/mnt/DRIVE/FOLDER
# export PYG_SCHEDULE_ARCHIVE_DAYS=100
#
# A local store of each day's source files (bin/stage_sources.sh --store). Staging reads
# a day from it before S3 and, with SAVE, saves each new day there, so a day built again
# later reads the files its first build read. A folder on a mounted drive; when it is
# not there, staging downloads from S3 and saves nothing. The store keeps the newest
# PYG_SCHEDULE_SOURCE_STORE_DAYS days (default 250). PYG_SOURCE_STORE_SKIP=true
# downloads from S3 even for a day the store holds.
# export PYG_SOURCE_STORE_ROOT=/mnt/DRIVE/FOLDER
# export PYG_SOURCE_STORE_SAVE=true
# export PYG_SCHEDULE_SOURCE_STORE_DAYS=250
#
# PYG_PUBLISH_DATASET is read at run time as well: the notebook passes it as
# --dataset, so the enriched descriptor and every graph_schema.json record the name
# index.json publishes. Set it before the run, not just before the publish.
# export PYG_PUBLISH_DATASET=all-sources
