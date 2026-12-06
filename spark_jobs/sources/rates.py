"""Interest rates: seven feeds from five publishers, read into the query tables only.

The Federal Reserve's prime rate and G.19 consumer credit terms, FDIC's national
rates, FHFA's national mortgage rates, CFPB's APOR (fixed and adjustable) and
NCUA's credit union and bank rates. Upstream writes each feed as one file per
year, raw/source=<publisher>/feed=<feed>/<year>.snappy.parquet.

The scheduled run leaves every rate type out of the .pt with
PYG_EXCLUDE_NODE_TYPES (see documentation/operations/running-a-job.md), as it
does weather: the node vector's class list is nearly full, and widening it would
re-map every class.
"""
from spark_jobs.sources.spec import SourceSpec
from spark_jobs.utils.namespaces import (
    APOR,
    FDIC_RATES,
    FED_RATES,
    NCUA_RATES,
    NMDB,
    RATES_COMMON,
    RATES_ENRICHMENT,
)

SPEC = SourceSpec(
    name="rates",
    label="Rates",
    # The trailing slash keeps source=federalreserve, another upstream source,
    # from matching source=fed.
    path_fragments=(
        "source=fed/",
        "source=fdic/",
        "source=fhfa/",
        "source=cfpb/",
        "source=ncua/",
    ),
    namespaces=(
        (str(RATES_COMMON), "rates_common"),
        (str(FED_RATES), "fed_rates"),
        (str(FDIC_RATES), "fdic_rates"),
        (str(NMDB), "nmdb"),
        (str(APOR), "apor"),
        (str(NCUA_RATES), "ncua_rates"),
        (str(RATES_ENRICHMENT), "rates_enrichment"),
    ),
    enrichment_namespace=str(RATES_ENRICHMENT),
    # No date predicates: a period arrives as a URI (id/rates/common/month/2026-11).
    # Unlike BLS, rates has no period collector either, so the temporal unifier
    # skips the rates. No linker and no cross-source steps.
    entity_namespaces=(
        str(RATES_COMMON), str(FED_RATES), str(FDIC_RATES),
        str(NMDB), str(APOR), str(NCUA_RATES),
    ),
)
