"""Logical F09 and NSO inputs to E01/E02 for an explicitly pinned shadow release."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from procurement.common.boundaries import VN34
from procurement.gold.core.geography import VIETNAM_63_PROVINCES
from procurement.silver.nso.release import read_release


def economic_indicators(spark: SparkSession, archive: Path, release: str) -> DataFrame:
    observations = read_release(spark, archive, release)
    return observations.select(
        "*",
        F.col("geo_code").alias("geography_key"),
        F.col("year").alias("observation_year"),
        F.lit("EXACT_OBSERVATION").alias("aggregation_policy"),
        F.when(F.col("unit_code") != "UNKNOWN", F.col("value")).alias("canonical_value"),
        F.when(F.col("indicator_code") == "GRDP_INDEX", F.col("value") - 100).alias(
            "grdp_growth_pct"
        ),
    )


_NATIONAL = {
    ("INVESTMENT", "PUBLIC", "CURRENT"): "public_investment_billion_vnd",
    ("INVESTMENT", "SOE_OTHER", "CURRENT"): "soe_other_billion_vnd",
    ("BUDGET_EXPENDITURE", "TOTAL", "UNSPECIFIED"): "budget_total_billion_vnd",
    ("BUDGET_EXPENDITURE", "DEVELOPMENT", "UNSPECIFIED"): "development_expenditure_billion_vnd",
    ("INVESTMENT_GDP_RATIO_PCT", "TOTAL", "CURRENT"): "investment_gdp_pct",
    ("ICOR", "TOTAL", "CONSTANT"): "icor",
}


def _metrics(
    indicator: str,
    breakdown: str,
    basis: str,
    name: str,
    value: str = "canonical_value",
) -> list:
    match = (
        (F.col("indicator_code") == indicator)
        & (F.col("breakdown_code") == breakdown)
        & (F.col("price_basis") == basis)
    )
    return [
        F.max(F.when(match, F.col(field))).alias(name + suffix)
        for field, suffix in ((value, ""), ("publication_status", "_status"))
    ]


def national_macro(facts: DataFrame) -> DataFrame:
    indicators = sorted({key[0] for key in _NATIONAL})
    return (
        facts.where((F.col("geo_level") == "COUNTRY") & F.col("indicator_code").isin(*indicators))
        .groupBy("release_id", "geography_key", "observation_year")
        .agg(*[expr for key, name in _NATIONAL.items() for expr in _metrics(*key, name)])
    )


@dataclass(frozen=True)
class ProvinceMapping:
    dataset: str
    source_key: str
    geography_key: str
    boundary_version: str
    first_year: int
    last_year: int
    evidence: str


def provincial_macro(facts: DataFrame, mappings: list[ProvinceMapping]) -> DataFrame:
    """Use reviewed one-to-one intervals only. No alias inference or regional fallback."""
    valid = {f"GEO_{p.short_code}" for p in VIETNAM_63_PROVINCES}
    unchanged = {
        f"GEO_VN34_{code}": code for code, (_, members) in VN34.items() if len(members) == 1
    }
    entries = []
    seen_sources = set()
    seen_targets = set()
    for m in mappings:
        if m.boundary_version == "VN_34":
            expected = unchanged.get(m.geography_key)
            if expected == "46" and m.dataset == "V02.63":
                expected = "NSO_HUE"
            if expected is None or m.source_key != expected:
                raise ValueError("Only unchanged province observations can be used directly")
        elif m.geography_key not in valid:
            raise ValueError("Invalid province mapping")
        if (
            not m.evidence.strip()
            or not m.boundary_version.strip()
            or m.dataset not in {"V03.10", "V02.63"}
            or not 2018 <= m.first_year <= m.last_year <= 2025
        ):
            raise ValueError("Invalid province mapping")
        for year in range(m.first_year, m.last_year + 1):
            source = (m.dataset, m.source_key, year)
            target = (m.dataset, m.geography_key, year)
            if source in seen_sources or target in seen_targets:
                raise ValueError("Ambiguous province mapping")
            seen_sources.add(source)
            seen_targets.add(target)
            entries.append((*source, m.geography_key, m.boundary_version, m.evidence))
    if not entries:
        raise ValueError("A reviewed province crosswalk is required")
    mapping = facts.sparkSession.createDataFrame(
        entries,
        "dataset_code string, source_key string, observation_year int, geography_key string, "
        "boundary_version string, evidence string",
    )
    provinces = facts.where("geo_level = 'PROVINCE'").withColumnRenamed(
        "geography_key", "source_key"
    )
    matched = mapping.join(provinces, ["dataset_code", "source_key", "observation_year"], "left")
    if matched.where("release_id IS NULL").limit(1).count():
        raise ValueError("Unmatched province mapping")
    return matched.groupBy(
        "release_id", "geography_key", "observation_year", "boundary_version"
    ).agg(
        *_metrics("GRDP_INDEX", "TOTAL", "CONSTANT", "grdp_growth_pct", "grdp_growth_pct"),
        *_metrics("UNEMPLOYMENT_RATE", "TOTAL", "NA", "unemployment_pct"),
        F.sort_array(F.collect_set("evidence")).alias("mapping_evidence"),
    )


def workbook_provinces(
    facts: DataFrame, *, first_year: int, last_year: int, boundary_version: str
) -> DataFrame:
    """Use only one-to-one observations from the reviewed 63-province workbooks."""

    if boundary_version not in {"VN_63", "VN_34"}:
        raise ValueError("Unsupported NSO reporting boundary")
    provinces = {p.gso_code: p for p in VIETNAM_63_PROVINCES}
    modern = boundary_version == "VN_34"
    sources = (
        {code: members for code, (_, members) in VN34.items()}
        if modern
        else {code: (code,) for code in provinces}
    )

    def key(code: str) -> str:
        return "GEO_VN34_" + code if modern else "GEO_" + provinces[code].short_code

    mappings = []
    for code, members in sources.items():
        if len(members) != 1:
            continue
        for dataset in ("V03.10", "V02.63"):
            hue = dataset == "V02.63" and code == "46"
            mappings.append(
                ProvinceMapping(
                    dataset,
                    "NSO_HUE" if hue else code,
                    key(code),
                    boundary_version,
                    first_year,
                    last_year,
                    "NQ 175/2024/QH15 art. 1, NQ 202/2025/QH15"
                    if hue
                    else "NSO label code, NQ 202/2025/QH15",
                )
            )
    direct = provincial_macro(facts, mappings)
    if not modern:
        return direct
    # Keep all 34 targets for procurement. Never copy the rate of a single predecessor.
    targets = facts.sparkSession.createDataFrame(
        [(key(code), len(members)) for code, members in sources.items()],
        "geography_key string, predecessor_count int",
    )
    years = direct.select("release_id", "observation_year", "boundary_version").distinct()
    return years.crossJoin(F.broadcast(targets)).join(
        direct, ["release_id", "observation_year", "boundary_version", "geography_key"], "left"
    )


def provincial_estimates(facts: DataFrame, *, first_year: int, last_year: int) -> DataFrame:
    """Small pinned Silver release only. Keep estimates and source publication flags separate."""
    from decimal import Decimal

    from procurement.silver.nso.supplements import ANCHOR

    if not 2021 <= first_year <= last_year <= 2025:
        raise ValueError("Expected years after the 2020 anchor through 2025")
    datasets = [ANCHOR, "V03.10", "V03.12", "V02.01", "PL.V02.31"]
    # Two 63 × 8 series, population, the 2020 anchor and six years on 34 provinces.
    limit = 2 * 63 * 8 + 63 * 15 + 63 + 34 * 6
    observations = (
        facts.where((F.col("geo_level") == "PROVINCE") & F.col("dataset_code").isin(*datasets))
        .select("release_id", "dataset_code", "geo_code", "year", "value", "publication_status")
        .limit(limit + 1)
        .collect()
    )
    if (
        len(observations) > limit
        or len({r.release_id for r in observations}) != 1
        or not observations[0].release_id
    ):
        raise ValueError("Require one complete provincial NSO release")
    index = {(r.dataset_code, r.geo_code, r.year): r for r in observations}
    if len(index) != len(observations):
        raise ValueError("Duplicate NSO province observation")

    def value(dataset: str, code: str, year: int) -> Decimal:
        r = index.get((dataset, code, year))
        if (
            r is None
            or r.value is None
            or (not 0 <= r.value <= 100 if dataset == "PL.V02.31" else r.value <= 0)
        ):
            raise ValueError(f"Missing or invalid {dataset} {code} {year}")
        return r.value

    def status(dataset, members, year):
        flags = {index[dataset, c, year].publication_status for c in members}
        if len(flags) != 1:
            raise ValueError("Inconsistent publication statuses")
        return flags.pop()

    rows = []
    precision = Decimal("0.000001")
    for key, (_, members) in VN34.items():
        levels = {c: value(ANCHOR, c, 2020) for c in members}
        for year in range(2021, last_year + 1):
            previous = sum(levels.values(), Decimal(0))
            levels = {c: v * value("V03.10", c, year) / 100 for c, v in levels.items()}
            if year < first_year:
                continue
            population = {c: value("V02.01", c, year) for c in members}
            per_capita = sum(
                (n * value("V03.12", c, year) for c, n in population.items()), Decimal(0)
            ) / sum(population.values(), Decimal(0))
            growth = (sum(levels.values(), Decimal(0)) / previous - 1) * 100
            rate = value("PL.V02.31", key, year)
            rows.append(
                (
                    observations[0].release_id,
                    "GEO_VN34_" + key,
                    year,
                    "VN_34",
                    len(members),
                    growth.quantize(precision),
                    status("V03.10", members, year),
                    "DIRECT" if len(members) == 1 else "ESTIMATED",
                    2020,
                    per_capita.quantize(precision),
                    status("V03.12", members, year),
                    "ESTIMATED",
                    "UNKNOWN",
                    rate,
                    status("PL.V02.31", [key], year),
                    "DIRECT",
                )
            )
    return facts.sparkSession.createDataFrame(
        rows,
        "release_id string, geography_key string, observation_year int, boundary_version string, predecessor_count int,"
        "grdp_growth_pct decimal(24,6), grdp_growth_pct_status string, growth_method string, anchor_year int,"
        "grdp_per_capita_estimate decimal(24,6), grdp_per_capita_status string, per_capita_method string, per_capita_price_basis string,"
        "unemployment_pct decimal(24,6), unemployment_pct_status string, unemployment_method string",
    )
