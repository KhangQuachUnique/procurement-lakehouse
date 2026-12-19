"""Parse NSO workbooks into annual observations with source-cell provenance."""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from zipfile import ZipFile

from procurement.silver.nso.reference import geography as geography_labels
from procurement.silver.nso.workbook import _cells

DATASET_CODE = "V04.02"
PARSER_VERSION = "2"
GRDP_DATASET = "V03.10"
_YEAR = re.compile(r"(?:(Sơ bộ|Ước tính)[.\s]+)?(20[0-9]{2})")
_STATUS = {None: "UNMARKED", "Sơ bộ": "PROVISIONAL", "Ước tính": "ESTIMATE"}
_INDICATORS = {
    "B": (
        "Vốn đầu tư thực hiện so với tổng sản phẩm trong nước theo giá thực tế (%)",
        "INVESTMENT_GDP_RATIO_PCT",
        "PERCENT",
        "CURRENT",
        None,
    ),
    "C": (
        "Hệ số ICOR theo giá so sánh 2010 (*)",
        "ICOR",
        "RATIO",
        "CONSTANT",
        2010,
    ),
}


@dataclass(frozen=True)
class NsoObservation:
    dataset_code: str
    year: int
    geo_code: str
    geo_level: str
    indicator_code: str
    breakdown_code: str
    value: Decimal | None
    unit_code: str
    price_basis: str
    base_year: int | None
    publication_status: str
    # Transient diagnostics for workbook validation, excluded from Silver.
    source_cell: str
    missing_reason: str | None

    def business_key(self) -> tuple:
        return (
            self.dataset_code,
            self.year,
            self.geo_code,
            self.geo_level,
            self.indicator_code,
            self.breakdown_code,
            self.unit_code,
            self.price_basis,
            self.base_year,
        )


def _number(raw: str | None, dataset: str, address: str) -> tuple[Decimal | None, str | None]:
    value_text = (raw or "").strip()
    missing = {"": "BLANK", "..": "SOURCE_MISSING"}.get(value_text)
    value = None
    if missing is None:
        try:
            with localcontext() as context:
                context.prec = 24
                amount = Decimal(value_text)
                if not amount.is_finite() or amount != amount.quantize(Decimal("0.000001")):
                    raise InvalidOperation
                value = amount
        except InvalidOperation as exc:
            raise ValueError(f"Invalid {dataset} number in {address}") from exc
    return value, missing


def parse_v0402(workbook: bytes) -> list[NsoObservation]:
    """Read one country-year record per indicator. Preserve blanks and the source status label."""
    cells = _cells(workbook, DATASET_CODE)
    if any(
        key not in {"A1", "B3", "C3"} and not re.fullmatch(r"[ABC](?:[4-9]|[1-9][0-9]+)", key)
        for key in cells
    ):
        raise ValueError("Unexpected V04.02 layout")
    for column, (header, *_) in _INDICATORS.items():
        if cells.get(f"{column}3", "").strip() != header:
            raise ValueError(f"Unexpected {DATASET_CODE} header in {column}3")

    rows = []
    years: set[int] = set()
    row_numbers = sorted(
        {
            int(address[1:])
            for address in cells
            if re.fullmatch(r"[ABC][1-9][0-9]*", address) and int(address[1:]) >= 4
        }
    )
    for row_number in row_numbers:
        label = cells.get(f"A{row_number}", "")
        match = _YEAR.fullmatch(label.strip())
        if match is None:
            raise ValueError(f"Invalid {DATASET_CODE} year label in A{row_number}")
        year = int(match[2])
        if year in years:
            raise ValueError(f"Duplicate {DATASET_CODE} observation year {year}")
        years.add(year)
        for column, (_, indicator, unit, basis, base_year) in _INDICATORS.items():
            address = f"{column}{row_number}"
            raw = cells.get(address)
            value, missing = _number(raw, DATASET_CODE, address)
            rows.append(
                NsoObservation(
                    DATASET_CODE,
                    year,
                    "VN",
                    "COUNTRY",
                    indicator,
                    "TOTAL",
                    value,
                    unit,
                    basis,
                    base_year,
                    _STATUS[match[1]],
                    address,
                    missing,
                )
            )
    if not years or years != set(range(2010, max(years) + 1)):
        raise ValueError(f"Expected continuous {DATASET_CODE} observations starting in 2010")
    if not any(row.value is not None for row in rows):
        raise ValueError("Empty V04.02 observations")
    return rows


_GRDP_TITLE = (
    "Chỉ số phát triển tổng sản phẩm trong nước theo giá so sánh 2010 phân theo địa phương "
    "(Năm trước = 100) chia theo Tỉnh, thành phố và Năm"
)


def _parse_geo(
    workbook: bytes,
    dataset: str,
    title: str,
    indicator: str,
    unit: str,
    basis: str,
    base_year: int | None = None,
) -> list[NsoObservation]:
    cells = _cells(workbook, dataset)
    if cells.get("A1") != title:
        raise ValueError(f"Unexpected {dataset} title or index basis")
    levels = geography_labels(dataset)
    row_numbers = range(4, 4 + len(levels))
    allowed = {"A1", *(f"{col}3" for col in "BCDEFGHI")}
    allowed.update(f"{col}{i}" for col in "ABCDEFGHI" for i in row_numbers)
    if cells.keys() - allowed:
        raise ValueError(f"Unexpected {dataset} layout")

    years = {}
    for year, column in enumerate("BCDEFGHI", start=2018):
        label = cells.get(f"{column}3", "")
        match = _YEAR.fullmatch(label.strip())
        if not match or int(match[2]) != year:
            raise ValueError(f"Invalid {dataset} year label in {column}3")
        years[column] = (year, label, _STATUS[match[1]])

    labels = [cells.get(f"A{i}", "") for i in row_numbers]
    if set(labels) != levels.keys():
        raise ValueError(f"Unexpected province, region or country labels in {dataset}")
    rows = []
    for i, geography in enumerate(labels, start=4):
        key, level = levels[geography]
        for column, (year, label, status) in years.items():
            address = f"{column}{i}"
            raw = cells.get(address)
            value, missing = _number(raw, dataset, address)
            if value is not None and value < 0:
                raise ValueError(f"Negative {dataset} value in {address}")
            if unit == "PERCENT" and value is not None and value > 100:
                raise ValueError(f"Invalid percentage in {address}")
            rows.append(
                NsoObservation(
                    dataset,
                    year,
                    key,
                    level,
                    indicator,
                    "TOTAL",
                    value,
                    unit,
                    basis,
                    base_year,
                    status,
                    address,
                    missing,
                )
            )
    if all(row.value is None for row in rows):
        raise ValueError(f"Empty {dataset} observations")
    return rows


def parse_v0310(workbook: bytes) -> list[NsoObservation]:
    return _parse_geo(
        workbook,
        GRDP_DATASET,
        _GRDP_TITLE,
        "GRDP_INDEX",
        "INDEX",
        "CONSTANT",
        2010,
    )


def parse_v0312(workbook: bytes) -> list[NsoObservation]:
    return _parse_geo(
        workbook,
        "V03.12",
        "Tổng sản phẩm trên địa bàn bình quân đầu người phân theo địa phương chia theo Tỉnh, thành phố và Năm",
        "GRDP_PER_CAPITA",
        "UNKNOWN",
        "UNKNOWN",
    )


def parse_v0263(workbook: bytes) -> list[NsoObservation]:
    return _parse_geo(
        workbook,
        "V02.63",
        "Tỷ lệ thất nghiệp trong độ tuổi lao động phân theo địa phương chia theo Tỉnh/Thành phố và Năm",
        "UNEMPLOYMENT_RATE",
        "PERCENT",
        "NA",
    )


_BUDGET = (
    ("TỔNG CHI(*)", "TOTAL"),
    ("Chi đầu tư phát triển(**)", "DEVELOPMENT"),
    ("Chi phát triển sự nghiệp kinh tế - xã hội(***)", "SOCIOECONOMIC"),
    ("Chi sự nghiệp giáo dục, đào tạo", "EDUCATION"),
    ("Chi sự nghiệp y tế, dân số và gia đình", "HEALTH"),
    ("Chi sự nghiệp khoa học, công nghệ", "SCIENCE"),
    ("Chi văn hoá thông tin; phát thanh truyền hình, thông tấn; thể dục thể thao", "CULTURE"),
    ("Chi đảm bảo xã hội", "SOCIAL_SECURITY"),
    ("Chi sự nghiệp kinh tế, bảo vệ môi trường", "ECONOMY_ENVIRONMENT"),
    ("Chi hoạt động của các cơ quan Quản lý nhà nước, Đảng, đoàn thể", "ADMINISTRATION"),
    ("Chi bổ sung quĩ dự trữ tài chính", "FINANCIAL_RESERVE"),
)
_FUNDING = {
    "C": ("Tổng số", "TOTAL"),
    "D": ("Vốn đầu tư công", "PUBLIC"),
    "E": ("Vốn của các doanh nghiệp Nhà nước và nguồn vốn khác", "SOE_OTHER"),
}
_BLOCKS = {
    4: ("Giá hiện hành (Tỷ đồng)", "INVESTMENT", "BILLION_VND", "CURRENT", None),
    20: ("Cơ cấu (%)", "INVESTMENT_SHARE", "PERCENT", "NA", None),
    36: ("Giá so sánh 2010 (Tỷ đồng)", "INVESTMENT", "BILLION_VND", "CONSTANT", 2010),
    52: ("Chỉ số phát triển (Năm trước = 100)-%", "INVESTMENT_INDEX", "INDEX", "UNSPECIFIED", None),
}


def _national_cell(
    cells: dict[str, str],
    dataset: str,
    address: str,
    label: str,
    year: int,
    indicator: str,
    breakdown: str,
    unit: str,
    basis: str,
    base_year: int | None = None,
) -> NsoObservation:
    match = _YEAR.fullmatch(label.strip())
    if not match or int(match[2]) != year:
        raise ValueError(f"Invalid {dataset} year for {address}")
    raw = cells.pop(address, None)
    value, missing = _number(raw, dataset, address)
    if value is not None and (value < 0 or (unit == "PERCENT" and value > 100)):
        raise ValueError(f"Invalid {dataset} {unit} in {address}")
    return NsoObservation(
        dataset,
        year,
        "VN",
        "COUNTRY",
        indicator,
        breakdown,
        value,
        unit,
        basis,
        base_year,
        _STATUS[match[1]],
        address,
        missing,
    )


def _header(cells: dict[str, str], address: str, expected: str) -> None:
    if cells.pop(address, None) != expected:
        raise ValueError(f"Unexpected NSO header in {address}")


def parse_v0316(workbook: bytes) -> list[NsoObservation]:
    cells = _cells(workbook, "V03.16")
    _header(cells, "A1", "Chi ngân sách Nhà nước chia theo Chỉ tiêu, Loại chi và Năm")
    columns = dict(zip("CDEFGHIJKLMNOPQRSTUV", [2005, *range(2007, 2026)], strict=True))
    labels = {col: cells.pop(f"{col}3", "") for col in columns}
    rows = []
    for start, header, measure, unit, basis in (
        (4, "Giá trị (Tỷ đồng)", "BUDGET_EXPENDITURE", "BILLION_VND", "UNSPECIFIED"),
        (15, "Cơ cấu (%)", "BUDGET_SHARE", "PERCENT", "NA"),
    ):
        _header(cells, f"A{start}", header)
        for i, (category, code) in enumerate(_BUDGET, start):
            _header(cells, f"B{i}", category)
            for col, year in columns.items():
                rows.append(
                    _national_cell(
                        cells,
                        "V03.16",
                        f"{col}{i}",
                        labels[col],
                        year,
                        measure,
                        code,
                        unit,
                        basis,
                    )
                )
    if cells or not any(row.value is not None for row in rows):
        raise ValueError("Unexpected or empty V03.16 layout")
    return rows


def parse_v0408(workbook: bytes) -> list[NsoObservation]:
    cells = _cells(workbook, "V04.08")
    _header(
        cells,
        "A1",
        "Vốn đầu tư thực hiện của khu vực kinh tế Nhà nước phân theo nguồn vốn "
        "chia theo Cách tính, Năm và Nguồn vốn",
    )
    for col, (source, _) in _FUNDING.items():
        _header(cells, f"{col}3", source)
    rows = []
    for start, (header, measure, unit, basis, base_year) in _BLOCKS.items():
        _header(cells, f"A{start}", header)
        for i, year in enumerate(range(2010, 2026), start):
            label = cells.pop(f"B{i}", "")
            for col, (_, code) in _FUNDING.items():
                rows.append(
                    _national_cell(
                        cells,
                        "V04.08",
                        f"{col}{i}",
                        label,
                        year,
                        measure,
                        code,
                        unit,
                        basis,
                        base_year,
                    )
                )
    if cells or not any(row.value is not None for row in rows):
        raise ValueError("Unexpected or empty V04.08 layout")
    return rows


PARSERS = {
    "V03.16": parse_v0316,
    "V04.08": parse_v0408,
    "V02.63": parse_v0263,
    GRDP_DATASET: parse_v0310,
    "V03.12": parse_v0312,
    DATASET_CODE: parse_v0402,
}


def read_workbook(path: Path, dataset: str = DATASET_CODE) -> bytes:
    """Read a standalone workbook or its exact member in the supplied bundle."""
    member = f"{dataset}.xlsx"
    if path.suffix.lower() == ".xlsx":
        return path.read_bytes()
    if path.suffix.lower() == ".zip":
        with ZipFile(path) as bundle:
            if bundle.namelist().count(member) != 1:
                raise ValueError(f"Expected exactly one {member} in the NSO ZIP")
            return bundle.read(member)
    raise ValueError("Expected an XLSX workbook or an NSO ZIP")


def read_bundle(source: Path) -> dict[str, bytes]:
    """Read all supported workbooks from one open ZIP, ignoring unrelated datasets."""
    with ZipFile(source) as bundle:
        names = bundle.namelist()
        if any(names.count(f"{code}.xlsx") != 1 for code in PARSERS):
            raise ValueError("Expected exactly one workbook per NSO dataset")
        return {code: bundle.read(f"{code}.xlsx") for code in PARSERS}
