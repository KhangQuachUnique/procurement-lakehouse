"""Reviewed provincial inputs for VN34. Keep the original territorial grain in Silver."""

import csv
from io import StringIO

from procurement.common.boundaries import VN34
from procurement.silver.nso.parser import NsoObservation, _number
from procurement.silver.nso.reference import PROVINCES, REGIONS
from procurement.silver.nso.workbook import _cells

ANCHOR = "GRDP_2010_2020"
SUPPLEMENT_COUNTS = {ANCHOR: (63, 0), "V02.01": (63 * 15, 0), "PL.V02.31": (34 * 6, 0)}
POP_TITLE = (
    "Diện tích, dân số và mật độ dân số phân theo địa phương chia theo Địa phương, Năm và Chỉ tiêu"
)
RATE_TITLE = (
    "Tỷ lệ thất nghiệp trong độ tuổi lao động phân theo địa phương chia theo Tỉnh/Thành phố và Năm"
)


def _legacy(name: str) -> str:
    return name.replace("Ð", "Đ").replace("Hoà", "Hòa").replace("Hoá", "Hóa")


def _positive(raw, dataset, cell):
    value, _ = _number(raw, dataset, cell)
    if value is None or value <= 0:
        raise ValueError(f"Missing or nonpositive {dataset} at {cell}")
    return value


def parse_anchor(data: bytes) -> list[NsoObservation]:
    # ma_tinh is the book's sequential table number, not a GSO province code.
    codes = {
        _legacy(k).replace("TP.Hồ", "Thành phố Hồ").replace("Thiên Huế", "Thiên - Huế"): v
        for k, v in PROVINCES.items()
    }
    reader = csv.reader(StringIO(data.decode("utf-8-sig")), strict=True)
    if next(reader, []) != [
        "ma_tinh",
        "tinh_thanh_pho",
        "trang_pdf",
        *map(str, range(2015, 2021)),
        "2021_so_bo",
    ]:
        raise ValueError("Unexpected GRDP anchor columns")
    rows = []
    for i, fields in enumerate(reader, 2):
        if len(fields) != 10 or fields[1] not in codes:
            raise ValueError(f"Invalid or duplicate GRDP province on line {i}")
        code = codes.pop(fields[1])
        cell = f"I{i}"
        rows.append(
            NsoObservation(
                ANCHOR,
                2020,
                code,
                "PROVINCE",
                "GRDP",
                "TOTAL",
                _positive(fields[8], ANCHOR, cell),
                "BILLION_VND",
                "CONSTANT",
                2010,
                "UNMARKED",
                cell,
                None,
            )
        )
    if codes:
        raise ValueError("Incomplete 2020 GRDP anchor")
    return rows


def parse_supplement(dataset: str, data: bytes) -> list[NsoObservation]:
    if dataset == ANCHOR:
        return parse_anchor(data)
    cells = _cells(data, dataset)
    population = dataset == "V02.01"
    if cells.get("A1") != (POP_TITLE if population else RATE_TITLE):
        raise ValueError(f"Unexpected {dataset} title")
    if population:
        codes = {k.replace("Ð", "Đ"): v for k, v in PROVINCES.items()}
        regions = {k.replace("Ð", "Đ") for k in REGIONS}
        columns = ["C", "F", "I", "L", "O", "R", "U", "X", "AA", "AD", "AG", "AJ", "AM", "AP", "AS"]
        for year, col in enumerate(columns, 2011):
            prev = col[:-1] + chr(ord(col[-1]) - 1) if col != "AA" else "Z"
            if (
                cells.get(prev + "3") != str(year)
                or cells.get(col + "4") != "Dân số trung bình (Nghìn người)"
            ):
                raise ValueError("Unexpected population year or unit")
        start, first, indicator, unit = 5, 2011, "AVG_POPULATION", "THOUSAND_PERSONS"
    else:
        codes = {
            name if code != "79" else "TP. Hồ Chí Minh": code for code, (name, _) in VN34.items()
        }
        regions = {
            "Đồng bằng sông Hồng",
            "Trung du và miền núi phía Bắc",
            "Bắc Trung Bộ",
            "Duyên hải Nam Trung Bộ và Tây Nguyên",
            "Đông Nam Bộ",
            "Đồng bằng sông Cửu Long",
        }
        columns = list("BCDEFG")
        if [cells.get(col + "3") for col in columns] != [
            "2020",
            "2021",
            "2022",
            "2023",
            "2024",
            "Sơ bộ 2025",
        ]:
            raise ValueError("Unexpected unemployment years")
        start, first, indicator, unit = 4, 2020, "UNEMPLOYMENT_RATE", "PERCENT"
    labels = {**codes, **dict.fromkeys(regions | {"CẢ NƯỚC"})}
    rows = []
    end = start + len(labels)
    for i in range(start, end):
        name = cells.get(f"A{i}")
        if name not in labels:
            raise ValueError(f"Unexpected or duplicate {dataset} geography at A{i}")
        code = labels.pop(name)
        if not code:
            continue
        for year, col in enumerate(columns, first):
            cell = f"{col}{i}"
            value, _ = _number(cells.get(cell), dataset, cell)
            if value is None or (value <= 0 if population else not 0 <= value <= 100):
                raise ValueError(f"Invalid {dataset} at {cell}")
            status = "PROVISIONAL" if not population and year == 2025 else "UNMARKED"
            rows.append(
                NsoObservation(
                    dataset,
                    year,
                    code,
                    "PROVINCE",
                    indicator,
                    "TOTAL",
                    value,
                    unit,
                    "NA",
                    None,
                    status,
                    cell,
                    None,
                )
            )
    if any(key[0] == "A" and key[1:].isdigit() and int(key[1:]) >= end for key in cells):
        raise ValueError("Extra geography rows")
    return rows
