from __future__ import annotations

import io
from decimal import Decimal
from xml.sax.saxutils import escape
from zipfile import ZipFile

import pytest

from procurement.silver.nso.parser import (
    parse_v0310,
    parse_v0402,
    read_workbook,
)
from procurement.silver.nso.reference import PROVINCES, REGIONS


def workbook_fixture(
    *,
    second_year: str = "Sơ bộ.2011",
    amount: str = "38.14",
    icor_header: str = "Hệ số ICOR theo giá so sánh 2010 (*)",
) -> bytes:
    rows = (
        (
            "3",
            inline(
                "B3", "Vốn đầu tư thực hiện so với tổng sản phẩm trong nước theo giá thực tế (%)"
            )
            + inline("C3", icor_header),
        ),
        ("4", inline("A4", "2010") + inline("B4", amount) + inline("C4", "..")),
        ("5", inline("A5", second_year) + inline("C5", "5.5")),
    )
    return _workbook("V04.02", rows)


def inline(address: str, value: str) -> str:
    return f'<c r="{address}" t="inlineStr"><is><t>{escape(value)}</t></is></c>'


def _workbook(sheet, rows):
    ns = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    rel = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    buf = io.BytesIO()

    with ZipFile(buf, "w") as archive:
        archive.writestr(
            "xl/workbook.xml",
            f"""
            <workbook xmlns="{ns}" xmlns:r="{rel}">
              <sheets><sheet name="{sheet}" sheetId="1" r:id="rId1"/></sheets>
            </workbook>
        """,
        )
        archive.writestr(
            "xl/_rels/workbook.xml.rels",
            '<Relationships><Relationship Id="rId1" Target="worksheets/sheet1.xml"/></Relationships>',
        )
        archive.writestr(
            "xl/worksheets/sheet1.xml",
            f"""
            <worksheet xmlns="{ns}"><sheetData>
              {"".join(f'<row r="{num}">{cells}</row>' for num, cells in rows)}
            </sheetData></worksheet>
        """,
        )
    return buf.getvalue()


def test_v0402_preserves_raw_values_status_and_missing(tmp_path):
    workbook = workbook_fixture()
    path = tmp_path / "nso.zip"
    with ZipFile(path, "w") as archive:
        archive.writestr("V04.02.xlsx", workbook)

    rows = parse_v0402(read_workbook(path))
    assert len(rows) == 4
    assert {row.geo_code for row in rows} == {"VN"}
    by_cell = {row.source_cell: row for row in rows}
    assert (by_cell["B4"].value, by_cell["B4"].unit_code) == (Decimal("38.14"), "PERCENT")
    assert by_cell["C4"].value is None and by_cell["C4"].missing_reason == "SOURCE_MISSING"
    assert by_cell["B5"].value is None and by_cell["B5"].missing_reason == "BLANK"
    assert by_cell["C5"].publication_status == "PROVISIONAL"
    assert by_cell["C5"].price_basis == "CONSTANT" and by_cell["C5"].base_year == 2010


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"amount": "NaN"}, "Invalid V04.02 number"),
        ({"icor_header": "ICOR giá hiện hành"}, "Unexpected V04.02 header"),
        ({"second_year": "2010"}, "Duplicate V04.02 observation year"),
        ({"second_year": "2012"}, "Expected continuous V04.02 observations"),
    ],
)
def test_v0402_refuses_unproven_layout_or_values(changes, message):
    with pytest.raises(ValueError, match=message):
        parse_v0402(workbook_fixture(**changes))


def grdp_fixture(**overrides):
    cells = {
        "A1": "Chỉ số phát triển tổng sản phẩm trong nước theo giá so sánh 2010 phân theo địa phương "
        "(Năm trước = 100) chia theo Tỉnh, thành phố và Năm",
        **{f"{col}3": str(year) for year, col in enumerate("BCDEFG", start=2018)},
        "H3": "Sơ bộ 2024",
        "I3": "Ước tính 2025",
        **{f"A{i}": geo for i, geo in enumerate(sorted(REGIONS | PROVINCES), start=4)},
        "B4": "..",
        "H4": "99.5",
        "I4": "101",
        **overrides,
    }
    rows = {}
    for address, value in cells.items():
        number = address[1:]
        rows[number] = rows.get(number, "") + inline(address, value)
    return _workbook("V03.10", rows.items())


def test_v0310_keeps_index_and_status_by_year():
    rows = parse_v0310(grdp_fixture())
    assert len(rows) == 552
    by_cell = {row.source_cell: row for row in rows}
    assert by_cell["B4"].missing_reason == "SOURCE_MISSING"
    assert by_cell["C4"].missing_reason == "BLANK"
    assert by_cell["H4"].value == Decimal("99.5")
    assert by_cell["H4"].publication_status == "PROVISIONAL"
    assert by_cell["I4"].publication_status == "ESTIMATE"
    assert all(
        (row.price_basis, row.base_year, row.unit_code) == ("CONSTANT", 2010, "INDEX")
        for row in rows
    )


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"A1": "Giá hiện hành"}, "title"),
        ({"I3": "2024"}, "year label"),
        ({"A4": "Chưa rõ"}, "province"),
        ({"A4": "Hà Nội", "A5": "Hà Nội"}, "province"),
        ({"J3": "2026"}, "layout"),
        ({"I4": "-2"}, "Negative"),
        ({"I4": "100.000000001"}, "Invalid"),
        ({"H4": "", "I4": ".."}, "Empty"),
    ],
)
def test_v0310_rejects_unreviewed_or_invalid_data(changes, message):
    with pytest.raises(ValueError, match=message):
        parse_v0310(grdp_fixture(**changes))


def _national_workbook(code, cells):
    rows = {}
    for cell, value in cells.items():
        rows[cell[1:]] = rows.get(cell[1:], "") + inline(cell, value)
    return _workbook(code, rows.items())


def test_budget_blocks_and_missing_year():
    from procurement.silver.nso.parser import _BUDGET, parse_v0316

    cells = {
        "A1": "Chi ngân sách Nhà nước chia theo Chỉ tiêu, Loại chi và Năm",
        "A4": "Giá trị (Tỷ đồng)",
        "A15": "Cơ cấu (%)",
        "C4": "1000",
        "C15": "100",
        "V5": "..",
    }
    for start in (4, 15):
        for i, (label, _) in enumerate(_BUDGET, start):
            cells[f"B{i}"] = label
    for col, year in zip("CDEFGHIJKLMNOPQRSTUV", [2005, *range(2007, 2026)], strict=True):
        cells[f"{col}3"] = str(year)
    rows = parse_v0316(_national_workbook("V03.16", cells))
    assert len(rows) == 440 and not any(r.year == 2006 for r in rows)
    indexed = {r.source_cell: r for r in rows}
    assert indexed["C4"].unit_code == "BILLION_VND"
    assert indexed["C15"].unit_code == "PERCENT"
    assert indexed["V5"].missing_reason == "SOURCE_MISSING"
    cells["D3"] = "2006"
    with pytest.raises(ValueError, match="year"):
        parse_v0316(_national_workbook("V03.16", cells))


def test_investment_separates_price_blocks_and_checks_sources():
    from procurement.silver.nso.parser import _BLOCKS, parse_v0408

    cells = {
        "A1": "Vốn đầu tư thực hiện của khu vực kinh tế Nhà nước phân theo nguồn vốn "
        "chia theo Cách tính, Năm và Nguồn vốn",
        "C3": "Tổng số",
        "D3": "Vốn đầu tư công",
        "E3": "Vốn của các doanh nghiệp Nhà nước và nguồn vốn khác",
        "C52": "..",
        "D19": "850687",
        "D35": "69",
        "D51": "523595",
        "D67": "122.9",
    }
    for start, (label, *_) in _BLOCKS.items():
        cells[f"A{start}"] = label
        for i, year in enumerate(range(2010, 2026), start):
            cells[f"B{i}"] = str(year)
    rows = parse_v0408(_national_workbook("V04.08", cells))
    assert len(rows) == 192
    indexed = {r.source_cell: r for r in rows}
    assert indexed["D19"].price_basis == "CURRENT"
    assert indexed["D35"].unit_code == "PERCENT"
    assert indexed["D51"].base_year == 2010
    assert indexed["D67"].unit_code == "INDEX"
    assert indexed["C52"].value is None
    for address, value in [("D35", "101"), ("E3", "Vốn đầu tư công"), ("A52", "Giá hiện hành")]:
        with pytest.raises(ValueError):
            parse_v0408(_national_workbook("V04.08", {**cells, address: value}))


def test_release_rejects_missing_workbooks_before_spark(tmp_path):
    from procurement.silver.nso.parser import read_bundle

    path = tmp_path / "incomplete.zip"
    with ZipFile(path, "w") as bundle:
        bundle.writestr("V04.02.xlsx", workbook_fixture())
    with pytest.raises(ValueError, match="exactly one"):
        read_bundle(path)


@pytest.mark.parametrize("amount", ["100.1234567", "1000000000000000000"])
def test_amount_must_fit_decimal_24_6_without_rounding(amount):
    with pytest.raises(ValueError, match="Invalid V04.02 number"):
        parse_v0402(workbook_fixture(amount=amount))


def test_observation_key_excludes_amount_and_status_but_distinguishes_basis():
    from dataclasses import replace

    row = parse_v0402(workbook_fixture())[0]
    corrected = replace(row, value=Decimal("1.123456"), publication_status="PROVISIONAL")
    assert row.business_key() == corrected.business_key()
    assert row.business_key() != replace(row, price_basis="CONSTANT", base_year=2010).business_key()
