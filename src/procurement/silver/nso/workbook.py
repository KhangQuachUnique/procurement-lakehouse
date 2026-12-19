"""Read raw NSO XLSX cells without evaluating formulas."""

import io
import posixpath
from xml.etree import ElementTree as ET
from zipfile import ZipFile

_SHEET_NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
_REL_ID = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"


def _cells(workbook: bytes, dataset: str) -> dict[str, str]:
    with ZipFile(io.BytesIO(workbook)) as archive:
        book = ET.fromstring(archive.read("xl/workbook.xml"))
        sheet = book.find(f"m:sheets/m:sheet[@name='{dataset}']", _SHEET_NS)
        if sheet is None:
            raise ValueError(f"Missing sheet {dataset}")
        relations = ET.fromstring(archive.read("xl/_rels/workbook.xml.rels"))
        target = next(
            (rel.attrib["Target"] for rel in relations if rel.get("Id") == sheet.get(_REL_ID)),
            None,
        )
        if target is None:
            raise ValueError(f"Missing worksheet relation for {dataset}")
        sheet_path = target.lstrip("/") if target.startswith("/") else posixpath.join("xl", target)
        root = ET.fromstring(archive.read(posixpath.normpath(sheet_path)))
        shared = []
        if "xl/sharedStrings.xml" in archive.namelist():
            strings = ET.fromstring(archive.read("xl/sharedStrings.xml"))
            shared = [
                "".join(node.text or "" for node in item.findall(".//m:t", _SHEET_NS))
                for item in strings.findall("m:si", _SHEET_NS)
            ]
        cells = {}
        for cell in root.findall("m:sheetData/m:row/m:c", _SHEET_NS):
            if cell.find("m:f", _SHEET_NS) is not None:
                raise ValueError(f"Unexpected formula in {dataset} {cell.attrib['r']}")
            value = cell.findtext("m:v", namespaces=_SHEET_NS)
            kind = cell.get("t")
            if kind == "s" and value is not None:
                value = shared[int(value)]
            if kind == "inlineStr":
                value = "".join(node.text or "" for node in cell.findall(".//m:t", _SHEET_NS))
            if value is not None:
                address = cell.attrib["r"]
                if address in cells:
                    raise ValueError(f"Duplicate {dataset} cell {address}")
                cells[address] = value
        return cells
