import pytest

from procurement.silver.nso.ingest import validate_bundle
from procurement.silver.nso.supplements import ANCHOR, parse_anchor

HEADER = "ma_tinh,tinh_thanh_pho,trang_pdf,2015,2016,2017,2018,2019,2020,2021_so_bo\n"


@pytest.mark.parametrize("bad", ["", "0", "-1", "NaN"])
def test_invalid_anchor_cannot_fall_back_to_provisional_year(bad):
    with pytest.raises(ValueError, match="I2"):
        parse_anchor((HEADER + f"001,Hà Nội,21,,,,,,{bad},999\n").encode())


def test_duplicate_or_incomplete_anchor_is_rejected():
    line = "001,Hà Nội,21,,,,,,123,999\n"
    with pytest.raises(ValueError, match="duplicate"):
        parse_anchor((HEADER + line + line).encode())
    with pytest.raises(ValueError, match="Incomplete"):
        parse_anchor((HEADER + line).encode())
    with pytest.raises(ValueError, match="Incomplete"):
        validate_bundle({ANCHOR: b""})
