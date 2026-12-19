"""Stable NSO label codes for the reviewed 63-province files, not a boundary crosswalk."""

REGIONS = {
    "Ðồng bằng sông Hồng": "R01",
    "Trung du và miền núi phía Bắc": "R02",
    "Bắc Trung Bộ và Duyên hải miền Trung": "R03",
    "Tây Nguyên": "R04",
    "Ðông Nam Bộ": "R05",
    "Ðồng bằng sông Cửu Long": "R06",
}
PROVINCES = {
    "Hà Nội": "01",
    "Vĩnh Phúc": "16",
    "Bắc Ninh": "27",
    "Quảng Ninh": "22",
    "Hải Dương": "30",
    "Hải Phòng": "31",
    "Hưng Yên": "33",
    "Thái Bình": "34",
    "Hà Nam": "35",
    "Nam Ðịnh": "36",
    "Ninh Bình": "37",
    "Hà Giang": "02",
    "Cao Bằng": "04",
    "Bắc Kạn": "06",
    "Tuyên Quang": "08",
    "Lào Cai": "10",
    "Yên Bái": "15",
    "Thái Nguyên": "19",
    "Lạng Sơn": "20",
    "Bắc Giang": "24",
    "Phú Thọ": "25",
    "Ðiện Biên": "11",
    "Lai Châu": "12",
    "Sơn La": "14",
    "Hoà Bình": "17",
    "Thanh Hoá": "38",
    "Nghệ An": "40",
    "Hà Tĩnh": "42",
    "Quảng Bình": "44",
    "Quảng Trị": "45",
    "Thừa Thiên Huế": "46",
    "Ðà Nẵng": "48",
    "Quảng Nam": "49",
    "Quảng Ngãi": "51",
    "Bình Ðịnh": "52",
    "Phú Yên": "54",
    "Khánh Hoà": "56",
    "Ninh Thuận": "58",
    "Bình Thuận": "60",
    "Kon Tum": "62",
    "Gia Lai": "64",
    "Ðắk Lắk": "66",
    "Ðắk Nông": "67",
    "Lâm Ðồng": "68",
    "Bình Phước": "70",
    "Tây Ninh": "72",
    "Bình Dương": "74",
    "Ðồng Nai": "75",
    "Bà Rịa - Vũng Tàu": "77",
    "TP.Hồ Chí Minh": "79",
    "Long An": "80",
    "Tiền Giang": "82",
    "Bến Tre": "83",
    "Trà Vinh": "84",
    "Vĩnh Long": "86",
    "Ðồng Tháp": "87",
    "An Giang": "89",
    "Kiên Giang": "91",
    "Cần Thơ": "92",
    "Hậu Giang": "93",
    "Sóc Trăng": "94",
    "Bạc Liêu": "95",
    "Cà Mau": "96",
}


def _labour_label(label: str) -> str:
    """Reproduce V02.63's spelling for validation only. Never use this as a crosswalk."""
    return (
        label.replace("Ð", "Đ")
        .replace("Hoà", "Hòa")
        .replace("Hoá", "Hóa")
        .replace("TP.Hồ", "TP. Hồ")
        .replace("Duyên", "duyên")
        .replace("Thừa Thiên Huế", "Huế")
    )


def geography(dataset: str) -> dict[str, tuple[str, str]]:
    labels = {name: (code, "PROVINCE") for name, code in PROVINCES.items()}
    labels.update({name: (code, "REGION") for name, code in REGIONS.items()})
    if dataset == "V02.63":
        labels = {_labour_label(name): pair for name, pair in labels.items()}
        labels["CẢ NƯỚC"] = ("VN", "COUNTRY")
        # Keep this source label separate until its applicable boundary is verified.
        labels["Huế"] = ("NSO_HUE", "PROVINCE")
    return labels
