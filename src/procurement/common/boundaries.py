"""VN34 reporting targets per NQ 202/2025/QH15 and QĐ 19/2025/QĐ-TTg.

Each retained numeric code belongs to one predecessor of its target. This
projection works for mixed vintages in one release and is not reversible.
"""

# Target code -> (display name, predecessor GSO codes). Keep the leading zeros.
VN34 = {
    "01": ("Hà Nội", ("01",)),
    "04": ("Cao Bằng", ("04",)),
    "08": ("Tuyên Quang", ("02", "08")),
    "11": ("Điện Biên", ("11",)),
    "12": ("Lai Châu", ("12",)),
    "14": ("Sơn La", ("14",)),
    "15": ("Lào Cai", ("10", "15")),
    "19": ("Thái Nguyên", ("06", "19")),
    "20": ("Lạng Sơn", ("20",)),
    "22": ("Quảng Ninh", ("22",)),
    "24": ("Bắc Ninh", ("24", "27")),
    "25": ("Phú Thọ", ("16", "17", "25")),
    "31": ("Hải Phòng", ("30", "31")),
    "33": ("Hưng Yên", ("33", "34")),
    "37": ("Ninh Bình", ("35", "36", "37")),
    "38": ("Thanh Hóa", ("38",)),
    "40": ("Nghệ An", ("40",)),
    "42": ("Hà Tĩnh", ("42",)),
    "44": ("Quảng Trị", ("44", "45")),
    "46": ("Huế", ("46",)),
    "48": ("Đà Nẵng", ("48", "49")),
    "51": ("Quảng Ngãi", ("51", "62")),
    "52": ("Gia Lai", ("52", "64")),
    "56": ("Khánh Hòa", ("56", "58")),
    "66": ("Đắk Lắk", ("54", "66")),
    "68": ("Lâm Đồng", ("60", "67", "68")),
    "75": ("Đồng Nai", ("70", "75")),
    "79": ("Hồ Chí Minh", ("74", "77", "79")),
    "80": ("Tây Ninh", ("72", "80")),
    "82": ("Đồng Tháp", ("82", "87")),
    "86": ("Vĩnh Long", ("83", "84", "86")),
    "91": ("An Giang", ("89", "91")),
    "92": ("Cần Thơ", ("92", "93", "94")),
    "96": ("Cà Mau", ("95", "96")),
}

TARGET_BY_GSO = {old: code for code, (_, sources) in VN34.items() for old in sources}
