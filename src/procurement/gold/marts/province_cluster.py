"""K-Means trên 34 tỉnh, đầu vào chỉ là mart_province_yearly 2023–2025."""

import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.decomposition import PCA
from sklearn.metrics import silhouette_samples
from sklearn.preprocessing import StandardScaler
from threadpoolctl import threadpool_limits

YEARS = (2023, 2024, 2025)
K = 4
# Bốn chiều, mỗi chiều hai chỉ số nên trọng số bằng nhau.
FEATURES = [
    "grdp_per_capita_estimate",
    "grdp_growth_pct",
    "population_density",
    "unemployment_pct",
    "awarded_packages",
    "award_per_person_million",
    "savings_pct",
    "single_bidder_pct",
]
LOG = ["population_density", "awarded_packages", "award_per_person_million"]
# Tên nhóm gắn với một tỉnh chắc chắn thuộc nhóm. Dữ liệu đổi làm lệch thì dừng để xem lại.
GROUPS = {
    "Hà Nội": (1, "Đầu tàu kinh tế, đấu thầu quy mô lớn"),
    "Ninh Bình": (2, "Tăng trưởng nhanh, ít cạnh tranh"),
    "Đồng Tháp": (3, "Quy mô vừa, cạnh tranh cao"),
    "Cao Bằng": (4, "Quy mô nhỏ, ít cạnh tranh"),
}


def province_clusters(yearly: pd.DataFrame) -> pd.DataFrame:
    d = yearly[yearly.observation_year.isin(YEARS)].copy()
    if len(d) != 34 * len(YEARS) or d.duplicated(["geography_key", "observation_year"]).any():
        raise ValueError("Require 34 provinces in every year")
    d["savings_pct"] = 100 * d.difference_rate.astype(float)
    d["single_bidder_pct"] = 100 * d.single_bidder_rate.astype(float)
    d[FEATURES] = d[FEATURES].astype(float)
    profile = d.groupby(["province", "geography_key"])[FEATURES].mean()
    if not np.isfinite(profile).all().all():
        raise ValueError("Missing clustering input")
    x = profile.copy()
    x[LOG] = np.log1p(x[LOG])
    x = StandardScaler().fit_transform(x) / np.sqrt(2)
    with threadpool_limits(1):
        labels = KMeans(K, n_init=50, random_state=42).fit_predict(x)
        points = PCA(2).fit_transform(x)
    # Giữ hướng trục cố định: phải là giàu hơn, trên là ít đối thủ hơn.
    for axis, column in enumerate(("grdp_per_capita_estimate", "single_bidder_pct")):
        points[:, axis] *= np.sign(np.corrcoef(points[:, axis], profile[column])[0, 1])
    result = profile.reset_index()
    names = {labels[result.province.eq(p).to_numpy().argmax()]: g for p, g in GROUPS.items()}
    if len(names) != K:
        raise ValueError("Clusters changed. Review their names before publishing")
    result["cluster_no"] = [names[i][0] for i in labels]
    result["cluster_name"] = [names[i][1] for i in labels]
    result["silhouette"] = silhouette_samples(x, labels)
    result[["pc1", "pc2"]] = points
    return result
