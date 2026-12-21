"""Các công thức thống kê của phần phân tích (thuần Python, có pytest)."""

import math
from typing import Optional

Z95 = 1.959963984540054


def wilson(k: int, n: int, z: float = Z95) -> tuple[Optional[float], Optional[float], Optional[float]]:
    """(tỷ lệ, cận dưới, cận trên) của khoảng tin cậy Wilson; n = 0 -> (None, None, None)."""
    if n == 0:
        return None, None, None
    if not 0 <= k <= n:
        raise ValueError(f"k = {k} phải trong [0, {n}]")
    p = k / n
    mau = 1 + z * z / n
    tam = (p + z * z / (2 * n)) / mau
    nua = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / mau
    return p, max(0.0, tam - nua), min(1.0, tam + nua)


def chi_so(tp: int, fp: int, fn: int, tn: int) -> dict:
    """precision, recall, F1, FPR; mẫu số 0 -> None."""
    def chia(a, b):
        return a / b if b else None

    p, r = chia(tp, tp + fp), chia(tp, tp + fn)
    f1 = None if p is None or r is None or p + r == 0 else 2 * p * r / (p + r)
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "precision": p, "recall": r, "f1": f1, "fpr": chia(fp, fp + tn)}


def phan_vi(cac_so, q: float) -> Optional[float]:
    """Phân vị q (0..1), nội suy tuyến tính như numpy."""
    s = sorted(cac_so)
    if not s:
        return None
    vt = (len(s) - 1) * q
    a, b = math.floor(vt), math.ceil(vt)
    return s[a] + (s[b] - s[a]) * (vt - a)


def pt(x, le: int = 1) -> str:
    """0.123 -> '12.3%'; None -> '-'."""
    return "-" if x is None else f"{x * 100:.{le}f}%"


def wilson_chu(k: int, n: int) -> str:
    p, a, b = wilson(k, n)
    return "-" if p is None else f"{k}/{n} = {pt(p)} [{pt(a)}, {pt(b)}]"
