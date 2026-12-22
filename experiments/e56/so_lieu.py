"""Tiện ích phân tích của E5, E6: gộp 2-3 lần đo (từng số, trung bình, min, max - KHÔNG có khoảng tin cậy), kiểu hình."""

import pandas as pd

# Bảng màu phân loại đã kiểm tra cho người mù màu (dùng đúng thứ tự này khi các mảng nằm cạnh nhau); xám = phần khác
MAU = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
MAU_DAM = {"#257de0", "#008a17", "#6a4ce2", "#ec4647"}        # nền đậm: chữ trong mảng màu trắng
XAM, CHU, CHU_NHAT, LUOI = "#b5b5b5", "#191919", "#666666", "#e6e6e6"
GHI_CHU_LAN_DO = ("Mỗi số đo chỉ có 2–3 lần chạy: báo từng số, trung bình và min–max, **không** tính khoảng tin cậy hay kiểm "
                  "định thống kê.")


def so(df: pd.DataFrame, cac_cot) -> pd.DataFrame:
    """Đổi cột chuỗi của CSV sang số (ô trống -> NaN)."""
    df = df.copy()
    for c in cac_cot:
        if c in df:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def gop(cac_so) -> dict | None:
    """{"cac_lan", "tb", "min", "max", "n"}; không có số nào -> None."""
    ds = [float(x) for x in cac_so if pd.notna(x)]
    return {"cac_lan": ds, "tb": sum(ds) / len(ds), "min": min(ds), "max": max(ds), "n": len(ds)} if ds else None


def chu(g: dict | None, le: int = 1) -> str:
    """'12.3 (11.9–12.8, n=3)'."""
    return "-" if g is None else f"{g['tb']:,.{le}f} ({g['min']:,.{le}f}–{g['max']:,.{le}f}, n={g['n']})"


def cac_lan(g: dict | None, le: int = 1) -> str:
    return "-" if g is None else " / ".join(f"{x:,.{le}f}" for x in g["cac_lan"])


def mb(byte) -> float | None:
    return None if byte is None or pd.isna(byte) else round(float(byte) / 1024 ** 2, 2)


def ke_truc(ax, luoi: str = "y") -> None:
    """Trục và lưới lùi về nền."""
    for canh in ("top", "right", "left" if luoi == "y" else "bottom"):
        ax.spines[canh].set_visible(False)
    for canh in ("bottom", "left"):
        ax.spines[canh].set_color(LUOI)
    ax.grid(axis=luoi, color=LUOI, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(colors=CHU_NHAT, length=0)
    ax.xaxis.label.set_color(CHU_NHAT)
    ax.yaxis.label.set_color(CHU_NHAT)


def khoang(ax, x, g: dict, ngang: bool = False) -> None:
    """Vạch min–max quanh trung bình (ghi rõ trong tiêu đề hình, không phải khoảng tin cậy)."""
    if g["n"] > 1:
        sai = [[g["tb"] - g["min"]], [g["max"] - g["tb"]]]
        kieu = {"fmt": "none", "ecolor": CHU, "elinewidth": 1, "capsize": 3}
        ax.errorbar(g["tb"], x, xerr=sai, **kieu) if ngang else ax.errorbar(x, g["tb"], yerr=sai, **kieu)
