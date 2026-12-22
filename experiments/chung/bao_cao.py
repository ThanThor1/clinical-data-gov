"""Tiện ích phần phân tích: bảng Markdown, hình PNG dpi 200. Phân tích chỉ đọc CSV, chạy lại bao nhiêu lần cũng được."""

import os

import pandas as pd


def bang_md(df: pd.DataFrame) -> str:
    """DataFrame -> bảng Markdown (không cần tabulate); số thực gọn, ô trống -> '-'."""
    def o(v):
        if v is None or (not isinstance(v, (list, dict, str)) and pd.isna(v)):
            return "-"
        if isinstance(v, float):
            return f"{v:.4g}" if abs(v) < 1000 else f"{v:,.0f}"
        return str(v).replace("|", "\\|").replace("\n", " ")

    cot = [str(c) for c in df.columns]
    return "\n".join(["| " + " | ".join(cot) + " |", "|" + "---|" * len(cot)]
                     + ["| " + " | ".join(o(v) for v in d) + " |" for d in df.itertuples(index=False)])


def hinh(thu_muc: str, ten: str, ve, rong: float = 7, cao: float = 4) -> str:
    """ve(ax) vẽ lên một trục; lưu <thu_muc>/<ten>.png dpi 200. Trả về cú pháp ảnh Markdown."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(rong, cao))
    ve(ax)
    fig.tight_layout()
    fig.savefig(os.path.join(thu_muc, f"{ten}.png"), dpi=200)
    plt.close(fig)
    return f"![{ten}]({ten}.png)"


def doc_bang(thu_muc: str, ten: str) -> pd.DataFrame:
    """CSV kết quả thành DataFrame (ô trống giữ là ''); mã viện, lần chạy giữ dạng chuỗi. Không có tệp -> bảng rỗng."""
    tep = os.path.join(thu_muc, ten)
    if not os.path.exists(tep):
        return pd.DataFrame()
    return pd.read_csv(tep, dtype=str, keep_default_na=False)


def ghi_bao_cao(thu_muc: str, tn: str, cac_doan: list[str]) -> str:
    """BAO_CAO_<TN>.md, kèm phần môi trường đọc từ moi_truong.json và các đơn vị THAT_BAI."""
    from experiments.chung.khung import doc_json

    mt = doc_json(os.path.join(thu_muc, "moi_truong.json"), {}) or {}
    td = doc_json(os.path.join(thu_muc, "tien_do.json"), {}) or {}
    hong = [k for k, v in td.get("don_vi", {}).items() if v["trang_thai"] == "THAT_BAI"]
    con = [k for k in td.get("ke_hoach", []) if k not in td.get("don_vi", {})]
    dau = [f"# Kết quả thực nghiệm {tn}", "",
           f"Máy: {mt.get('cpu')}, {mt.get('so_luong')} luồng, RAM {mt.get('ram_gb')} GB, {mt.get('he_dieu_hanh')}. "
           f"Spark {mt.get('spark')}, Delta {mt.get('delta_spark')}, Python {mt.get('python')}. "
           f"Metadata DB {mt.get('metadata_db')}, governance-api {mt.get('governance_api')}. "
           f"Code {mt.get('tag')} ({str(mt.get('commit'))[:10]})."]
    if con:
        dau.append(f"\n**CHƯA CHẠY XONG:** còn {len(con)} phần ({', '.join(con[:10])}{' ...' if len(con) > 10 else ''}).")
    dau.append(f"\nPhần bị loại vì THAT_BAI: {len(hong)}" + (f" ({', '.join(hong)})." if hong else "."))
    truoc = [x for x in mt.get("cac_lan_truoc", []) if x.get("commit") != mt.get("commit")]
    if truoc:
        dau.append("Các lần khởi động trước dùng code khác: " + "; ".join(f"{x.get('thoi_diem')} {x.get('tag')}" for x in truoc) + ".")
    # Sửa harness giữa chừng: ghi tay vào sua_harness.md trong thư mục kết quả (commit nào, sửa gì, đơn vị nào chạy bằng code nào)
    tep_sua = os.path.join(thu_muc, "sua_harness.md")
    sua = [f"## Sửa harness\n\n{open(tep_sua, encoding='utf-8').read().strip()}"] if os.path.exists(tep_sua) else []
    tep = os.path.join(thu_muc, f"BAO_CAO_{tn}.md")
    with open(tep, "w", encoding="utf-8") as f:
        f.write("\n".join(dau) + "\n\n" + "\n\n".join([*cac_doan, *sua]) + "\n")
    return tep
