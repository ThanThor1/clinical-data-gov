"""E3 - bảng và hình. Phép so lineage làm lại ở đây từ lineage_chuan.csv hiện tại: tác giả sửa chuẩn thì chỉ cần chạy lại phân tích."""

import os

import pandas as pd
import yaml

from experiments.chung import duong_dan as dd
from experiments.chung.bao_cao import bang_md, doc_bang, ghi_bao_cao, hinh
from experiments.chung.khung import doc_csv, ghi_csv
from experiments.chung.thong_ke import phan_vi, pt, wilson_chu
from experiments.e34 import so_canh

CACH = {"tat_ca": "mọi cạnh, không xét loại", "chi_truc_tiep": "chỉ cạnh trực tiếp",
        "ca_loai": "mọi cạnh, phải đúng cả loại"}
KIEU = {"sua_1_o": "sửa 1 ô", "xoa_1_dong": "xóa 1 dòng", "them_1_dong": "thêm 1 dòng", "ghi_de_ca_bang": "ghi đè cả bảng"}


def cot_ai_ready() -> list[tuple[str, str]]:
    """(bảng, cột) của 3 bảng AI-ready theo hợp đồng."""
    kq = []
    for bang in ("ai_ready_encounters", "ai_ready_vitals", "ai_ready_labs"):
        with open(os.path.join(dd.ROOT, "contracts", f"{bang}.yaml"), encoding="utf-8") as f:
            kq += [(bang, c) for c in yaml.safe_load(f)["columns"]]
    return kq


def _dung(cot: pd.Series) -> pd.Series:
    return cot == "True"


def _so_nguyen(df, *cot):
    for c in cot:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def _lineage(thu_muc: str, tep_chuan: str) -> tuple[list[str], dict]:
    thu_dong = doc_csv(os.path.join(thu_muc, "E3_canh_he_thong.csv"))
    if not thu_dong:
        return [], {}
    chuan, thu, cot_ai = so_canh.doc_chuan(tep_chuan), so_canh.canh_cua(thu_dong), cot_ai_ready()

    def loc(canh, dk):
        return {k: v for k, v in canh.items() if dk(k)}

    pham_vi = {"toàn bộ": (chuan, thu),
               "raw → standardized → AI-ready": tuple(loc(c, lambda k: k[0] != so_canh.NGUON_GOC) for c in (chuan, thu)),
               "Challenge 2012 → raw": tuple(loc(c, lambda k: k[0] == so_canh.NGUON_GOC) for c in (chuan, thu)),
               "chỉ cạnh trên đường tới cột AI-ready": tuple(so_canh.tren_duong_toi_ai(c, cot_ai) for c in (chuan, thu))}
    bang, chinh = [], {}
    for ten, (a, b) in pham_vi.items():
        for cach, k in so_canh.so_sanh(a, b).items():
            chinh.setdefault(ten, {})[cach] = k
            bang.append({"Phạm vi": ten, "Cách so": CACH[cach], "Cạnh chuẩn": k["so_canh_chuan"],
                         "Cạnh hệ thống": k["so_canh_he_thong"], "Đúng": k["dung"], "Thừa": k["thua"], "Thiếu": k["thieu"],
                         "Precision": pt(k["precision"]), "Recall": pt(k["recall"])})
    lech = so_canh.canh_lech(chuan, thu)
    ghi_csv(os.path.join(thu_muc, "E3_canh_lech.csv"), lech, list(lech[0]) if lech else ["lech"])
    doan = ["## Lineage: so với đồ thị chuẩn soạn tay (lineage_chuan.csv)", bang_md(pd.DataFrame(bang)),
            "Cạnh lấy từ sổ đăng ký nguồn (Challenge 2012 → raw) được hệ thống ghi mặc định là trực tiếp, không phân loại; dòng "
            "\"phải đúng cả loại\" của phạm vi này vì vậy phản ánh việc hệ thống không có thông tin loại."]
    truy = {"mọi cạnh": so_canh.truy_ve_raw(chuan, thu, cot_ai),
            "chỉ cạnh trực tiếp": so_canh.truy_ve_raw(*({k: v for k, v in c.items() if v == so_canh.TRUC_TIEP}
                                                       for c in (chuan, thu)), cot_ai)}
    ghi_csv(os.path.join(thu_muc, "E3_cot_ai_truy_ve_raw.csv"), [{"canh_dung": t, **d} for t, ds in truy.items() for d in ds])
    chinh["cot_ai_ready_truy_ve_raw"] = {t: {k: sum(d[k] for d in ds if d["chuan_co_goc"]) for k in ("truy_duoc", "du_goc", "dung_goc")}
                                         | {"tong": sum(d["chuan_co_goc"] for d in ds)} for t, ds in truy.items()}
    doan += ["### Cột AI-ready đi ngược được về cột raw", bang_md(pd.DataFrame([
        {"Đi theo": t, "Tới ít nhất một cột raw": wilson_chu(k["truy_duoc"], k["tong"]),
         "Tới đủ mọi cột raw của chuẩn": wilson_chu(k["du_goc"], k["tong"]),
         "Đúng bằng tập của chuẩn": wilson_chu(k["dung_goc"], k["tong"])} for t, k in chinh["cot_ai_ready_truy_ve_raw"].items()])),
             f"Mẫu số: các cột mà đồ thị chuẩn cũng đi được về raw, trên tổng {len(cot_ai)} cột AI-ready."]
    if lech:
        doan += [f"### Cạnh thừa, thiếu, sai loại ({len(lech)}; đủ trong E3_canh_lech.csv)", bang_md(pd.DataFrame(lech))]
    vp = doc_bang(thu_muc, "E3_lineage_vi_pham.csv")
    if len(vp):
        chinh["vi_pham"] = {d["error_type"]: int(d["so_vi_pham"]) for _, d in vp.iterrows()}
        doan += ["### Cảnh báo lineage sau lần chạy sạch (LINEAGE_FALLBACK > 0: có bảng phải dùng danh sách viết tay)", bang_md(vp.drop(columns="don_vi"))]
    return doan, chinh


def _bmi(thu_muc) -> tuple[list[str], dict]:
    d = doc_bang(thu_muc, "E3_bmi.csv")
    if not len(d):
        return [], {}
    return (["## Lineage khi đổi công thức (BMI không còn dùng chiều cao)",
             bang_md(d[["luot", "bang_duoc_ghi", "co_lineage_changed", "muc", "canh_height_bmi_truoc", "canh_height_bmi_sau",
                        "canh_bot", "canh_them", "drift", "do_thi_tro_ve"]])],
            {r["luot"]: {k: r[k] == "True" for k in ("bang_duoc_ghi", "co_lineage_changed", "canh_height_bmi_truoc",
                                                     "canh_height_bmi_sau", "do_thi_tro_ve")} for _, r in d.iterrows()})


def _provenance(thu_muc) -> tuple[list[str], dict]:
    doan, chinh = [], {}
    phu = doc_bang(thu_muc, "E3_phu_provenance.csv")
    if len(phu):
        dong = []
        for ten, d in [*phu.groupby("bang", sort=False), ("tổng", phu)]:
            xet = d[d["du_lo"] != ""]
            dong.append({"Bảng": ten, "Truy được về lô raw": wilson_chu(int(_dung(d["truy_duoc"]).sum()), len(d)),
                         "Đủ đúng các lô được nhận của lần chạy": wilson_chu(int(_dung(xet["du_lo"]).sum()), len(xet)),
                         "Có lô không được nhận": int((d["co_lo_khong_duoc_nhan"] != "0").sum())})
        chinh["phien_ban_ai_ready"] = {"tong": len(phu), "truy_duoc": int(_dung(phu["truy_duoc"]).sum()),
                                       "xet_du_lo": int((phu["du_lo"] != "").sum()), "du_lo": int(_dung(phu["du_lo"]).sum())}
        doan += ["## Provenance: phiên bản AI-ready truy được về lô raw", bang_md(pd.DataFrame(dong))]
    tv = doc_bang(thu_muc, "E3_truy_vet.csv")
    if len(tv):
        _so_nguyen(tv, "ms")
        dong = []
        for (bang, ham), d in tv.groupby(["bang", "ham"], sort=False):
            dong.append({"Bảng": bang, "Hàm": ham, "Số lần": len(d), "Trung bình (ms)": float(d["ms"].mean()),
                         "p50 (ms)": phan_vi(d["ms"], 0.5), "p95 (ms)": phan_vi(d["ms"], 0.95),
                         "Số lô": next((x for x in d["so_lo"] if x), "")})
        chinh["truy_vet_ms"] = {f"{r['Bảng']}/{r['Hàm']}": {"tb": r["Trung bình (ms)"], "p50": r["p50 (ms)"],
                                                           "p95": r["p95 (ms)"]} for r in dong}
        doan += ["### Thời gian truy vết", bang_md(pd.DataFrame(dong))]
    g = doc_bang(thu_muc, "E3_ghi_ngoai.csv")
    if len(g):
        thu, dc = g[g["kieu"] != "doi_chung"], g[g["kieu"] == "doi_chung"]
        dong = []
        for (kieu, bt), d in thu.groupby(["kieu", "bien_the"], sort=False):
            chan = int(_dung(d["bi_chan"]).sum())
            chinh.setdefault("ghi_ngoai", {})[kieu + (f"/{bt}" if bt else "")] = {"thu": len(d), "chan": chan}
            dong.append({"Kiểu ghi": KIEU[kieu] + (f" ({bt.replace('_', ' ')})" if bt else ""), "Bị chặn": wilson_chu(chan, len(d)),
                         "Báo đúng bảng": wilson_chu(int(_dung(d["bao_dung_bang"]).sum()), len(d)),
                         "Phải chạy lại pipeline để khôi phục": int((d["khoi_phuc"] == "chạy lại pipeline").sum())})
        oan = int(_dung(dc["bi_chan"]).sum())
        chinh["ghi_ngoai_doi_chung"] = {"thu": len(dc), "bi_chan_oan": oan}
        doan += ["## Provenance: bảng standardized bị ghi ngoài pipeline", bang_md(pd.DataFrame(dong)) if dong else "",
                 f"Đối chứng (không ghi ngoài, hoặc đã RESTORE đủ các tệp cũ): bị chặn oan {oan}/{len(dc)} lần.",
                 "Phép kiểm so tập tệp Parquet của bảng với MỌI phiên bản pipeline từng ghi. Hệ quả: ghi lại nội dung y hệt vẫn bị "
                 "chặn vì tệp là tệp mới; ngược lại, đưa bảng về đúng một phiên bản cũ của pipeline (Delta RESTORE) thì được "
                 "nhận, nên thực nghiệm này không chứng minh hệ thống phát hiện được việc lùi bảng về phiên bản cũ."]
    r = doc_bang(thu_muc, "E3_sua_raw.csv")
    if len(r):
        n, bao = len(r), int(_dung(r["bao_unsubmitted"]).sum())
        loai, chi_ra = int(_dung(r["bi_loai_khoi_lan_chay"]).sum()), int(_dung(r["verify_version_chi_ra_tep"]).sum())
        chinh["sua_raw"] = {"so_tep": n, "bao_unsubmitted": bao, "bi_loai": loai, "verify_version_chi_ra": chi_ra,
                            "bao_oan": int(r["so_bao_oan"].iloc[0]), "con_bao_sau_khoi_phuc": int(r["con_bao_sau_khoi_phuc"].iloc[0])}
        doan += ["## Provenance: sửa tệp raw đã báo gửi mà không báo lại", bang_md(pd.DataFrame([{
            "Tệp bị sửa": n, "UNSUBMITTED_RAW_FILE": wilson_chu(bao, n), "Tệp bị loại khỏi lần chạy": wilson_chu(loai, n),
            "verify_version chỉ ra đúng tệp": wilson_chu(chi_ra, n), "Tệp khác bị báo oan": chinh["sua_raw"]["bao_oan"],
            "Còn báo sau khi khôi phục": chinh["sua_raw"]["con_bao_sau_khoi_phuc"]}])),
            bang_md(r[["vien", "loai_bang", "cot_bi_sua", "bao_unsubmitted", "muc", "bi_loai_khoi_lan_chay",
                       "verify_version_chi_ra_tep"]])]
    return doan, chinh


def _catalog(thu_muc) -> tuple[list[str], dict]:
    c = doc_bang(thu_muc, "E3_catalog.csv")
    if not len(c):
        return [], {}
    chinh = {n: {"thay": int(_dung(d["phat_hien"]).sum()), "tong": len(d)} for n, d in c.groupby("nhom", sort=False)}
    doan = ["## Đối chiếu catalog: dữ liệu trong kho mà không đăng ký",
            "Phát hiện " + "; ".join(f"{t}: {chinh[k]['thay']}/{chinh[k]['tong']}" for k, t in
                                     (("chinh", "5 mục chính"), ("bo_sung", "mục bổ sung")) if k in chinh) + ".",
            bang_md(c[["nhom", "tang", "ten", "mo_ta", "phat_hien", "bang_bi_bao", "co_vi_pham"]])]
    dc = doc_bang(thu_muc, "E3_catalog_doi_chung.csv")
    if len(dc):
        chinh["doi_chung"] = dc.drop(columns="don_vi").iloc[0].to_dict()
        doan.append(bang_md(dc.drop(columns="don_vi")))
    return doan, chinh


def phan_tich(thu_muc: str, thu_nhanh: bool = False, tep_chuan: str = so_canh.TEP_CHUAN) -> dict:
    doan, chinh = [], {"thu_nhanh": thu_nhanh}
    for ten, (d, k) in (("lineage", _lineage(thu_muc, tep_chuan)), ("bmi", _bmi(thu_muc)), ("provenance", _provenance(thu_muc)),
                        ("catalog", _catalog(thu_muc))):
        doan += d
        if k:
            chinh[ten] = k
    if "toàn bộ" in chinh.get("lineage", {}):
        def ve(ax):
            pv = [(t, v) for t, v in chinh["lineage"].items() if isinstance(v, dict) and "tat_ca" in v]
            nhan = [f"{t}\n({CACH[c]})" for t, _ in pv for c in ("tat_ca", "chi_truc_tiep")]
            for i, (chi_so, ten) in enumerate((("precision", "Precision"), ("recall", "Recall"))):
                gt = [(v[c][chi_so] or 0) * 100 for _, v in pv for c in ("tat_ca", "chi_truc_tiep")]
                cot = ax.barh([y + (i - 0.5) * 0.38 for y in range(len(gt))], gt, height=0.36, label=ten)
                ax.bar_label(cot, fmt="%.0f", fontsize=7)
            ax.set_yticks(range(len(nhan)), nhan, fontsize=7)
            ax.invert_yaxis()
            ax.set_xlim(0, 112)
            ax.set_xlabel("%")
            ax.legend(loc="lower center", bbox_to_anchor=(0.5, 1), ncols=2, fontsize=8, frameon=False)
        doan.append(hinh(thu_muc, "E3_lineage", ve, cao=5))
    ghi = chinh.get("provenance", {}).get("ghi_ngoai")
    if ghi:
        def ve_ghi(ax):
            cot = ax.bar(range(len(ghi)), [v["chan"] / v["thu"] * 100 for v in ghi.values()], width=0.6)
            ax.bar_label(cot, [f"{v['chan']}/{v['thu']}" for v in ghi.values()])
            ax.set_xticks(range(len(ghi)), [k.replace("_", " ").replace("/", "\n") for k in ghi], fontsize=8)
            ax.set_ylim(0, 112)
            ax.set_ylabel("% lần bị chặn")
        doan.append(hinh(thu_muc, "E3_ghi_ngoai", ve_ghi))
    ghi_bao_cao(thu_muc, "E3", [d for d in doan if d] or ["Chưa có số liệu."])
    return chinh
