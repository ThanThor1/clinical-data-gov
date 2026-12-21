"""E4 - bảng và hình phân quyền, sổ kiểm toán, độ trễ hỏi quyền; chỉ đọc CSV."""

import pandas as pd

from experiments.chung.bao_cao import bang_md, doc_bang, ghi_bao_cao, hinh
from experiments.chung.thong_ke import phan_vi, pt, wilson_chu

KIEU = {"sua_1_dong": "sửa 1 dòng", "xoa_1_dong_giua": "xóa 1 dòng giữa", "chen_1_dong_gia": "chèn 1 dòng giả",
        "doi_thu_tu_2_dong": "đổi thứ tự 2 dòng", "xoa_n_dong_cuoi": "xóa N dòng cuối",
        "xoa_n_dong_cuoi_sua_sequence": "xóa N dòng cuối và hạ sqlite_sequence"}
CHE_DO = {"ham": "gọi hàm thẳng", "trong_tien_trinh": "API trong tiến trình", "http": "API qua HTTP (127.0.0.1)"}


def _dung(cot: pd.Series) -> pd.Series:
    return cot == "True"


def _quyen(d: pd.DataFrame) -> tuple[list[str], dict]:
    n, dung = len(d), int(_dung(d["dung"]).sum())
    an = d[d["xet_an_cot"] == "True"]
    that = an[an["doc_that"] == "True"]
    co_an = d[d["audit_thuc_te"].str.contains("/mask:", regex=False)]
    k = {"so_to_hop": n, "dung": dung, "ty_le_dung": dung / n, "so_vai_tro": d["vai_tro"].nunique(),
         "so_tai_khoan": d["tai_khoan"].nunique(), "so_bang": d["bang"].nunique(),
         "cho_phep_sai": int(((d["mong_doi"] == "False") & (d["thuc_te"] == "True")).sum()),
         "tu_choi_sai": int(((d["mong_doi"] == "True") & (d["thuc_te"] != "True")).sum()),
         "an_cot": {"xet": len(an), "dung": int(_dung(an["an_dung"]).sum()), "doc_that": len(that),
                    "doc_that_dung": int(_dung(that["an_dung"]).sum()), "co_dong_mask": len(co_an)},
         "kiem_toan": {"xet": n, "dung": int(_dung(d["audit_dung"]).sum())}}
    doan = ["## Phân quyền: ma trận đầy đủ so với oracle độc lập",
            f"{k['so_tai_khoan']} tài khoản ({k['so_vai_tro']} vai trò) x {k['so_bang']} bảng x (đọc, ghi) = {n} tổ hợp.",
            bang_md(pd.DataFrame([
                {"Phép kiểm": "Quyết định cho phép / từ chối", "Đúng": wilson_chu(dung, n)},
                {"Phép kiểm": "Tập cột phải ẩn (mọi lần đọc được phép)", "Đúng": wilson_chu(k["an_cot"]["dung"], len(an))},
                {"Phép kiểm": "Cột ẩn thật sự vắng mặt, cột khác còn đủ (đọc thật)", "Đúng": wilson_chu(k["an_cot"]["doc_that_dung"], len(that))},
                {"Phép kiểm": "Đúng số dòng và nội dung kiểm toán", "Đúng": wilson_chu(k["kiem_toan"]["dung"], n)}])),
            f"Cho phép sai: {k['cho_phep_sai']}; từ chối sai: {k['tu_choi_sai']}."]
    theo = d.assign(ok=_dung(d["dung"]), cp=d["thuc_te"] == "True").groupby(["vai_tro", "tang", "hanh_dong"], sort=False).agg(
        so_to_hop=("ok", "size"), dung=("ok", "sum"), duoc_phep=("cp", "sum")).reset_index()
    doan += ["### Theo vai trò", bang_md(theo)]
    sai = d[~_dung(d["dung"]) | (d["an_dung"] == "False") | ~_dung(d["audit_dung"])]
    k["to_hop_sai"] = sai[["tai_khoan", "vai_tro", "bang", "hanh_dong", "mong_doi", "thuc_te", "an_mong_doi", "an_thuc_te",
                           "audit_thuc_te", "loi"]].to_dict("records")
    doan += ["### Mọi tổ hợp sai", bang_md(pd.DataFrame(k["to_hop_sai"])) if len(sai) else "Không có."]
    return doan, k


def _so(d: pd.DataFrame) -> tuple[list[str], dict]:
    k, dong = {}, []
    for kieu, g in d.groupby("kieu", sort=False):
        ph, dd_ = int(_dung(g["phat_hien"]).sum()), int(_dung(g["dung_dong"]).sum())
        k[kieu] = {"thu": len(g), "phat_hien": ph, "chi_dung_dong": dd_}
        dong.append({"Kiểu can thiệp": KIEU[kieu], "Phát hiện": wilson_chu(ph, len(g)), "Chỉ đúng dòng": wilson_chu(dd_, len(g))})
    doan = ["## Sổ kiểm toán: can thiệp trên bản sao DB", bang_md(pd.DataFrame(dong)),
            "Dòng đúng: dòng bị sửa; dòng ngay sau chỗ bị xóa (nơi chuỗi đứt); dòng giả; dòng đứng trước trong hai dòng bị đổi chỗ; "
            "id đầu tiên bị mất ở cuối sổ."]
    hc = k.get("xoa_n_dong_cuoi_sua_sequence")
    if hc and hc["phat_hien"] < hc["thu"]:
        doan.append(f"**Hạn chế:** kẻ ghi được vào DB xóa các dòng cuối rồi hạ sqlite_sequence cho khớp thì không bị phát hiện "
                    f"({hc['thu'] - hc['phat_hien']}/{hc['thu']} lần). Phần còn lại của chuỗi băm vẫn hợp lệ, vì băm cuối không được "
                    "neo ra ngoài DB. Chỉ phát hiện được nếu định kỳ lưu băm cuối ở nơi kẻ đó không ghi được.")
    return doan, k


def _do_tre(d: pd.DataFrame) -> tuple[list[str], dict]:
    d["ms"] = pd.to_numeric(d["ms"])
    k, dong = {}, []
    for che_do, g in d.groupby("che_do", sort=False):
        k[che_do] = {"so_lan": len(g), "tb": float(g["ms"].mean()), **{f"p{q}": phan_vi(g["ms"], q / 100) for q in (50, 95, 99)}}
        dong.append({"Cách gọi": CHE_DO[che_do], "Số lần": len(g), "Trung bình (ms)": k[che_do]["tb"],
                     **{f"{q} (ms)": k[che_do][q] for q in ("p50", "p95", "p99")}})
    return ["## Độ trễ một lần hỏi quyền (gồm cả ghi sổ kiểm toán; đã bỏ các lần làm nóng)", bang_md(pd.DataFrame(dong))], k


def phan_tich(thu_muc: str, thu_nhanh: bool = False) -> dict:
    doan, chinh = [], {"thu_nhanh": thu_nhanh}
    q = doc_bang(thu_muc, "E4_phan_quyen.csv")
    if len(q):
        d, chinh["phan_quyen"] = _quyen(q)
        doan += d
    goc = doc_bang(thu_muc, "E4_so_goc.csv")
    if len(goc):
        chinh["so_goc"] = goc.drop(columns="don_vi").to_dict("records")
        doan += ["## Sổ kiểm toán gốc", bang_md(goc.drop(columns="don_vi"))]
    so = doc_bang(thu_muc, "E4_so_can_thiep.csv")
    if len(so):
        d, chinh["so_can_thiep"] = _so(so)
        doan += d

        def ve_so(ax):
            k = chinh["so_can_thiep"]
            for i, (ma, ten) in enumerate((("phat_hien", "phát hiện"), ("chi_dung_dong", "chỉ đúng dòng"))):
                cot = ax.barh([y + (i - 0.5) * 0.38 for y in range(len(k))], [v[ma] / v["thu"] * 100 for v in k.values()],
                              height=0.36, label=ten)
                ax.bar_label(cot, [f"{v[ma]}/{v['thu']}" for v in k.values()], fontsize=8)
            ax.set_yticks(range(len(k)), [KIEU[x] for x in k], fontsize=8)
            ax.invert_yaxis()
            ax.set_xlim(0, 112)
            ax.set_xlabel("% lần thử")
            ax.legend(fontsize=8, loc="lower center", bbox_to_anchor=(0.5, 1), ncols=2, frameon=False)
        doan.append(hinh(thu_muc, "E4_so_can_thiep", ve_so))
    tre = doc_bang(thu_muc, "E4_do_tre.csv")
    if len(tre):
        tre = tre[tre["lam_nong"] == "False"].copy()
        d, chinh["do_tre_ms"] = _do_tre(tre)
        doan += d

        def ve_tre(ax):
            for che_do, g in tre.groupby("che_do", sort=False):
                x = sorted(g["ms"])
                ax.step(x, [(i + 1) / len(x) * 100 for i in range(len(x))], where="post", label=CHE_DO[che_do])
            ax.set_xscale("log")
            ax.set_xlabel("ms (thang log)")
            ax.set_ylabel("% số lần hỏi nhanh hơn")
            ax.legend(fontsize=8)
        doan.append(hinh(thu_muc, "E4_do_tre", ve_tre))
    if "phan_quyen" in chinh:
        doan.insert(0, f"Quyết định phân quyền đúng {pt(chinh['phan_quyen']['ty_le_dung'], 2)} của {chinh['phan_quyen']['so_to_hop']} tổ hợp.")
    ghi_bao_cao(thu_muc, "E4", doan or ["Chưa có số liệu."])
    return chinh
