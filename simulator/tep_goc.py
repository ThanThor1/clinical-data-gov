"""
Bệnh viện dùng nguồn KHÁC định dạng (sổ nguồn: format eav_long, ví dụ Challenge 2012) gửi TỆP GỐC của mình.

Dữ liệu lấy thẳng từ bộ tải về (data/01_landing/challenge2012: set-a.tar.gz + Outcomes-a.txt). Mỗi đợt gửi gồm một tệp
tar.gz chứa đúng các tệp Time,Parameter,Value của những bệnh nhân trong đợt (chép nguyên từng byte) và phần tương ứng của
tệp Outcomes. Bệnh viện KHÔNG chuyển đổi gì: việc đưa về lược đồ chuẩn là của pipeline (pipeline/chuyen_doi_nguon.py).

lam_hong_goc: các lỗi giả lập, gây ngay trên tệp gốc (cùng tên lỗi với pipeline/inject_errors.lam_hong):
    doi_ten        : tham số cân nặng đổi tên (Weight -> Wt)            -> cân nặng trống cả đợt, cổng raw chặn
    doi_kieu       : cân nặng ghi kèm đơn vị ("73 kg")                  -> bước chuyển đổi báo FAILED
    xoa_cot        : không gửi tham số giới tính                        -> giới tính trống cả đợt, cổng raw chặn
    nhip_tim_500   : 5% số lần đo nhịp tim = 500                        -> cổng raw chặn như nguồn eICU
    thieu_can_nang : 50% bệnh nhân có cân nặng -1 (= không có)          -> cổng raw chặn như nguồn eICU
    glucose_mmol   : glucose ghi theo mmol/L                            -> như nguồn eICU
    tep_hong       : tệp tar.gz bị cắt cụt (chỉ có ở nguồn gửi tệp gốc) -> bước chuyển đổi báo FAILED
"""

from __future__ import annotations

import glob
import gzip
import io
import os
import random
import tarfile
from typing import Callable, Optional

import numpy as np
import yaml

from governance_client.tiep_nhan import gui_tep_goc, yeu_cau_chuyen_doi_lai
from pipeline.inject_errors import HAT_GIONG, MG_DL_MOI_MMOL_L, TEN_GLUCOSE, TEP_CUA_LOI
from pipeline.split_snapshots import moc_3_dot

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CAC_LOI_GOC = (*TEP_CUA_LOI, "tep_hong")


def _dong_goi(cac_tep: list[tuple[str, bytes]]) -> bytes:
    """Các tệp (tên, byte) -> một tệp .tar.gz. Không ghi giờ đóng gói: cùng nội dung thì cùng checksum."""
    bo_dem = io.BytesIO()
    with gzip.GzipFile(fileobj=bo_dem, mode="wb", mtime=0) as nen, tarfile.open(fileobj=nen, mode="w") as tar:
        for ten, du_lieu in cac_tep:
            muc = tarfile.TarInfo(ten)
            muc.size = len(du_lieu)
            tar.addfile(muc, io.BytesIO(du_lieu))
    return bo_dem.getvalue()


class BenhVienTepGoc:
    """Bộ dữ liệu gốc của một viện, gửi dần từng nhóm bệnh nhân theo thứ tự mã (cùng giao diện với BenhVien)."""

    def __init__(self, nguon: dict, thu_muc: str):
        self.nguon, self.ma = nguon, str(nguon["hospitals"][0])
        ma_id = nguon["id_parameter"]
        self._tep: dict[int, tuple[str, bytes]] = {}
        with tarfile.open(os.path.join(thu_muc, nguon["files"]["records"]), "r:gz") as tar:
            for muc in tar:
                if not (muc.isfile() and muc.name.endswith(".txt")):
                    continue
                du_lieu = tar.extractfile(muc).read()
                ma = next(int(d.split(",")[2]) for d in du_lieu.decode().splitlines() if d.split(",")[1] == ma_id)
                self._tep[ma] = (muc.name, du_lieu)
        with open(os.path.join(thu_muc, nguon["files"]["outcomes"]), "rb") as f:
            tieu_de, *cac_dong = f.read().splitlines(keepends=True)
        cot_id = tieu_de.decode().strip().split(",").index(ma_id)
        self._tieu_de = tieu_de
        self._ket_qua = {int(d.decode().split(",")[cot_id]): d for d in cac_dong if d.strip()}
        self.ids = sorted(self._tep)

    def cua(self, cac_id, loi: Optional[str] = None, hat_giong: int = HAT_GIONG) -> Optional[dict[str, bytes]]:
        """{"records": tar.gz, "outcomes": csv} của các bệnh nhân `cac_id`; None nếu đợt không có gì để gây lỗi `loi`."""
        chon = [self._tep[i] for i in cac_id]
        if loi is not None and loi != "tep_hong":
            chon = lam_hong_goc(loi, chon, self.nguon, hat_giong)
            if chon is None:
                return None
        records = _dong_goi(chon)
        if loi == "tep_hong":
            records = records[:len(records) // 2]
        return {"records": records,
                "outcomes": self._tieu_de + b"".join(self._ket_qua[i] for i in cac_id if i in self._ket_qua)}

    def dot(self, tu: int, den: int) -> dict[str, bytes]:
        """Tệp gốc của các bệnh nhân thứ tu..den-1."""
        return self.cua(self.ids[tu:den])


def lam_hong_goc(loai: str, cac_tep: list[tuple[str, bytes]], nguon: dict,
                 hat_giong: int = HAT_GIONG) -> Optional[list[tuple[str, bytes]]]:
    """
    Gây lỗi `loai` trên nội dung các tệp Time,Parameter,Value của một đợt; tên tham số lấy từ ánh xạ của sổ nguồn.
    Trả về các tệp đã sửa, None nếu đợt không có dòng nào của tham số cần sửa.
    """
    ngau_nhien = random.Random(hat_giong)
    can_nang = {nguon["patient"]["admissionweight"]["from"]}

    def _sua(tham_so: set, doi: Callable, chon: Callable = lambda vi_tri: set(vi_tri)):
        """Thay các dòng của `tham_so` bằng doi([giờ, tham số, giá trị]) (None = bỏ dòng), chỉ ở vị trí `chon` giữ lại."""
        dong = [du_lieu.decode().splitlines() for _, du_lieu in cac_tep]
        vi_tri = [(i, j) for i, d in enumerate(dong) for j, x in enumerate(d) if j and x.split(",")[1] in tham_so]
        if not vi_tri:
            return None
        for i, j in chon(vi_tri):
            moi = doi(dong[i][j].split(","))
            dong[i][j] = None if moi is None else ",".join(moi)
        return [(ten, ("\n".join(x for x in d if x is not None) + "\n").encode())
                for (ten, _), d in zip(cac_tep, dong, strict=True)]

    if loai == "doi_ten":
        return _sua(can_nang, lambda d: [d[0], "Wt", d[2]])
    if loai == "doi_kieu":
        return _sua(can_nang, lambda d: [d[0], d[1], f"{d[2]} kg"])
    if loai == "xoa_cot":
        return _sua({nguon["patient"]["gender"]["from"]}, lambda d: None)
    if loai == "nhip_tim_500":
        return _sua({nguon["vital"]["heartrate"]["from"]}, lambda d: [d[0], d[1], "500"],
                    lambda vt: ngau_nhien.sample(vt, max(1, int(len(vt) * 0.05))))
    if loai == "thieu_can_nang":
        nua = set(ngau_nhien.sample(range(len(cac_tep)), max(1, len(cac_tep) // 2)))
        return _sua(can_nang, lambda d: [d[0], d[1], str(nguon["missing_value"])],
                    lambda vt: [(i, j) for i, j in vt if i in nua])
    if loai == "glucose_mmol":
        glucose = {ten for ten, luat in nguon["lab"].items() if luat["to"].lower() in TEN_GLUCOSE}
        return _sua(glucose, lambda d: [d[0], d[1], str(round(float(d[2]) / MG_DL_MOI_MMOL_L, 1))
                                        if float(d[2]) != nguon.get("missing_value") else d[2]])
    raise ValueError(f"Lỗi '{loai}' không hợp lệ, chỉ nhận {sorted(CAC_LOI_GOC)}")


def cac_nguon_khac_dinh_dang(thu_muc_nguon: Optional[str] = None) -> list[dict]:
    """Các nguồn format khác csv_wide, đọc từ tệp trong repo: việc của phía bệnh viện, không cần gọi nền tảng."""
    cac_nguon = []
    for duong_dan in sorted(glob.glob(os.path.join(thu_muc_nguon or os.path.join(ROOT, "sources"), "*.yaml"))):
        with open(duong_dan, encoding="utf-8") as f:
            nguon = yaml.safe_load(f)
        if nguon["format"] != "csv_wide":
            cac_nguon.append(nguon)
    return cac_nguon


def cac_vien_tep_goc(thu_muc_nguon: Optional[str] = None) -> dict[str, BenhVienTepGoc]:
    """{mã viện: dữ liệu gốc} của mọi nguồn khác định dạng đã tải về; nguồn chưa tải thì báo và bỏ qua."""
    ket_qua = {}
    for nguon in cac_nguon_khac_dinh_dang(thu_muc_nguon):
        thu_muc = os.path.join(ROOT, nguon["landing"])
        if not all(os.path.isfile(os.path.join(thu_muc, f)) for f in nguon["files"].values()):
            print(f"  Bỏ qua nguồn {nguon['name']}: chưa có dữ liệu ở {thu_muc} (xem docs/HUONG_DAN_CHI_TIET.md mục 3)")
            continue
        bv = BenhVienTepGoc(nguon, thu_muc)
        ket_qua[bv.ma] = bv
    return ket_qua


def gui_3_dot(bv: BenhVienTepGoc, landing_dir: Optional[str] = None, db_path: Optional[str] = None,
              raw_vua_xoa: bool = False) -> list[str]:
    """
    Gửi toàn bộ dữ liệu gốc của viện thành 3 đợt, chia bệnh nhân như split_snapshots. Trả về tên các đợt.
    raw_vua_xoa: tầng raw vừa bị xóa để nạp lại -> đợt đã CONVERTED từ trước cũng phải chuyển lại.
    """
    da_gui = []
    for dot, cac_id in zip(moc_3_dot(), np.array_split(bv.ids, 3), strict=True):
        if len(cac_id):
            kq = gui_tep_goc(bv.ma, dot, bv.cua([int(i) for i in cac_id]), landing_dir, db_path=db_path)
            if raw_vua_xoa and not kq["so_tep"]:
                yeu_cau_chuyen_doi_lai(bv.ma, dot, db_path)
            da_gui.append(dot)
    return da_gui


def nap_demo(landing_dir: Optional[str] = None, db_path: Optional[str] = None) -> list[str]:
    """
    Nạp dữ liệu demo của các nguồn khác định dạng (run_demo.py, reset_raw.py): gửi tệp gốc vào vùng landing thành 3 đợt
    bằng tài khoản dịch vụ, chạy SAU ingest_raw (bước đó xóa mọi thư mục hospital_* trong raw). Lần chạy pipeline sau sẽ
    chuyển đổi. Trả về mã các viện đã gửi.
    """
    da_gui = []
    for ma, bv in cac_vien_tep_goc().items():
        cac_dot = gui_3_dot(bv, landing_dir, db_path, raw_vua_xoa=True)
        print(f"  ✅ {bv.nguon['name']} ({bv.nguon['format']}): viện {ma} gửi tệp gốc của {len(bv.ids)} lượt nằm ICU vào vùng "
              f"landing, {len(cac_dot)} đợt")
        da_gui.append(ma)
    return da_gui
