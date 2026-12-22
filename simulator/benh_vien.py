"""
Giả lập các bệnh viện gửi dữ liệu liên tục (NGOÀI nền tảng và ngoài pipeline: chỉ ghi tệp vào tầng raw / vùng
landing).

Cứ --moi-phut phút một nhịp:
  1. các viện có đợt bị lỗi đến hạn sửa -> GỬI LẠI đúng đợt đó bằng dữ liệu đúng (pipeline thấy checksum đổi, kiểm
     lại lô; vi phạm cũ tự chuyển RESOLVED);
  2. chọn ngẫu nhiên --so-vien viện còn bệnh nhân chưa gửi, mỗi viện gửi một đợt mới gồm --it-nhat..--nhieu-nhat bệnh
     nhân tiếp theo (patient.csv, lab.csv, vitalPeriodic.csv, apacheApsVar.csv nếu có) vào
     raw/hospital_<mã>/<thời điểm gửi>/;
  3. với xác suất --ty-le-loi, đợt đó bị lỗi như ngoài đời (pipeline/inject_errors.lam_hong: đổi tên cột, đổi kiểu,
     xóa cột, nhịp tim 500, thiếu cân nặng, glucose sai đơn vị); với xác suất --ty-le-sua viện sẽ gửi lại bản đúng
     sau 1-3 nhịp, còn lại lỗi nằm đó (lô bị chặn mãi tới khi kỹ sư xử lý).

Viện thuộc nguồn khác định dạng (Challenge 2012, viện c2012) gửi TỆP GỐC của các bệnh nhân trong đợt vào vùng landing
(simulator/tep_goc.py), không chuyển đổi gì; pipeline chuyển về lược đồ chuẩn sau khi nhận.

Mỗi viện gửi bằng TÀI KHOẢN RIÊNG benh_vien_<mã>: token đọc từ --token (JSON {mã: token}, nền tảng cấp bằng
python -m governance_api.cap_token_benh_vien). Token chỉ cho ghi raw của chính viện đó; nền tảng kiểm quyền, đăng ký
catalog, ghi audit mỗi lần gửi (governance_client/tiep_nhan.py). Không có tệp token và API chạy trong tiến trình (chạy
thử một máy) thì tự cấp token tạm.

Dữ liệu lấy từ data/02_staging/hospital_<mã>/ (chuẩn bị bằng --chuan-bi: tách eICU theo viện); nguồn khác định dạng đọc
thẳng bộ tải về trong data/01_landing. Trạng thái (đã gửi tới bệnh nhân nào, đợt nào chờ sửa) ở --trang-thai, chạy lại
container thì gửi tiếp.

    python -m simulator --chuan-bi                       # chuẩn bị staging nếu còn trống rồi chạy mãi
    python -m simulator --moi-phut 0.2 --so-nhip 3       # thử nhanh: 3 nhịp, 12 giây một nhịp
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402

from governance_client import ket_noi  # noqa: E402
from governance_client.loi import AccessDenied, GovernanceAPIError  # noqa: E402
from governance_client.tiep_nhan import gui_dot, gui_tep_goc  # noqa: E402
from pipeline.inject_errors import TEP_CUA_LOI, lam_hong  # noqa: E402
from pipeline.split_snapshots import STAGING_DIR, danh_sach_vien, sap_xep_vien  # noqa: E402
from simulator.tep_goc import (CAC_LOI_GOC, BenhVienTepGoc, cac_nguon_khac_dinh_dang,  # noqa: E402
                               cac_vien_tep_goc)

CAC_TEP = ("patient.csv", "lab.csv", "vitalPeriodic.csv", "apacheApsVar.csv")
CAC_LOI = tuple(TEP_CUA_LOI)
DINH_DANG_DOT = "%Y-%m-%d_%H-%M-%S"

_DUNG = False


def _xin_dung(*_):
    global _DUNG
    _DUNG = True
    print("Nhận tín hiệu dừng: kết thúc sau nhịp hiện tại", flush=True)


def chuan_bi_staging(staging_dir: str = STAGING_DIR) -> list[str]:
    """Tách dữ liệu eICU theo viện nếu staging còn trống (nguồn khác định dạng gửi tệp gốc nên không cần chuẩn bị)."""
    if danh_sach_vien(staging_dir):
        return danh_sach_vien(staging_dir)
    from pipeline import split_hospitals

    print("Staging trống: tách dữ liệu tải về theo bệnh viện...", flush=True)
    split_hospitals.main(staging_dir=staging_dir)
    return danh_sach_vien(staging_dir)


class BenhVien:
    """Dữ liệu đầy đủ của một viện trong staging; gửi dần từng nhóm bệnh nhân theo thứ tự."""

    def __init__(self, ma: str, staging_dir: str):
        self.ma = ma
        thu_muc = os.path.join(staging_dir, f"hospital_{ma}")
        self.tep = {ten: pd.read_csv(os.path.join(thu_muc, ten)) for ten in CAC_TEP
                    if os.path.isfile(os.path.join(thu_muc, ten))}
        self.ids = list(pd.unique(self.tep["patient.csv"]["patientunitstayid"]))

    def dot(self, tu: int, den: int) -> dict[str, pd.DataFrame]:
        """Dữ liệu của các bệnh nhân thứ tu..den-1 (mọi tệp, chỉ những dòng của các bệnh nhân đó)."""
        chon = set(self.ids[tu:den])
        return {ten: df[df["patientunitstayid"].isin(chon)].reset_index(drop=True) for ten, df in self.tep.items()}


class GiaLap:
    def __init__(self, staging_dir: str = STAGING_DIR, raw_dir: Optional[str] = None,
                 tep_trang_thai: Optional[str] = None, tep_token: Optional[str] = None, hat_giong: Optional[int] = None,
                 so_vien: int = 3, it_nhat: int = 5, nhieu_nhat: int = 15, ty_le_loi: float = 0.15,
                 ty_le_sua: float = 0.8, landing_dir: Optional[str] = None,
                 vien_tep_goc: Optional[dict[str, BenhVienTepGoc]] = None):
        """vien_tep_goc: các viện gửi tệp gốc vào vùng landing (simulator/tep_goc.cac_vien_tep_goc())."""
        self.staging_dir = staging_dir
        self.raw_dir = raw_dir
        self.tep_trang_thai = tep_trang_thai or os.path.join(ROOT, ".simulator", "trang_thai.json")
        self.tep_token = tep_token
        self.ngau_nhien = random.Random(hat_giong)
        self.so_vien, self.it_nhat, self.nhieu_nhat = so_vien, it_nhat, nhieu_nhat
        self.ty_le_loi, self.ty_le_sua = ty_le_loi, ty_le_sua
        self.landing_dir = landing_dir
        # Staging chuẩn bị bằng bản cũ có thể còn bản đã chuyển sẵn của viện gửi tệp gốc: không dùng
        khac_dinh_dang = {str(m) for n in cac_nguon_khac_dinh_dang() for m in n["hospitals"]}
        self._benh_vien: dict[str, BenhVien | BenhVienTepGoc] = dict(vien_tep_goc or {})
        self.cac_vien = sap_xep_vien({*(m for m in danh_sach_vien(staging_dir) if m not in khac_dinh_dang),
                                      *self._benh_vien})
        self._token: dict[str, str] = {}
        self.trang_thai = self._doc_trang_thai()

    # ------------------------------------------------------------------ trạng thái
    def _doc_trang_thai(self) -> dict:
        try:
            with open(self.tep_trang_thai, encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return {"nhip": 0, "da_gui": {}, "dot_cuoi": {}, "cho_sua": []}

    def _ghi_trang_thai(self) -> None:
        os.makedirs(os.path.dirname(os.path.abspath(self.tep_trang_thai)), exist_ok=True)
        tam = self.tep_trang_thai + ".tam"
        with open(tam, "w", encoding="utf-8") as f:
            json.dump(self.trang_thai, f, ensure_ascii=False, indent=1)
        os.replace(tam, self.tep_trang_thai)

    # ------------------------------------------------------------------ danh tính từng viện
    def token_cua(self, ma: str) -> str:
        if not self._token and self.tep_token and os.path.exists(self.tep_token):
            with open(self.tep_token, encoding="utf-8") as f:
                self._token = json.load(f)
        if ma in self._token:
            return self._token[ma]
        if self.tep_token and not os.path.exists(self.tep_token):
            raise FileNotFoundError(f"Chưa có tệp token bệnh viện: {self.tep_token}")
        if ket_noi.la_tu_xa():
            raise PermissionError(f"Viện {ma} chưa được nền tảng cấp token (tệp {self.tep_token})")
        # Chạy thử một máy (API trong tiến trình): tự cấp token tạm bằng khóa cục bộ
        from governance_api.cap_token_benh_vien import cap_token

        self._token.update(cap_token([ma], 1))
        return self._token[ma]

    def benh_vien(self, ma: str) -> BenhVien | BenhVienTepGoc:
        if ma not in self._benh_vien:
            self._benh_vien[ma] = BenhVien(ma, self.staging_dir)
        return self._benh_vien[ma]

    def _ten_dot(self, ma: str) -> str:
        """Thời điểm gửi (tên thư mục đợt), luôn sau đợt trước của cùng viện."""
        luc = datetime.now().replace(microsecond=0)
        cuoi = self.trang_thai["dot_cuoi"].get(ma)
        if cuoi and luc <= datetime.strptime(cuoi, DINH_DANG_DOT):
            luc = datetime.strptime(cuoi, DINH_DANG_DOT) + timedelta(seconds=1)
        self.trang_thai["dot_cuoi"][ma] = luc.strftime(DINH_DANG_DOT)
        return self.trang_thai["dot_cuoi"][ma]

    def _gui(self, ma: str, dot: str, tep: dict, gui_lai: bool) -> bool:
        try:
            with ket_noi.voi_token(self.token_cua(ma)):
                if isinstance(self.benh_vien(ma), BenhVienTepGoc):
                    gui_tep_goc(ma, dot, tep, self.landing_dir, gui_lai=gui_lai)
                else:
                    gui_dot(ma, dot, tep, self.raw_dir, gui_lai=gui_lai)
            return True
        except (AccessDenied, PermissionError, FileNotFoundError, GovernanceAPIError) as loi:
            print(f"  ✗ viện {ma} không gửi được đợt {dot}: {loi}", flush=True)
            return False

    # ------------------------------------------------------------------ một nhịp
    def nhip(self) -> list[str]:
        """Một nhịp gửi. Trả về các dòng mô tả việc đã làm."""
        tt = self.trang_thai
        tt["nhip"] += 1
        viec = []

        # 1. Gửi lại bản đúng cho các đợt lỗi đến hạn
        con_cho = []
        for cs in tt["cho_sua"]:
            if cs["nhip_sua"] > tt["nhip"]:
                con_cho.append(cs)
                continue
            tep = self.benh_vien(cs["vien"]).dot(cs["tu"], cs["den"])
            if self._gui(cs["vien"], cs["dot"], tep, gui_lai=True):
                viec.append(f"↻ viện {cs['vien']} gửi lại đợt {cs['dot']} (sửa lỗi {cs['loi']})")
            else:
                con_cho.append(cs)
        tt["cho_sua"] = con_cho

        # 2. Đợt mới của vài viện còn bệnh nhân chưa gửi
        con_lai = [m for m in self.cac_vien if tt["da_gui"].get(m, 0) < len(self.benh_vien(m).ids)]
        if not con_lai:
            viec.append("Mọi bệnh viện đã gửi hết dữ liệu: không còn đợt mới")
        for ma in self.ngau_nhien.sample(con_lai, min(self.so_vien, len(con_lai))):
            bv = self.benh_vien(ma)
            tu = tt["da_gui"].get(ma, 0)
            den = min(tu + self.ngau_nhien.randint(self.it_nhat, self.nhieu_nhat), len(bv.ids))
            tep, dot, loi = bv.dot(tu, den), self._ten_dot(ma), None
            goc = isinstance(bv, BenhVienTepGoc)
            if self.ngau_nhien.random() < self.ty_le_loi:
                loai = self.ngau_nhien.choice(CAC_LOI_GOC if goc else CAC_LOI)
                if goc:
                    tep_loi = bv.cua(bv.ids[tu:den], loai, self.ngau_nhien.randrange(1 << 30))
                    if tep_loi is not None:
                        tep, loi = tep_loi, loai
                elif lam_hong(loai, tep, hat_giong=self.ngau_nhien.randrange(1 << 30)):
                    loi = loai
            if not self._gui(ma, dot, tep, gui_lai=False):
                continue
            tt["da_gui"][ma] = den
            mo_ta = f"→ viện {ma} gửi đợt {dot}: {den - tu} bệnh nhân" + (" (tệp gốc)" if goc else "")
            if loi:
                mo_ta += f" ⚠ kèm lỗi {loi}"
                if self.ngau_nhien.random() < self.ty_le_sua:
                    nhip_sua = tt["nhip"] + self.ngau_nhien.randint(1, 3)
                    tt["cho_sua"].append({"vien": ma, "dot": dot, "tu": tu, "den": den, "loi": loi,
                                          "nhip_sua": nhip_sua})
                    mo_ta += f" (sẽ gửi lại bản đúng ở nhịp {nhip_sua})"
            viec.append(mo_ta)
        self._ghi_trang_thai()
        return viec


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Giả lập bệnh viện gửi dữ liệu liên tục lên tầng raw")
    p.add_argument("--moi-phut", type=float, default=float(os.environ.get("SIMULATOR_MOI_PHUT", 3)))
    p.add_argument("--so-nhip", type=int, default=0, help="số nhịp rồi thoát (0 = chạy mãi)")
    p.add_argument("--so-vien", type=int, default=int(os.environ.get("SIMULATOR_SO_VIEN", 3)),
                   help="số viện gửi mỗi nhịp")
    p.add_argument("--it-nhat", type=int, default=5, help="số bệnh nhân ít nhất của một đợt")
    p.add_argument("--nhieu-nhat", type=int, default=15, help="số bệnh nhân nhiều nhất của một đợt")
    p.add_argument("--ty-le-loi", type=float, default=float(os.environ.get("SIMULATOR_TY_LE_LOI", 0.15)))
    p.add_argument("--ty-le-sua", type=float, default=0.8, help="xác suất viện gửi lại bản đúng sau khi gửi lỗi")
    p.add_argument("--hat-giong", type=int, help="hạt giống ngẫu nhiên (lặp lại được)")
    p.add_argument("--staging", default=STAGING_DIR)
    p.add_argument("--token", default=os.environ.get("HOSPITAL_TOKENS_FILE"), help="tệp JSON token của các viện")
    p.add_argument("--trang-thai", default=os.environ.get("SIMULATOR_STATE_FILE"))
    p.add_argument("--chuan-bi", action="store_true", help="chuẩn bị staging từ dữ liệu tải về nếu còn trống")
    p.add_argument("--chi-chuan-bi", action="store_true", help="chỉ chuẩn bị staging rồi thoát")
    a = p.parse_args(argv)

    if a.chuan_bi or a.chi_chuan_bi:
        cac_vien = chuan_bi_staging(a.staging)
        if a.chi_chuan_bi:
            print(f"Staging có {len(cac_vien)} bệnh viện: {a.staging}")
            return 0 if cac_vien else 1
    if not danh_sach_vien(a.staging):
        print(f"Không có dữ liệu bệnh viện trong {a.staging} (chạy với --chuan-bi)", file=sys.stderr)
        return 1
    signal.signal(signal.SIGTERM, _xin_dung)
    signal.signal(signal.SIGINT, _xin_dung)

    gia_lap = GiaLap(a.staging, tep_trang_thai=a.trang_thai, tep_token=a.token, hat_giong=a.hat_giong,
                     so_vien=a.so_vien, it_nhat=a.it_nhat, nhieu_nhat=a.nhieu_nhat, ty_le_loi=a.ty_le_loi,
                     ty_le_sua=a.ty_le_sua, vien_tep_goc=cac_vien_tep_goc())
    print(f"Giả lập {len(gia_lap.cac_vien)} bệnh viện: {a.so_vien} viện / nhịp, {a.moi_phut:g} phút / nhịp, "
          f"lỗi {a.ty_le_loi:.0%}", flush=True)
    while not _DUNG:
        print(f"[{datetime.now():%H:%M:%S}] Nhịp {gia_lap.trang_thai['nhip'] + 1}", flush=True)
        for dong in gia_lap.nhip():
            print("  " + dong, flush=True)
        if a.so_nhip and gia_lap.trang_thai["nhip"] >= a.so_nhip:
            break
        ke_tiep = time.monotonic() + a.moi_phut * 60
        while not _DUNG and time.monotonic() < ke_tiep:
            time.sleep(0.5)
    return 0


if __name__ == "__main__":
    sys.exit(main())
