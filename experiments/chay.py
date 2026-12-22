"""
Chạy một thực nghiệm (chạy lại cùng lệnh = chạy tiếp phần còn thiếu):

    python -m experiments.chay --tn <D|E1|E2|E3|E4|E5|E6> [--thu-nhanh] [--tien-do]
    python -m experiments.chay --tn E1 --so-vien 15 --seeds 42,43,44      # mở rộng, giữ nguyên lượt cũ
    python -m experiments.chay --tn E6 --muc core1,core2,core4,core6      # mặc định; thêm x5, v372, td10... nếu muốn
"""

import argparse
import importlib
import os
import sys
import time

from experiments.chung import duong_dan as dd
from experiments.chung.khung import Khung, doc_json, tinh_tien_do

MO_DUN = {"D": "experiments.d.chay", "E1": "experiments.e1.chay", "E2": "experiments.e2.chay",
          "E3": "experiments.e34.chay_e3", "E4": "experiments.e34.chay_e4", "E5": "experiments.e56.chay_e5",
          "E6": "experiments.e56.chay_e6"}
CHE_DO = {"E5": "pg", "E6": "pg"}


class _Hai:
    """Ghi cả ra màn hình lẫn chay.log."""

    def __init__(self, goc, tep):
        self.goc, self.tep = goc, tep

    def write(self, s):
        self.goc.write(s)
        self.tep.write(s)
        return len(s)

    def flush(self):
        self.goc.flush()
        self.tep.flush()

    def __getattr__(self, ten):
        return getattr(self.goc, ten)


def in_tien_do(tn: str, thu_nhanh: bool) -> None:
    td = doc_json(os.path.join(dd.thu_muc_ket_qua(tn, thu_nhanh), "tien_do.json"))
    if not td:
        print(f"{tn}: chưa chạy")
        return
    t = tinh_tien_do(td)
    con = t["con_lai_giay"]
    print(f"{tn}: {t['xong'] + t['that_bai']}/{t['tong']} phần xong (THAT_BAI {t['that_bai']}) | trung bình "
          f"{t['tb_giay'] or '-'} s mỗi phần | còn khoảng {'-' if con is None else f'{con / 60:.0f} phút'} | "
          f"cập nhật {td.get('cap_nhat')}")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Chạy một thực nghiệm")
    p.add_argument("--tn", required=True, choices=dd.CAC_TN)
    p.add_argument("--thu-nhanh", action="store_true", help="3 viện, 1 lượt mỗi loại; ghi vào ket_qua/_thu_nhanh/")
    p.add_argument("--tien-do", action="store_true", help="chỉ in tiến độ")
    p.add_argument("--so-vien", type=int, help="E1: tổng số viện tiêm lỗi (mở rộng)")
    p.add_argument("--seeds", help="E1: các seed của lỗi giá trị, vd. 42,43,44 (mở rộng)")
    p.add_argument("--muc", help="E6: danh sách mức, mặc định core1,core2,core4,core6; tùy chọn x5, v372, td10, ...")
    a = p.parse_args(argv)
    if a.tien_do:
        in_tien_do(a.tn, a.thu_nhanh)
        return 0
    if (a.so_vien or a.seeds) and a.tn != "E1":
        p.error("--so-vien / --seeds chỉ dùng cho E1")
    if a.muc and a.tn != "E6":
        p.error("--muc chỉ dùng cho E6")
    thu_muc = dd.thu_muc_ket_qua(a.tn, a.thu_nhanh)
    os.makedirs(thu_muc, exist_ok=True)
    log = open(os.path.join(thu_muc, "chay.log"), "a", encoding="utf-8", buffering=1)
    sys.stdout, sys.stderr = _Hai(sys.stdout, log), _Hai(sys.stderr, log)
    khung = Khung(a.tn, thu_muc)
    khung.nhat_ky(f"Bắt đầu {' '.join(sys.argv[1:])}")
    dau = time.perf_counter()
    from experiments.chung.moi_truong import ghi_moi_truong

    ghi_moi_truong(thu_muc, CHE_DO.get(a.tn, "sqlite"))
    mo_dun = importlib.import_module(MO_DUN[a.tn])
    mo_dun.chay(khung, a.thu_nhanh, so_vien=a.so_vien, seeds=[int(s) for s in a.seeds.split(",")] if a.seeds else None,
                muc=a.muc.split(",") if a.muc else None)
    t = khung.tom_tat_tien_do()
    khung.nhat_ky(f"Xong sau {(time.perf_counter() - dau) / 60:.1f} phút: {t['xong']}/{t['tong']} phần XONG, "
                  f"{t['that_bai']} THAT_BAI")
    print(f"Tiếp theo: python -m experiments.phan_tich --tn {a.tn}" + (" --thu-nhanh" if a.thu_nhanh else ""))
    return 0 if t["that_bai"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
