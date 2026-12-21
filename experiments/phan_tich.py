"""CSV -> bảng tổng hợp, hình PNG, ket_qua_chinh.json, BAO_CAO_<TN>.md:  python -m experiments.phan_tich --tn E1"""

import argparse
import importlib
import os
import sys

from experiments.chung import duong_dan as dd
from experiments.chung.khung import ghi_json

MO_DUN = {"D": "experiments.d.phan_tich", "E1": "experiments.e1.phan_tich", "E2": "experiments.e2.phan_tich",
          "E3": "experiments.e34.phan_tich_e3", "E4": "experiments.e34.phan_tich_e4",
          "E5": "experiments.e56.phan_tich_e5", "E6": "experiments.e56.phan_tich_e6"}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Phân tích kết quả một thực nghiệm (chỉ đọc CSV)")
    p.add_argument("--tn", required=True, choices=dd.CAC_TN)
    p.add_argument("--thu-nhanh", action="store_true")
    a = p.parse_args(argv)
    thu_muc = dd.thu_muc_ket_qua(a.tn, a.thu_nhanh)
    if not os.path.exists(os.path.join(thu_muc, "tien_do.json")):
        print(f"Chưa có kết quả {a.tn}: chạy python -m experiments.chay --tn {a.tn}")
        return 1
    chinh = importlib.import_module(MO_DUN[a.tn]).phan_tich(thu_muc, a.thu_nhanh)
    ghi_json(os.path.join(thu_muc, "ket_qua_chinh.json"), chinh)
    print(f"Đã ghi BAO_CAO_{a.tn}.md, ket_qua_chinh.json vào {thu_muc}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
