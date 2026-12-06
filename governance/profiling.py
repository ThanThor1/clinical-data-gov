"""
Hồ sơ dữ liệu (data profile): những con số mà cổng kiểm tra cần, tính MỘT LẦN cho mỗi bảng / mỗi lô.

Cổng kiểm tra (gates.py) không đọc thẳng dữ liệu mà đọc hồ sơ này, nhờ vậy cùng một bộ luật
dùng được cho hai "động cơ" xử lý:
    profile_pandas(df, hop_dong)                       dữ liệu nhỏ, kiểm thử, demo governance
    profile_spark(sdf, hop_dong, nhom="_file", ...)    pipeline thật: MỘT job Spark tính hồ sơ cho
                                                       hàng trăm lô cùng lúc (groupBy theo file gửi lên)

Hồ sơ của một bảng / một lô:
{
  "so_dong": 120,
  "hop_dong": "raw_patient v1.0",           # hồ sơ tính theo hợp đồng nào
  "cot": {                                   # đúng thứ tự cột của dữ liệu
    "admissionweight": {
      "type": "float",                       # int | float | string | bool | datetime | unknown
      "null_pct": 12.5,                      # % ô trống (schema registry lưu lại)
      "mean": 81.2,                          # chỉ cột số: so phân phối khi đoán đổi tên cột
      "integral": False,                     # mọi giá trị số đều nguyên (hợp đồng kiểu int nhận 40.0)
      "so_rong": 15,                         # ô NaN / null / chuỗi chỉ có khoảng trắng (Completeness)
      "vi_pham": {                           # chỉ cột có trong hợp đồng: luật -> [số dòng lỗi, vài ví dụ]
        "conformance.type": [0, []],
        "plausibility.range": [2, ["0.5", "1200.0"]]
      }
    }
  }
}

Hồ sơ của file gửi lên được lưu theo checksum (bảng batch_profiles): lần chạy sau, file không đổi thì
dùng lại hồ sơ cũ (load_cached_profiles / save_profiles), Spark chỉ tính cho file mới hoặc file bị sửa.

Chạy thử: python -m governance.profiling
"""

import json
from typing import Optional

from catalog_access.init_db import get_db_connection, now_str
from governance.contracts import contract_label
# Bộ tính hồ sơ chạy bên pipeline (governance_client); nền tảng dùng lại cho demo / kiểm thử dữ liệu nhỏ
from governance_client.ho_so import (MAU_SO_NGUYEN, SO_VI_DU, empty_profile, profile_pandas,  # noqa: F401
                                     profile_spark)

__all__ = ["MAU_SO_NGUYEN", "SO_VI_DU", "PROFILER_VERSION", "empty_profile", "profile_pandas", "profile_spark",
           "load_cached_profiles", "save_profiles"]

# Đổi cách tính hồ sơ thì tăng số này để mọi hồ sơ đã lưu bị tính lại
PROFILER_VERSION = "1"


# ---------------------------------------------------------------------------
# 3. Lưu / dùng lại hồ sơ theo checksum
# ---------------------------------------------------------------------------

def load_cached_profiles(cac_checksum, hop_dong: Optional[dict], db_path: Optional[str] = None) -> dict:
    """{checksum: hồ sơ} của những file đã từng được tính hồ sơ theo đúng hợp đồng và phiên bản bộ tính."""
    cac_checksum = list(cac_checksum)
    if not cac_checksum:
        return {}
    nhan = contract_label(hop_dong)
    ket_qua = {}
    conn = get_db_connection(db_path)
    for i in range(0, len(cac_checksum), 500):       # SQLite giới hạn số tham số trong một câu lệnh
        phan = cac_checksum[i:i + 500]
        dong = conn.execute(
            f"SELECT checksum, profile_json FROM batch_profiles WHERE contract = ? AND profiler_version = ? "
            f"AND checksum IN ({','.join('?' * len(phan))})", [nhan, PROFILER_VERSION, *phan]).fetchall()
        ket_qua.update({d["checksum"]: json.loads(d["profile_json"]) for d in dong})
    conn.close()
    return ket_qua


def save_profiles(theo_checksum: dict, hop_dong: Optional[dict], db_path: Optional[str] = None) -> None:
    """Lưu {checksum: hồ sơ} vừa tính để lần chạy sau dùng lại."""
    if not theo_checksum:
        return
    conn = get_db_connection(db_path)
    conn.executemany(
        "INSERT INTO batch_profiles (checksum, contract, profiler_version, profile_json, created_at) "
        "VALUES (?, ?, ?, ?, ?) ON CONFLICT(checksum, contract, profiler_version) DO UPDATE SET "
        "profile_json = excluded.profile_json, created_at = excluded.created_at",
        [(ck, contract_label(hop_dong), PROFILER_VERSION, json.dumps(hs, ensure_ascii=False, default=str), now_str())
         for ck, hs in theo_checksum.items()])
    conn.commit()
    conn.close()


if __name__ == "__main__":
    from governance.contracts import find_contract
    from governance.sample_data import make_patient

    df = make_patient("B")
    df.loc[0, "admissionweight"] = 0.5
    ho_so = profile_pandas(df, find_contract("raw_patient_hospital_B"))
    print(f"{ho_so['so_dong']} dòng, hợp đồng {ho_so['hop_dong']}")
    for ten, tt in ho_so["cot"].items():
        print(f"  {ten:<20} {tt['type']:<8} trống {tt['so_rong']:>3}  {tt.get('vi_pham', '')}")
