"""
Bước đầu tiên của một lần chạy pipeline: chuyển TỆP GỐC của nguồn khác định dạng về lược đồ chuẩn của tầng raw.

    vùng landing (tệp gốc, giữ nguyên từng byte)  ->  raw/hospital_<mã>/<đợt>/{patient,lab,vitalPeriodic,apacheApsVar}.csv

Với mỗi đợt nền tảng báo RECEIVED (governance/tiep_nhan_goc.py):
  1. đọc tệp gốc, đối chiếu SHA-256 với bản bệnh viện đã báo gửi;
  2. chuyển đổi trên bộ nhớ (pipeline/source_adapters.bang_tu_tep_goc) theo ánh xạ trong sổ nguồn, lấy qua API;
  3. cả đợt chuyển được mới ghi các tệp chuẩn vào raw, đăng ký như một đợt gửi bình thường, rồi báo CONVERTED kèm liên kết
     từng tệp raw -> tệp gốc (đường dẫn, checksum) để truy vết.
Tệp mất, sai checksum, hỏng hay sai định dạng -> đợt FAILED kèm lý do, không ghi gì vào raw (raw của bản gửi trước, nếu có,
giữ nguyên); các đợt khác vẫn chuyển tiếp. Kho không đọc được (mất kết nối) -> giữ RECEIVED, lần chạy sau thử lại.
Đợt đã CONVERTED không chuyển lại, kể cả khi ánh xạ trong sổ nguồn đổi; muốn chuyển lại thì yêu cầu đích danh.

    python -m pipeline.chuyen_doi_nguon                               # xem các đợt đang chờ
    python -m pipeline.chuyen_doi_nguon --lam-lai c2012/<đợt>         # chuyển lại đợt này ở lần chạy pipeline sau
"""

import argparse
import hashlib
import io
import sys
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import lake  # noqa: E402
from governance_client import ket_noi  # noqa: E402
from governance_client.hop_dong import source_of_hospital  # noqa: E402
from governance_client.kho import from_catalog_path  # noqa: E402
from governance_client.tiep_nhan import (bao_chuyen_doi_loi, dot_cho_chuyen_doi, ghi_dot_da_chuyen,  # noqa: E402
                                         yeu_cau_chuyen_doi_lai)
from pipeline.source_adapters import bang_tu_tep_goc, tep_goc_cua_bang  # noqa: E402


class TepGocLoi(Exception):
    """Tệp gốc của đợt không dùng được: đợt FAILED với lý do này."""


def doc_tep_goc(dot_goc: dict) -> dict[str, bytes]:
    """{loại tệp: các byte} của một đợt, đã đối chiếu checksum với bản báo gửi."""
    tep = {}
    for t in dot_goc["tep"]:
        try:
            with lake.open(from_catalog_path(t["file_path"]), "rb") as f:
                du_lieu = f.read()
        except FileNotFoundError:
            raise TepGocLoi(f"Không thấy tệp gốc {t['file_path']}") from None
        checksum = hashlib.sha256(du_lieu).hexdigest()
        if checksum != t["checksum"]:
            raise TepGocLoi(f"Tệp gốc {t['file_path']} có SHA-256 {checksum[:12]}…, khác bản bệnh viện báo gửi "
                            f"({t['checksum'][:12]}…)")
        tep[t["file_type"]] = du_lieu
    return tep


def _chuyen(nguon: dict, tep: dict[str, bytes]) -> dict:
    """Các bảng chuẩn của một đợt, tính trên bộ nhớ. Nội dung tệp gốc không dùng được -> TepGocLoi."""
    try:
        return bang_tu_tep_goc(nguon, {loai: io.BytesIO(du_lieu) for loai, du_lieu in tep.items()})
    except Exception as loi:        # tệp đã đọc đủ và đúng checksum: mọi lỗi ở đây là do nội dung tệp hoặc ánh xạ
        raise TepGocLoi(f"Không chuyển đổi được: {type(loi).__name__}: {loi}"[:500]) from loi


def main(db_path: Optional[str] = None, raw_dir: Optional[str] = None) -> dict:
    """Chuyển mọi đợt đang chờ. Trả về {"da_chuyen", "loi", "cho_lai"}: danh sách nhãn đợt "hospital_<mã>/<đợt>"."""
    ket_qua = {"da_chuyen": [], "loi": [], "cho_lai": []}
    cac_dot = dot_cho_chuyen_doi(db_path)
    print(f"Chuyển đổi nguồn: {len(cac_dot)} đợt tệp gốc chờ trong vùng landing")
    for dot_goc in cac_dot:
        nhan = f"hospital_{dot_goc['hospital']}/{dot_goc['batch']}"
        nguon = source_of_hospital(dot_goc["hospital"], db_path)
        with ket_noi.dat_ngu_canh(batch=nhan):
            try:
                try:
                    tep = doc_tep_goc(dot_goc)
                except TepGocLoi:
                    raise
                except Exception as loi:        # kho lỗi (mất kết nối, hết hạn khóa...), không phải lỗi của tệp
                    ket_qua["cho_lai"].append(nhan)
                    print(f"  ⚠ {nhan}: chưa đọc được tệp gốc ({type(loi).__name__}: {loi}), lần chạy sau thử lại")
                    continue
                bang = _chuyen(nguon, tep)
            except TepGocLoi as loi:
                bao_chuyen_doi_loi(dot_goc, str(loi), db_path)
                ket_qua["loi"].append(nhan)
                print(f"  ⛔ {nhan}: FAILED - {loi}")
                continue
            # Ghi raw lỗi giữa chừng (mất kết nối kho) thì để lần chạy FAILED: đợt vẫn RECEIVED nên lần sau ghi lại đủ
            ghi_dot_da_chuyen(dot_goc, bang, tep_goc_cua_bang(nguon), raw_dir, db_path)
        ket_qua["da_chuyen"].append(nhan)
        print(f"  ✅ {nhan}: " + ", ".join(f"{ten} {len(df)} dòng" for ten, df in bang.items()))
    return ket_qua


def cli(argv=None) -> int:
    p = argparse.ArgumentParser(description="Các đợt tệp gốc chờ chuyển đổi; yêu cầu chuyển đổi lại một đợt")
    p.add_argument("--lam-lai", metavar="VIỆN/ĐỢT", help="đưa đợt này về trạng thái chờ, ví dụ c2012/2026-12-06_08-00-00")
    a = p.parse_args(argv)
    if a.lam_lai:
        vien, _, dot = a.lam_lai.removeprefix("hospital_").partition("/")
        try:
            so_tep = yeu_cau_chuyen_doi_lai(vien, dot)
        except ValueError as loi:
            print(f"Lỗi: {loi}", file=sys.stderr)
            return 1
        print(f"Đợt hospital_{vien}/{dot} ({so_tep} tệp gốc) sẽ được chuyển đổi lại ở lần chạy pipeline sau")
        return 0
    cac_dot = dot_cho_chuyen_doi()
    print(f"{len(cac_dot)} đợt tệp gốc chờ chuyển đổi")
    for d in cac_dot:
        print(f"  hospital_{d['hospital']}/{d['batch']}: " + ", ".join(lake.basename(t["file_path"]) for t in d["tep"]))
    return 0


if __name__ == "__main__":
    sys.exit(cli())
