"""
Xem trước và sau khi chuyển đổi của MỘT lượt nằm ICU thuộc nguồn khác định dạng (để trình bày):
vài dòng gốc Time,Parameter,Value trong vùng landing, và các dòng tương ứng ở các tệp chuẩn trong raw.

    python -m pipeline.xem_chuyen_doi --ma 132539
    python -m pipeline.xem_chuyen_doi --ma 132539 --so-dong 20

Lệnh in dữ liệu bệnh nhân nên hỏi quyền đọc raw của viện đó trước (governance-api ghi audit, như mọi lần đọc raw).
Chỉ tìm trong các đợt đã CONVERTED; đợt chưa chuyển thì chạy pipeline trước.
"""

import argparse
import io
import sys
import tarfile
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd  # noqa: E402

import lake  # noqa: E402
from governance_client.hop_dong import load_sources  # noqa: E402
from governance_client.kho import require_access  # noqa: E402
from governance_client.loi import AccessDenied  # noqa: E402
from governance_client.tiep_nhan import get_source_submissions  # noqa: E402
from pipeline.chuyen_doi_nguon import TepGocLoi, doc_tep_goc  # noqa: E402
from pipeline.source_adapters import LOAI_THEO_TEP  # noqa: E402

ACTOR = "pipeline_service"
TAT_CA = 1_000_000


def _cac_dot_da_chuyen(ma_vien: str, db_path: Optional[str]) -> list[dict]:
    """Bản gửi mới nhất của từng đợt đã CONVERTED, đợt mới trước (cùng dạng với dot_cho_chuyen_doi)."""
    cac_dot: dict = {}
    for d in get_source_submissions(TAT_CA, [ma_vien], db_path):               # mới nhất trước
        if d["status"] == "CONVERTED":
            cac_dot.setdefault(d["batch"], {}).setdefault(d["file_type"], d)
    return [{"hospital": ma_vien, "batch": dot, "tep": list(tep.values())} for dot, tep in cac_dot.items()]


def _dong_goc(tep: dict[str, bytes], ma: int, ma_id: str) -> Optional[tuple[str, list[str], list[str]]]:
    """(tên tệp trong gói, các dòng gốc, [tiêu đề, dòng kết quả điều trị]) của lượt nằm `ma`; None nếu không có trong đợt."""
    with tarfile.open(fileobj=io.BytesIO(tep["records"]), mode="r:gz") as tar:
        for muc in tar:
            if not (muc.isfile() and muc.name.endswith(".txt")):
                continue
            dong = tar.extractfile(muc).read().decode().splitlines()
            if any(d.split(",")[1:] == [ma_id, str(ma)] for d in dong[1:]):
                ket_qua = tep.get("outcomes", b"").decode().splitlines()
                return muc.name, dong, ket_qua[:1] + [d for d in ket_qua[1:] if d.split(",")[0] == str(ma)]
    return None


def xem(ma: int, so_dong: int = 10, db_path: Optional[str] = None, raw_dir: Optional[str] = None) -> bool:
    """In trước / sau của lượt nằm `ma`. Trả về False nếu không thấy trong đợt nào đã chuyển đổi."""
    raw_dir = raw_dir or lake.tier_dir("raw")
    for nguon in load_sources(db_path):
        if nguon["format"] != "eav_long":
            continue
        for ma_vien in nguon["hospitals"]:
            require_access(ACTOR, f"raw_patient_hospital_{ma_vien}", "read", db_path=db_path)
            for dot in _cac_dot_da_chuyen(ma_vien, db_path):
                thay = _dong_goc(doc_tep_goc(dot), ma, nguon["id_parameter"])
                if thay:
                    _in_truoc_sau(nguon, dot, ma, thay, so_dong, raw_dir)
                    return True
    return False


def _in_bang(df: pd.DataFrame, so_dong: int) -> None:
    chu = df.head(so_dong).to_string(index=False, na_rep="") if len(df) else "(không có dòng nào)"
    print("    " + chu.replace("\n", "\n    "))
    if len(df) > so_dong:
        print(f"    ... còn {len(df) - so_dong} dòng")


def _in_truoc_sau(nguon: dict, dot: dict, ma: int, thay: tuple, so_dong: int, raw_dir: str) -> None:
    ten, dong, ket_qua = thay
    duong_dan = {t["file_type"]: t for t in dot["tep"]}
    print(f"TRƯỚC: tệp gốc của nguồn {nguon['name']} ({nguon['format']}) trong vùng landing")
    print(f"  {duong_dan['records']['file_path']}\n  sha256 {duong_dan['records']['checksum'][:12]}… | {ten}, "
          f"{len(dong) - 1} dòng đo")
    for d in dong[:so_dong + 1]:
        print("    " + d)
    if len(dong) - 1 > so_dong:
        print(f"    ... còn {len(dong) - 1 - so_dong} dòng")
    if "outcomes" in duong_dan:
        print(f"  {duong_dan['outcomes']['file_path']}")
        for d in ket_qua:
            print("    " + d)

    thu_muc = lake.join(raw_dir, f"hospital_{dot['hospital']}", dot["batch"])
    print(f"\nSAU: các tệp theo lược đồ chuẩn trong {thu_muc}")
    for ten_tep in LOAI_THEO_TEP:
        with lake.open(lake.join(thu_muc, ten_tep), "rb") as f:
            df = pd.read_csv(f)
        print(f"  {ten_tep}")
        _in_bang(df[df["patientunitstayid"] == ma], so_dong)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Xem một lượt nằm ICU trước và sau khi chuyển đổi nguồn")
    p.add_argument("--ma", type=int, required=True, help="mã lượt nằm ICU ở nguồn (RecordID), ví dụ 132539")
    p.add_argument("--so-dong", type=int, default=10, help="số dòng in ra của mỗi tệp")
    a = p.parse_args(argv)
    try:
        if xem(a.ma, a.so_dong):
            return 0
        print(f"Không thấy lượt nằm {a.ma} trong đợt nào đã chuyển đổi (chưa gửi, hoặc cần chạy pipeline trước)",
              file=sys.stderr)
    except (AccessDenied, TepGocLoi, FileNotFoundError) as loi:
        print(f"Lỗi: {loi}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
