"""
Một lần chạy pipeline vận hành: raw -> standardized -> AI-ready trong CÙNG một lần chạy (một run_id), dùng cho lập lịch
(cron, pipeline/lich_chay.py, Airflow: orchestration/airflow/). Khác run_demo.py: không xóa DB, không gây lỗi giả lập.

    python -m pipeline.run_pipeline                    # chạy ngay
    python -m pipeline.run_pipeline --chi-khi-co-moi   # chỉ chạy khi có việc (xem bên dưới), không thì bỏ qua
    python -m pipeline.run_pipeline --chi-kiem-tra     # chỉ báo có việc không (mã thoát 0 = có, 99 = không)

"Có việc" khi một trong các điều sau đúng (so với dữ liệu đã ghi trong metadata.db):
    - tầng raw có file mới (đường dẫn chưa từng ghi trong batch_ingestions) hoặc file bị sửa (checksum khác lần ghi
      gần nhất của chính đường dẫn đó - kể cả sửa rồi trả về nội dung cũ)
    - phiên bản code pipeline (gồm sổ nguồn) khác lần chạy gần nhất
    - phiên bản cấu hình (băm nội dung contracts/*.yaml) khác lần chạy gần nhất: hợp đồng dữ liệu đổi
    - kỹ sư vừa duyệt đổi tên cột sau lần chạy gần nhất (lô bị chặn giờ qua được cổng)
    - kỹ sư vừa duyệt đúng phiên bản code của lần chạy gần nhất (bảng bị chặn vì lệch đầu ra giờ ghi được). Duyệt phiên
      bản hợp đồng thì không: lệch do hợp đồng chỉ cảnh báo, bảng đã được ghi
    - vùng landing có tệp gốc chờ chuyển đổi (nguồn khác định dạng)
    - chưa từng chạy

Các bước của MỘT lần chạy nằm ở đúng một chỗ: chay_mot_lan(). Vận hành (chay, lịch, Airflow, dashboard), run_demo.py,
run_eval.py và kiểm thử đều gọi hàm này, nên cùng một luồng:

    0. tệp gốc -> raw        (pipeline/chuyen_doi_nguon.py) chuyển các đợt tệp gốc trong vùng landing về lược đồ chuẩn
    1. raw -> standardized   (pipeline/standardize.py)    gate1 (cấu trúc) + gate2 (giá trị) trên TỪNG LÔ raw
    2. standardized -> AI-ready (pipeline/build_ai_ready.py) kiểm tra nguồn gốc đầu vào, gate3 trên từng bảng AI-ready
    3. tra lại bảng AI-ready bị ảnh hưởng cho các vi phạm của lần chạy (lineage tự động chỉ có SAU khi ghi bảng)
    4. đối chiếu catalog với kho (bảng / thư mục không qua pipeline đăng ký -> UNREGISTERED_DATASET)

Khóa chống chạy chồng: file <metadata.db>.lock (flock). Lần chạy trước chưa xong thì lần sau bỏ qua.
Mã thoát: 0 = thành công / một phần bị chặn / không có việc, 1 = bị chặn hoàn toàn (BLOCKED), 2 = lỗi (FAILED),
99 = (--chi-kiem-tra) không có việc. Airflow coi mã 99 là "skipped".
"""

import argparse
import fcntl
import os
import sys
from contextlib import contextmanager
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Mọi trao đổi với nền tảng governance đi qua governance-api (thư viện governance_client)
from governance_client import provenance  # noqa: E402
from governance_client.catalog import reconcile_catalog  # noqa: E402
from governance_client.tiep_nhan import dot_cho_chuyen_doi  # noqa: E402
from governance_client.vi_pham import update_affected_ai_tables  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent

ACTOR = "pipeline_service"
MA_KHONG_CO_VIEC = 99


def ly_do_can_chay(db_path: Optional[str] = None, raw_dir: Optional[str] = None) -> list[str]:
    """Các lý do cần chạy pipeline (rỗng = không có việc)."""
    from governance_client.kho import to_catalog_path
    from pipeline import standardize

    trang_thai = provenance.scheduler_state(db_path)
    lan_cuoi, duyet_moi = trang_thai["lan_cuoi"], trang_thai["duyet_moi"]
    if lan_cuoi is None:
        return ["chưa từng chạy"]

    ly_do = []
    da_ghi = provenance.last_checksums(db_path=db_path)
    moi, bi_sua = [], []
    for f in standardize.tim_file_gui(raw_dir or standardize.RAW_DIR, db_path):
        cu = da_ghi.get(to_catalog_path(f.duong_dan))
        if cu is None:
            moi.append(f)
        elif cu["checksum"] != f.checksum:
            bi_sua.append(f)
    for nhom, ten in ((moi, "mới"), (bi_sua, "bị sửa")):
        if nhom:
            cac_vien = sorted({f.vien for f in nhom})
            ly_do.append(f"{len(nhom)} file raw {ten} ở {len(cac_vien)} viện ({', '.join(cac_vien[:5])}"
                         + (" ..." if len(cac_vien) > 5 else "") + ")")
    if lan_cuoi["code_version"] != provenance.get_code_version():
        ly_do.append(f"code pipeline đổi ({lan_cuoi['code_version']} -> {provenance.get_code_version()})")
    # Lần chạy cũ (trước khi có phiên bản cấu hình) ghi '' -> không biết, không coi là đổi
    tep_doi = provenance.config_changes(lan_cuoi["config_version"] or "", db_path)
    if tep_doi:
        ly_do.append(f"hợp đồng dữ liệu đổi: {', '.join(tep_doi)} "
                     f"({lan_cuoi['config_version']} -> {provenance.get_config_version()})")
    if duyet_moi:
        ly_do.append(f"{duyet_moi} đổi tên cột vừa được duyệt")
    if trang_thai["duyet_code"]:
        ly_do.append("phiên bản code vừa được duyệt")
    cho = dot_cho_chuyen_doi(db_path)
    if cho:
        ly_do.append(f"có tệp gốc chờ chuyển đổi: {len(cho)} đợt của viện {', '.join(sorted({d['hospital'] for d in cho}))}")
    return ly_do


@contextmanager
def khoa_chay(db_path: Optional[str] = None):
    """
    Khóa độc quyền (flock) cho một lần chạy; yield False nếu lần chạy khác đang giữ khóa. Khóa là của hệ sinh thái
    pipeline (tệp PIPELINE_LOCK_FILE, mặc định .pipeline.lock ở gốc repo; test: cạnh tệp DB tạm).
    """
    if os.environ.get("PIPELINE_LOCK_FILE"):
        duong_dan = os.environ["PIPELINE_LOCK_FILE"]
    elif db_path and not db_path.startswith(("postgresql://", "postgres://")):
        duong_dan = db_path + ".lock"
    else:
        duong_dan = str(ROOT / ".pipeline.lock")
    os.makedirs(os.path.dirname(os.path.abspath(duong_dan)), exist_ok=True)
    with open(duong_dan, "w") as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            fcntl.flock(f, fcntl.LOCK_UN)


def _lan_chay_tao_standardized(db_path: Optional[str] = None) -> list[str]:
    """run_id của các lần chạy đã tạo phiên bản mới nhất của mỗi bảng standardized."""
    return provenance.latest_standardized_runs(db_path)


# ---------------------------------------------------------------------------
# Các bước của một lần chạy. chay_mot_lan() gọi lần lượt trong một tiến trình; DAG Airflow gọi mỗi bước thành một
# task riêng (pipeline/tung_buoc.py) nhưng vẫn chung một run_id - hai cách cùng dùng đúng các hàm này.
# ---------------------------------------------------------------------------

def buoc_chuyen_doi(db_path: Optional[str] = None, raw_dir: Optional[str] = None) -> dict:
    """Bước 0: tệp gốc trong vùng landing -> raw theo lược đồ chuẩn (không cần Spark). Đợt lỗi không làm dừng lần chạy."""
    from pipeline import chuyen_doi_nguon, standardize

    return chuyen_doi_nguon.main(db_path, raw_dir or standardize.RAW_DIR)


def buoc_standardize(spark, db_path: Optional[str] = None, raw_dir: Optional[str] = None,
                     std_dir: Optional[str] = None) -> dict:
    """Bước 1: raw -> standardized (gate1 + gate2 trên từng lô)."""
    from pipeline import standardize

    return standardize.main(db_path, raw_dir or standardize.RAW_DIR, std_dir or standardize.STD_DIR, spark)


def buoc_ai_ready(spark, db_path: Optional[str] = None, std_dir: Optional[str] = None,
                  ai_dir: Optional[str] = None) -> dict:
    """Bước 2: standardized -> AI-ready (kiểm tra nguồn gốc đầu vào, gate3). Trả về {"ai_enc", "ai_gold"}: ai_enc = DataFrame pandas của
    ai_ready_encounters (hoặc None), ai_gold = {"encounters": DataFrame pandas,
    "vitals": số dòng, "labs": số dòng}, mỗi giá trị None nếu bảng đó bị chặn / thiếu đầu vào."""
    from pipeline import build_ai_ready, standardize

    ket_qua_gold = {}
    ai_enc = build_ai_ready.main(db_path, std_dir or standardize.STD_DIR, ai_dir or build_ai_ready.AI_DIR, spark,
                                 ket_qua_gold=ket_qua_gold)
    return {"ai_enc": ai_enc, "ai_gold": ket_qua_gold}


def buoc_hoan_tat(run_id: str, db_path: Optional[str] = None, raw_dir: Optional[str] = None,
                  std_dir: Optional[str] = None, ai_dir: Optional[str] = None) -> None:
    """Bước 3 + 4: tra lại bảng AI-ready bị ảnh hưởng cho vi phạm của lần chạy; đối chiếu catalog với kho."""
    from pipeline import build_ai_ready, standardize

    # Vi phạm ghi lúc chạy cổng (trước khi có lineage tự động của lần ghi này) chưa tra được bảng AI-ready:
    # tra lại cho lần chạy này và các lần chạy đã tạo bảng standardized đầu vào
    update_affected_ai_tables([run_id, *_lan_chay_tao_standardized(db_path)], db_path)
    reconcile_catalog(db_path, raw_dir or standardize.RAW_DIR, std_dir or standardize.STD_DIR,
                      ai_dir or build_ai_ready.AI_DIR)


def chay_mot_lan(spark, db_path: Optional[str] = None, raw_dir: Optional[str] = None, std_dir: Optional[str] = None,
                 ai_dir: Optional[str] = None, ghi_chu: str = "chạy theo yêu cầu") -> dict:
    """
    Các bước của MỘT lần chạy pipeline, theo đúng thứ tự (xem đầu file). Không khóa, không xét "có việc không":
    việc đó của chay(). Trả về dict: run_id, chuyen_doi (kết quả bước 0), standardize (kết quả bước 1), ai_enc (DataFrame pandas của ai_ready_encounters hoặc None), ai_gold (xem buoc_ai_ready).
    """
    with provenance.pipeline_run(ACTOR, ghi_chu, db_path) as run_id:
        kq_goc = buoc_chuyen_doi(db_path, raw_dir)
        kq_std = buoc_standardize(spark, db_path, raw_dir, std_dir)
        kq_ai = buoc_ai_ready(spark, db_path, std_dir, ai_dir)
        buoc_hoan_tat(run_id, db_path, raw_dir, std_dir, ai_dir)
    return {"run_id": run_id, "chuyen_doi": kq_goc, "standardize": kq_std, **kq_ai}


def chay(db_path: Optional[str] = None, raw_dir: Optional[str] = None, std_dir: Optional[str] = None,
         ai_dir: Optional[str] = None, spark=None, ghi_chu: str = "chạy theo lịch",
         chi_khi_co_moi: bool = False) -> Optional[dict]:
    """
    Chạy standardize + build_ai_ready trong một lần chạy. Trả về dict tóm tắt (run_id, trang_thai, ly_do, ...),
    hoặc None nếu bỏ qua (không có việc / lần chạy khác đang chạy).
    """
    from pipeline.spark_session import get_spark

    with khoa_chay(db_path) as duoc_chay:
        if not duoc_chay:
            print("Bỏ qua: một lần chạy pipeline khác đang diễn ra")
            return None
        ly_do = ly_do_can_chay(db_path, raw_dir)
        if chi_khi_co_moi and not ly_do:
            print("Không có việc: không có file raw mới, code và cấu hình không đổi")
            return None
        print("Chạy pipeline vì: " + ("; ".join(ly_do) if ly_do else "chạy theo yêu cầu"))

        tu_tao_spark = spark is None
        spark = spark or get_spark()
        try:
            kq = chay_mot_lan(spark, db_path, raw_dir, std_dir, ai_dir,
                              f"{ghi_chu}: " + ("; ".join(ly_do) or "theo yêu cầu"))
        finally:
            if tu_tao_spark:
                spark.stop()                    # trả RAM của JVM giữa hai lần chạy theo lịch
    run_id, kq_std = kq["run_id"], kq["standardize"]
    trang_thai = next(r["status"] for r in provenance.get_runs(limit=20, db_path=db_path) if r["run_id"] == run_id)
    tom_tat = {"run_id": run_id, "trang_thai": trang_thai, "ly_do": ly_do,
               "chuyen_doi": kq["chuyen_doi"], "lo_bi_chan": kq_std["bi_chan"], "trang_thai_lo": kq_std["trang_thai_lo"]}
    gold = kq.get("ai_gold") or {}
    for khoa in ("encounters", "vitals", "labs"):
        v = gold.get(khoa)
        tom_tat[f"ai_ready_{khoa}"] = None if v is None else (len(v) if hasattr(v, "columns") else int(v))
    print(f"Xong {run_id}: {trang_thai} | lô {kq_std['trang_thai_lo']} | AI-ready (số dòng): "
          f"encounters {tom_tat['ai_ready_encounters']}, "
          f"vitals {tom_tat['ai_ready_vitals']}, labs {tom_tat['ai_ready_labs']}")
    return tom_tat


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Một lần chạy pipeline vận hành (cho cron / lập lịch / Airflow)")
    p.add_argument("--chi-khi-co-moi", action="store_true", help="chỉ chạy khi có file mới / code đổi / vừa duyệt")
    p.add_argument("--chi-kiem-tra", action="store_true", help="chỉ báo có việc không: mã thoát 0 = có, 99 = không")
    p.add_argument("--ghi-chu", default="chạy theo lịch", help="mô tả lần chạy (hiện trên dashboard)")
    a = p.parse_args(argv)

    if a.chi_kiem_tra:
        ly_do = ly_do_can_chay()
        print("Có việc: " + "; ".join(ly_do) if ly_do else "Không có việc")
        return 0 if ly_do else MA_KHONG_CO_VIEC
    try:
        kq = chay(ghi_chu=a.ghi_chu, chi_khi_co_moi=a.chi_khi_co_moi)
    except Exception as loi:                  # lần chạy đã được đóng FAILED trong provenance
        print(f"Lỗi khi chạy pipeline: {type(loi).__name__}: {loi}", file=sys.stderr)
        return 2
    if kq is None:
        return 0
    return {"BLOCKED": 1, "FAILED": 2}.get(kq["trang_thai"], 0)


if __name__ == "__main__":
    sys.exit(main())
