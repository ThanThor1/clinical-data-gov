"""
Một lần chạy pipeline vận hành: raw -> standardized -> AI-ready trong CÙNG một lần chạy (một run_id), dùng cho lập lịch
(cron, pipeline/lich_chay.py, Airflow: orchestration/airflow/). Khác run_demo.py: không xóa DB, không gây lỗi giả lập.

    python -m pipeline.run_pipeline                    # chạy ngay
    python -m pipeline.run_pipeline --chi-khi-co-moi   # chỉ chạy khi có việc (xem bên dưới), không thì bỏ qua
    python -m pipeline.run_pipeline --chi-kiem-tra     # chỉ báo có việc không (mã thoát 0 = có, 99 = không)

"Có việc" khi một trong các điều sau đúng (so với dữ liệu đã ghi trong metadata.db):
    - tầng raw có file mới hoặc file bị sửa (checksum chưa từng xuất hiện trong batch_ingestions)
    - phiên bản code pipeline (gồm sổ nguồn) khác lần chạy gần nhất
    - phiên bản cấu hình (băm nội dung contracts/*.yaml) khác lần chạy gần nhất: hợp đồng dữ liệu đổi
    - kỹ sư vừa duyệt đổi tên cột sau lần chạy gần nhất (lô bị chặn giờ qua được cổng)
    - chưa từng chạy

Các bước của MỘT lần chạy nằm ở đúng một chỗ: chay_mot_lan(). Vận hành (chay, lịch, Airflow, dashboard), run_demo.py,
run_eval.py và kiểm thử đều gọi hàm này, nên cùng một luồng:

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
import sys
from contextlib import contextmanager
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from catalog_access.init_db import DEFAULT_DB_PATH, get_db_connection, init_database  # noqa: E402
from governance import provenance  # noqa: E402
from governance.catalog_reconcile import reconcile_catalog  # noqa: E402
from governance.violation_engine import update_affected_ai_tables  # noqa: E402

ACTOR = "pipeline_service"
MA_KHONG_CO_VIEC = 99


def ly_do_can_chay(db_path: Optional[str] = None, raw_dir: Optional[str] = None) -> list[str]:
    """Các lý do cần chạy pipeline (rỗng = không có việc)."""
    from pipeline import standardize

    conn = get_db_connection(db_path)
    try:
        lan_cuoi = conn.execute("SELECT started_at, code_version, config_version FROM pipeline_runs "
                                "WHERE status != 'RUNNING' "
                                "ORDER BY started_at DESC LIMIT 1").fetchone()
        da_biet = {d[0] for d in conn.execute("SELECT DISTINCT checksum FROM batch_ingestions")}
        duyet_moi = (conn.execute("SELECT COUNT(*) FROM schema_approvals WHERE approved_at > ?",
                                  (lan_cuoi["started_at"],)).fetchone()[0] if lan_cuoi else 0)
    finally:
        conn.close()
    if lan_cuoi is None:
        return ["chưa từng chạy"]

    ly_do = []
    cac_file = standardize.tim_file_gui(raw_dir or standardize.RAW_DIR)
    moi = [f for f in cac_file if f.checksum not in da_biet]
    if moi:
        cac_vien = sorted({f.vien for f in moi})
        ly_do.append(f"{len(moi)} file raw mới / bị sửa ở {len(cac_vien)} viện ({', '.join(cac_vien[:5])}"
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
    return ly_do


@contextmanager
def khoa_chay(db_path: Optional[str] = None):
    """Khóa độc quyền (flock) cho một lần chạy; yield False nếu lần chạy khác đang giữ khóa."""
    duong_dan = (db_path or DEFAULT_DB_PATH) + ".lock"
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
    conn = get_db_connection(db_path)
    try:
        return [d[0] for d in conn.execute(
            "SELECT run_id FROM dataset_versions v WHERE tier = 'standardized' AND id = "
            "(SELECT MAX(id) FROM dataset_versions WHERE table_name = v.table_name)")]
    finally:
        conn.close()


def chay_mot_lan(spark, db_path: Optional[str] = None, raw_dir: Optional[str] = None, std_dir: Optional[str] = None,
                 ai_dir: Optional[str] = None, ghi_chu: str = "chạy theo yêu cầu") -> dict:
    """
    Các bước của MỘT lần chạy pipeline, theo đúng thứ tự (xem đầu file). Không khóa, không xét "có việc không":
    việc đó của chay(). Trả về dict: run_id, standardize (kết quả bước 1), ai_icu, ai_24h (DataFrame pandas hoặc None).
    """
    from pipeline import build_ai_ready, standardize

    raw_dir = raw_dir or standardize.RAW_DIR
    std_dir = std_dir or standardize.STD_DIR
    ai_dir = ai_dir or build_ai_ready.AI_DIR
    with provenance.pipeline_run(ACTOR, ghi_chu, db_path) as run_id:
        # 1. raw -> standardized
        kq_std = standardize.main(db_path, raw_dir, std_dir, spark)
        # 2. standardized -> AI-ready
        ket_qua_24h = {}
        ai_icu = build_ai_ready.main(db_path, std_dir, ai_dir, spark, ket_qua_24h=ket_qua_24h)
        # 3. Vi phạm ghi lúc chạy cổng (trước khi có lineage tự động của lần ghi này) chưa tra được bảng AI-ready:
        #    tra lại cho lần chạy này và các lần chạy đã tạo bảng standardized đầu vào
        update_affected_ai_tables([run_id, *_lan_chay_tao_standardized(db_path)], db_path)
        # 4. Đối chiếu catalog với kho
        reconcile_catalog(db_path, raw_dir, std_dir, ai_dir)
    return {"run_id": run_id, "standardize": kq_std, "ai_icu": ai_icu, "ai_24h": ket_qua_24h.get("df")}


def chay(db_path: Optional[str] = None, raw_dir: Optional[str] = None, std_dir: Optional[str] = None,
         ai_dir: Optional[str] = None, spark=None, ghi_chu: str = "chạy theo lịch",
         chi_khi_co_moi: bool = False) -> Optional[dict]:
    """
    Chạy standardize + build_ai_ready trong một lần chạy. Trả về dict tóm tắt (run_id, trang_thai, ly_do, ...),
    hoặc None nếu bỏ qua (không có việc / lần chạy khác đang chạy).
    """
    from pipeline.spark_session import get_spark

    init_database(db_path, seed_sample_data=False)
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
               "lo_bi_chan": kq_std["bi_chan"], "trang_thai_lo": kq_std["trang_thai_lo"],
               "ai_ready_icu_mortality": None if kq["ai_icu"] is None else len(kq["ai_icu"]),
               "ai_ready_mortality_24h": None if kq["ai_24h"] is None else len(kq["ai_24h"])}
    print(f"Xong {run_id}: {trang_thai} | lô {kq_std['trang_thai_lo']} | AI-ready: "
          f"icu {tom_tat['ai_ready_icu_mortality']}, 24h {tom_tat['ai_ready_mortality_24h']} dòng")
    return tom_tat


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Một lần chạy pipeline vận hành (cho cron / lập lịch / Airflow)")
    p.add_argument("--chi-khi-co-moi", action="store_true", help="chỉ chạy khi có file mới / code đổi / vừa duyệt")
    p.add_argument("--chi-kiem-tra", action="store_true", help="chỉ báo có việc không: mã thoát 0 = có, 99 = không")
    p.add_argument("--ghi-chu", default="chạy theo lịch", help="mô tả lần chạy (hiện trên dashboard)")
    a = p.parse_args(argv)

    if a.chi_kiem_tra:
        init_database(seed_sample_data=False)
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
