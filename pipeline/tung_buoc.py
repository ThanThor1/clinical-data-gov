"""
Chạy TỪNG BƯỚC của một lần chạy pipeline trong các tiến trình riêng, chung một run_id - cho DAG Airflow
(orchestration/airflow/clinical_data_gov_dag.py), mỗi bước một task:

    python -m pipeline.tung_buoc bat-dau --ghi-chu "..."   mở lần chạy trên governance-api, in run_id ở DÒNG CUỐI
                                                           (Airflow lấy làm XCom); mã 99 = lần chạy khác đang dở
    python -m pipeline.tung_buoc chuyen-doi  --run-id R    tệp gốc trong vùng landing -> raw (nguồn khác định dạng)
    python -m pipeline.tung_buoc standardize --run-id R    raw -> standardized       (gate1 + gate2 trên từng lô)
    python -m pipeline.tung_buoc ai-ready    --run-id R    standardized -> AI-ready  (gate3)
    python -m pipeline.tung_buoc hoan-tat    --run-id R    tra bảng AI-ready bị ảnh hưởng + đối chiếu catalog
    python -m pipeline.tung_buoc ket-thuc    --run-id R    đóng lần chạy (trạng thái tính từ đầu ra / vi phạm);
                                                           không có run_id (lần này không có việc) -> mã 99
    python -m pipeline.tung_buoc tom-tat                   thống kê vi phạm (qua governance-api)

Các bước gọi đúng các hàm mà chay_mot_lan() dùng (pipeline/run_pipeline.py). Một bước lỗi (kể cả bị Airflow dừng vì
quá giờ - SIGTERM) -> lần chạy đóng FAILED ngay, mã thoát 2; các bước sau Airflow bỏ qua.
"""

import argparse
import signal
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from governance_client import hop_dong, ket_noi, provenance  # noqa: E402
from pipeline import run_pipeline  # noqa: E402

MA_BO_QUA = 99
DANG_DO_TOI_DA = timedelta(hours=2)        # lần chạy RUNNING cũ hơn coi như đã chết, không chặn lần mới


def _so_dong(v) -> str:
    """Mô tả kết quả một bảng AI-ready: None = bị chặn / thiếu đầu vào, DataFrame pandas hoặc số dòng."""
    if v is None:
        return "bị chặn"
    return f"{len(v) if hasattr(v, 'columns') else int(v)} dòng"


def _lan_chay(run_id: str):
    return next((r for r in provenance.get_runs(limit=200) if r["run_id"] == run_id), None)


def bat_dau(ghi_chu: str) -> int:
    for r in provenance.get_runs(limit=10):
        if r["status"] == "RUNNING" and datetime.now() - datetime.fromisoformat(r["started_at"]) < DANG_DO_TOI_DA:
            print(f"Bỏ qua: lần chạy {r['run_id']} đang dở ({r['started_at']})")
            return MA_BO_QUA
    hop_dong.lam_moi()
    run_id = provenance.start_run(run_pipeline.ACTOR, ghi_chu)
    print(run_id)
    return 0


def _chay_buoc(ten: str, run_id: str) -> int:
    """Chạy một bước trong ngữ cảnh lần chạy `run_id`; lỗi -> đóng lần chạy FAILED."""
    from pipeline.spark_session import get_spark

    def _bi_dung(*_):
        raise SystemExit(143)

    signal.signal(signal.SIGTERM, _bi_dung)
    spark = None
    try:
        with ket_noi.dat_ngu_canh(run_id=run_id, batch=""):
            if ten == "hoan-tat":
                run_pipeline.buoc_hoan_tat(run_id)
            elif ten == "chuyen-doi":
                run_pipeline.buoc_chuyen_doi()
            else:
                spark = get_spark()
                if ten == "standardize":
                    kq = run_pipeline.buoc_standardize(spark)
                    print(f"Lô theo kết quả cổng: {kq['trang_thai_lo']} | bị chặn: {len(kq['bi_chan'])}")
                else:
                    kq = run_pipeline.buoc_ai_ready(spark)
                    bang = {f"ai_ready_{k}": v for k, v in (kq.get("ai_gold") or {}).items()}
                    print("AI-ready: " + ", ".join(f"{k} {_so_dong(v)}" for k, v in bang.items()))
    except BaseException as loi:
        print(f"Bước {ten} lỗi: {type(loi).__name__}: {loi}", file=sys.stderr)
        try:
            provenance.finish_run(run_id, "FAILED")
        except Exception as loi_dong:
            print(f"Không đóng được lần chạy {run_id}: {loi_dong}", file=sys.stderr)
        return 2
    finally:
        if spark is not None:
            spark.stop()
    return 0


def ket_thuc(run_id: str) -> int:
    if not run_id or run_id == "None":
        print("Không có lần chạy nào (lần này không có việc)")
        return MA_BO_QUA
    r = _lan_chay(run_id)
    if r is None:
        print(f"Không thấy lần chạy {run_id}", file=sys.stderr)
        return 2
    trang_thai = provenance.finish_run(run_id) if r["status"] == "RUNNING" else r["status"]
    print(f"Lần chạy {run_id}: {trang_thai}")
    # Lô / bảng bị chặn là việc của governance (đã ghi vi phạm), không phải lỗi vận hành của DAG
    return 2 if trang_thai == "FAILED" else 0


def tom_tat() -> int:
    from governance_client.vi_pham import summarize

    summarize()
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Chạy từng bước của một lần chạy pipeline (cho Airflow)")
    p.add_argument("buoc", choices=["bat-dau", "chuyen-doi", "standardize", "ai-ready", "hoan-tat", "ket-thuc", "tom-tat"])
    p.add_argument("--run-id", default="")
    p.add_argument("--ghi-chu", default="Airflow")
    a = p.parse_args(argv)
    if a.buoc == "bat-dau":
        return bat_dau(a.ghi_chu)
    if a.buoc == "ket-thuc":
        return ket_thuc(a.run_id)
    if a.buoc == "tom-tat":
        return tom_tat()
    if not a.run_id or a.run_id == "None":
        print("Thiếu --run-id", file=sys.stderr)
        return 2
    return _chay_buoc(a.buoc, a.run_id)


if __name__ == "__main__":
    sys.exit(main())
