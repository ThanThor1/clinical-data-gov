"""
Provenance qua governance-api: lần chạy, lô nguồn, phiên bản bảng đầu ra.

Pipeline tự tính các dữ kiện về dữ liệu của mình (checksum SHA-256 của file / của phiên bản bảng Delta, số phiên bản
Delta, phiên bản code) rồi báo lên nền tảng; nền tảng ghi lại theo mô hình W3C PROV (governance/provenance.py).

    with pipeline_run("pipeline_service", "chuẩn hóa") as run_id:
        with batch_context("hospital_B/2026-10-29_20-00-00"):
            ... check_gate(...)            # vi phạm / audit trên nền tảng tự gắn run_id và lô
            record_batch(...)
        record_dataset_version(..., inputs=[("batch", 12), ("batch", 13)])
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Optional

from governance_client import hop_dong, ket_noi
from governance_client.kho import delta_version, file_checksum, path_checksum  # noqa: F401
from governance_client.phien_ban_code import get_code_version  # noqa: F401


# ---------------------------------------------------------------------------
# Lần chạy
# ---------------------------------------------------------------------------

def current_run_id() -> str:
    return ket_noi.ngu_canh().get("run_id") or ""


def start_run(actor: str, note: str = "", db_path: Optional[str] = None) -> str:
    return ket_noi.goi("provenance.start_run", actor=actor, note=note, code_version=get_code_version(),
                       db_path=db_path)


def finish_run(run_id: str, status: Optional[str] = None, db_path: Optional[str] = None) -> str:
    return ket_noi.goi("provenance.finish_run", run_id=run_id, status=status, db_path=db_path)


@contextmanager
def pipeline_run(actor: str, note: str = "", db_path: Optional[str] = None):
    """
    Bọc một lần chạy pipeline (mở / đóng trên nền tảng). Đang nằm trong một lần chạy khác thì dùng lại run_id đó.
    Lỗi bất ngờ -> lần chạy đóng với trạng thái FAILED. Mỗi lần chạy đọc cấu hình (hợp đồng, nguồn) mới nhất.
    """
    dang_chay = current_run_id()
    if dang_chay:
        yield dang_chay
        return
    hop_dong.lam_moi()
    run_id = start_run(actor, note, db_path)
    try:
        with ket_noi.dat_ngu_canh(run_id=run_id, batch=""):
            yield run_id
    except BaseException:
        finish_run(run_id, "FAILED", db_path)
        raise
    finish_run(run_id, db_path=db_path)


def batch_context(batch: str):
    """Đánh dấu lô đang xử lý: vi phạm phát sinh trong khối này được nền tảng ghi kèm tên lô."""
    return ket_noi.dat_ngu_canh(batch=batch)


# ---------------------------------------------------------------------------
# Lô nguồn và phiên bản đầu ra
# ---------------------------------------------------------------------------

def record_batch(table_name: str, hospital: str, batch: str, source_file: str, row_count: int, status: str,
                 schema_version: Optional[int] = None, contract: str = "", run_id: Optional[str] = None,
                 db_path: Optional[str] = None, checksum: Optional[str] = None, mapping: str = "") -> int:
    return ket_noi.goi("provenance.record_batch", table_name=table_name, hospital=hospital, batch=batch,
                       source_file=source_file, row_count=int(row_count), status=status,
                       schema_version=schema_version, contract=contract, run_id=run_id,
                       checksum=checksum or file_checksum(source_file), mapping=mapping, db_path=db_path)


def record_dataset_version(table_name: str, tier: str, file_path: str, row_count: int,
                           inputs: list[tuple[str, int]], run_id: Optional[str] = None,
                           db_path: Optional[str] = None, ho_so: Optional[dict] = None) -> int:
    """Ghi phiên bản bảng vừa ghi: checksum và số phiên bản Delta tính tại đây, trên kho của pipeline."""
    return ket_noi.goi("provenance.record_version", table_name=table_name, tier=tier,
                       file_path=file_path, row_count=int(row_count), inputs=list(inputs),
                       run_id=run_id, ho_so=ho_so, checksum=path_checksum(file_path),
                       table_version=delta_version(file_path), code_version=get_code_version(), db_path=db_path)


def record_unchanged_version(previous: dict, inputs: list[tuple[str, int]], run_id: Optional[str] = None,
                             db_path: Optional[str] = None) -> int:
    return ket_noi.goi("provenance.record_unchanged", previous=previous, inputs=list(inputs), run_id=run_id,
                       db_path=db_path)


def verify_input(table_name: str, duong_dan: str, db_path: Optional[str] = None) -> Optional[int]:
    """Bảng đầu vào có đúng là một phiên bản pipeline đã ghi không (so checksum tính tại đây)."""
    return ket_noi.goi("provenance.verify_input", table_name=table_name, duong_dan=duong_dan,
                       checksum=path_checksum(duong_dan), db_path=db_path)


# ---------------------------------------------------------------------------
# Tra cứu
# ---------------------------------------------------------------------------

def get_config_version(db_path: Optional[str] = None) -> str:
    return hop_dong.config_version(db_path)


def config_changes(phien_ban_cu: str, db_path: Optional[str] = None) -> list[str]:
    return ket_noi.goi("provenance.config_changes", phien_ban_cu=phien_ban_cu, db_path=db_path)


def last_checksums(chi_lo_da_nhan: bool = False, db_path: Optional[str] = None) -> dict[str, dict]:
    return ket_noi.goi("provenance.last_checksums", chi_lo_da_nhan=chi_lo_da_nhan, db_path=db_path)


def get_runs(limit: int = 50, db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("provenance.runs", limit=limit, db_path=db_path)


def get_batches(run_id: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("provenance.batches", run_id=run_id, db_path=db_path)


def get_batches_by_id(ids, db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("provenance.batches_by_id", ids=[int(i) for i in ids], db_path=db_path)


def direct_input_batches(version_id: int, db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("provenance.direct_input_batches", version_id=int(version_id), db_path=db_path)


def get_dataset_versions(table_name: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("provenance.versions", table_name=table_name, db_path=db_path)


def get_latest_version(table_name: str, db_path: Optional[str] = None) -> Optional[dict]:
    return ket_noi.goi("provenance.latest_version", table_name=table_name, db_path=db_path)


def trace_version(version_id: int, db_path: Optional[str] = None) -> Optional[dict]:
    return ket_noi.goi("provenance.trace", version_id=int(version_id), db_path=db_path)


def source_batches(version_id: int, db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("provenance.source_batches", version_id=int(version_id), db_path=db_path)


def verify_version(version_id: int, db_path: Optional[str] = None) -> dict:
    """Nền tảng tính lại checksum của phiên bản trên kho (chỉ đọc) để phát hiện bảng bị sửa ngoài pipeline."""
    return ket_noi.goi("provenance.verify_version", version_id=int(version_id), db_path=db_path)


def format_trace(nut: dict, thut_le: str = "") -> list[str]:
    """Cây provenance dạng các dòng chữ để in ra màn hình."""
    v = nut["version"]
    delta = f" | Delta v{v['table_version']}" if v.get("table_version") is not None else ""
    dong = [f"{thut_le}{v['table_name']} #{v['id']}{delta} | {v['row_count']} dòng | sha256 {v['checksum'][:12]}… "
            f"| run {v['run_id']} | {v['created_at']}"]
    for con in nut["inputs"]:
        if "batch" in con:
            b = con["batch"]
            rong = "(tệp rỗng từ nguồn) " if b["row_count"] == 0 else ""     # tệp chỉ có dòng tiêu đề cột
            dong.append(f"{thut_le}  └─ lô #{b['id']} {b['table_name']} / {b['batch']} | {b['row_count']} dòng {rong}"
                        f"| {b['status']} | sha256 {b['checksum'][:12]}… | {b['source_file']}")
            for t in con.get("tep_goc", []):
                dong.append(f"{thut_le}       └─ tệp gốc | sha256 {t['checksum'][:12]}… | {t['file_path']} "
                            f"| {t['submitted_by']} gửi {t['submitted_at']}")
        else:
            dong.extend(format_trace(con, thut_le + "  "))
    return dong


def scheduler_state(db_path: Optional[str] = None) -> dict:
    return ket_noi.goi("provenance.scheduler_state", db_path=db_path)


def latest_standardized_runs(db_path: Optional[str] = None) -> list[str]:
    return ket_noi.goi("provenance.latest_standardized_runs", db_path=db_path)


def delta_history(file_path: str, limit: int = 20) -> list[dict]:
    """Lịch sử phiên bản Delta của bảng (nền tảng đọc nhật ký giao dịch trên kho)."""
    return ket_noi.goi("provenance.delta_history", file_path=file_path, limit=limit)


def blocking_counts_by_run(limit: int = 12, db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("provenance.blocking_counts", limit=limit, db_path=db_path)
