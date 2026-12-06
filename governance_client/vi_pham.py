"""Vi phạm (sự cố chất lượng / schema / lineage / riêng tư) qua governance-api."""

from __future__ import annotations

from typing import Optional

from governance_client import ket_noi


def report_violation(error_type: str, severity: str, table: str, details: str, column: Optional[str] = None,
                     blocked: bool = True, db_path: Optional[str] = None, in_ra: Optional[bool] = None,
                     key: Optional[str] = None, mot_lan_moi_lan_chay: bool = False) -> dict:
    return ket_noi.goi("violations.report", error_type=error_type, severity=severity, table=table, details=details,
                       column=column, blocked=blocked, in_ra=in_ra, key=key,
                       mot_lan_moi_lan_chay=mot_lan_moi_lan_chay, db_path=db_path)


def update_affected_ai_tables(run_ids, db_path: Optional[str] = None) -> int:
    return ket_noi.goi("violations.update_affected_ai_tables", run_ids=list(run_ids), db_path=db_path)


def get_violations(db_path: Optional[str] = None, severity: Optional[str] = None, table: Optional[str] = None,
                   since_id: int = 0, run_id: Optional[str] = None, status: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("violations.list", severity=severity, table=table, since_id=since_id, run_id=run_id,
                       status=status, db_path=db_path)


def summarize(db_path: Optional[str] = None, since_id: int = 0, in_ra: bool = True) -> dict:
    return ket_noi.goi("violations.summary", since_id=since_id, in_ra=in_ra, db_path=db_path)


def acknowledge_violations(nguoi_duyet: str, ids, ly_do: str, db_path: Optional[str] = None) -> dict:
    return ket_noi.goi("violations.acknowledge", nguoi_duyet=nguoi_duyet, ids=[int(i) for i in ids], ly_do=ly_do,
                       db_path=db_path)


def revoke_acknowledgement(nguoi_duyet: str, ma_chap_nhan: int, db_path: Optional[str] = None) -> None:
    ket_noi.goi("violations.revoke", nguoi_duyet=nguoi_duyet, ma_chap_nhan=int(ma_chap_nhan), db_path=db_path)


def get_acknowledgements(db_path: Optional[str] = None, con_hieu_luc: bool = True) -> list[dict]:
    return ket_noi.goi("violations.acknowledgements", con_hieu_luc=con_hieu_luc, db_path=db_path)
