"""Danh mục dữ liệu (catalog) qua governance-api."""

from __future__ import annotations

from typing import Any, Optional

from governance_client import ket_noi


def _df(ket_qua):
    import pandas as pd

    if isinstance(ket_qua, dict) and ket_qua.get("__dataframe__"):
        return pd.DataFrame(ket_qua["data"], columns=ket_qua["columns"])
    return pd.DataFrame(ket_qua)


def register_dataset(name: str, hospital: str, tier: str, owner: str, sensitive_columns: str = "",
                     registered_by: str = "data_steward", db_path: Optional[str] = None, description: str = "",
                     contract: str = "", file_path: str = "", row_count: Optional[int] = None,
                     source_system: str = "", source_format: str = "") -> int:
    return ket_noi.goi("catalog.register", name=name, hospital=hospital, tier=tier, owner=owner,
                       sensitive_columns=sensitive_columns, registered_by=registered_by, description=description,
                       contract=contract, file_path=file_path, row_count=row_count, source_system=source_system,
                       source_format=source_format, db_path=db_path)


def list_datasets(tier: Optional[str] = None, hospital: Optional[str] = None, db_path: Optional[str] = None,
                  as_df: bool = False) -> Any:
    ket_qua = ket_noi.goi("catalog.list", tier=tier, hospital=hospital, as_df=as_df, db_path=db_path)
    return _df(ket_qua) if as_df else ket_qua


def get_dataset(name: str, db_path: Optional[str] = None) -> Optional[dict]:
    return ket_noi.goi("catalog.get", name=name, db_path=db_path)


def reconcile_catalog(db_path: Optional[str] = None, raw_dir: Optional[str] = None, std_dir: Optional[str] = None,
                      ai_dir: Optional[str] = None) -> list[dict]:
    """Đối chiếu kho với catalog: bảng có trong kho mà chưa đăng ký -> vi phạm UNREGISTERED_DATASET."""
    return ket_noi.goi("catalog.reconcile", raw_dir=raw_dir, std_dir=std_dir, ai_dir=ai_dir, db_path=db_path)
