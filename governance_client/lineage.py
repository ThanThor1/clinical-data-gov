"""Tra cứu / ghi lineage qua governance-api (lineage tự động từ OpenLineage: governance_client/openlineage.py)."""

from __future__ import annotations

from typing import Iterable, Optional

from governance_client import ket_noi


def record_sample_lineage(db_path: Optional[str] = None, cac_vien: Optional[Iterable[str]] = None,
                          bang_dich: Optional[Iterable[str]] = None) -> None:
    """Lineage viết tay (dự phòng khi không có OpenLineage)."""
    ket_noi.goi("lineage.record_sample", cac_vien=None if cac_vien is None else sorted(cac_vien),
                bang_dich=None if bang_dich is None else sorted(bang_dich), db_path=db_path)


def get_lineage_edges(db_path: Optional[str] = None, target_table: Optional[str] = None,
                      origin: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("lineage.edges", target_table=target_table, origin=origin, db_path=db_path)


def build_graph(db_path: Optional[str] = None):
    """Đồ thị lineage (networkx.DiGraph) dựng lại từ dạng node-link của API."""
    import networkx as nx

    du_lieu = ket_noi.goi("lineage.graph", db_path=db_path)
    du_lieu.pop("__graph__", None)
    return nx.node_link_graph(du_lieu, edges="links")


def get_impact_paths(table: str, column: Optional[str] = None, db_path: Optional[str] = None) -> list[str]:
    return ket_noi.goi("lineage.impact_paths", table=table, column=column, db_path=db_path)


def get_affected_ai_tables(table: str, column: Optional[str] = None, db_path: Optional[str] = None) -> list[str]:
    return ket_noi.goi("lineage.affected_ai_tables", table=table, column=column, db_path=db_path)


def get_table_tier(table: str, db_path: Optional[str] = None) -> str:
    return ket_noi.goi("lineage.table_tier", table=table, db_path=db_path)
