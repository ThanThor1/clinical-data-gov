"""Đổi kết quả của các hàm governance sang JSON (DataFrame, tập hợp, numpy, NaN, đồ thị networkx, ...)."""

import dataclasses
import math
from datetime import date, datetime
from decimal import Decimal


def sang_json(gia_tri):
    """Giá trị Python bất kỳ của nền tảng -> cấu trúc JSON được (dict / list / str / số / bool / None)."""
    if gia_tri is None or isinstance(gia_tri, (bool, str)):
        return gia_tri
    if isinstance(gia_tri, int):
        return gia_tri
    if isinstance(gia_tri, float):
        return None if math.isnan(gia_tri) or math.isinf(gia_tri) else gia_tri
    if isinstance(gia_tri, Decimal):
        return float(gia_tri)
    if isinstance(gia_tri, (datetime, date)):
        return gia_tri.isoformat()
    if isinstance(gia_tri, bytes):
        return gia_tri.hex()
    if isinstance(gia_tri, dict):
        return {str(k): sang_json(v) for k, v in gia_tri.items()}
    if isinstance(gia_tri, (set, frozenset)):
        try:
            return [sang_json(v) for v in sorted(gia_tri)]
        except TypeError:
            return [sang_json(v) for v in gia_tri]
    if isinstance(gia_tri, (list, tuple)):
        return [sang_json(v) for v in gia_tri]
    if dataclasses.is_dataclass(gia_tri) and not isinstance(gia_tri, type):
        return sang_json(dataclasses.asdict(gia_tri))
    try:
        import pandas as pd

        if isinstance(gia_tri, pd.DataFrame):
            return {"__dataframe__": True, "columns": [str(c) for c in gia_tri.columns],
                    "data": [[sang_json(v) for v in dong] for dong in gia_tri.astype(object).itertuples(index=False)]}
        if isinstance(gia_tri, pd.Series):
            return [sang_json(v) for v in gia_tri.tolist()]
        if gia_tri is pd.NaT:
            return None
        if isinstance(gia_tri, pd.Timestamp):
            return gia_tri.isoformat()
    except ImportError:
        pass
    try:
        import numpy as np

        if isinstance(gia_tri, np.generic):
            return sang_json(gia_tri.item())
        if isinstance(gia_tri, np.ndarray):
            return [sang_json(v) for v in gia_tri.tolist()]
    except ImportError:
        pass
    try:
        import networkx as nx

        if isinstance(gia_tri, nx.Graph):
            return {"__graph__": True, **sang_json(nx.node_link_data(gia_tri, edges="links"))}
    except ImportError:
        pass
    try:
        import pandas as pd

        if pd.isna(gia_tri):
            return None
    except (ImportError, TypeError, ValueError):
        pass
    return str(gia_tri)
