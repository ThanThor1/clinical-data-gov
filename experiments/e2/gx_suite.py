"""
B1 - Great Expectations 1.25: suite sinh TỰ ĐỘNG từ hợp đồng dữ liệu (contracts/*.yaml), kiểm định DataFrame pandas trong bộ nhớ.

Luật của hợp đồng -> kỳ vọng:
    required                -> bảng có đủ các cột bắt buộc (được thừa cột, thiếu cột không bắt buộc vẫn đạt)
    type int / float        -> kiểu cột là số; int thêm: giá trị là số nguyên (40.0 vẫn được), mostly 99%
    nullable / max_null_pct -> % ô có giá trị >= 100 - max_null_pct (nullable: false -> 100%)
    min / max, allowed_values, pattern -> mostly 99% (luật "> 1% số dòng" của gate2)
Cộng một kỳ vọng phân phối mà gate1 / gate2 không có: trung bình mỗi cột số (không phải cột định danh) của lô nằm trong [p1, p99]
của trung bình các lô sạch đợt 1-2. Thêm vào để so công bằng: GX cũng được cho thấy dữ liệu các lô khác như gate3.

Khác gate1 / gate2, do GX không có khái niệm tương ứng: không có "ít nhất 5 dòng lỗi" (lô nhỏ bị chặn oan nhiều hơn), không có
schema registry (đổi tên cột chỉ thấy là thiếu cột), mostly tính trên số ô có giá trị chứ không trên số dòng.

GX không đọc được luật nào thì báo trượt kèm ngoại lệ (vd. so khoảng trên cột chuỗi): tính là trượt, như khi dùng thật.
"""

import io
import os
import time

import pandas as pd

from experiments.chung.thong_ke import phan_vi

KIEU_SO = ["int64", "float64", "int32", "float32", "int16", "Int64", "Float64"]
MAU_SO_NGUYEN = r"^-?\d+(?:\.0+)?$"
MUC_NANG, MUC_NHE = "critical", "warning"
MIN_LO_THAM_CHIEU = 5          # ít lô hơn thì p1 / p99 vô nghĩa (cột gcs của raw_apache chỉ Challenge 2012 gửi: 2 lô)
PHAN_PHOI = "expect_column_mean_to_be_between"


def cot_so_can_so(hop_dong: dict) -> list[str]:
    """Cột số của hợp đồng dùng cho kỳ vọng phân phối: bỏ cột nhạy cảm và mã dòng / mã viện (tên kết thúc bằng 'id')."""
    return [c for c, luat in hop_dong["columns"].items()
            if luat["type"] in ("int", "float") and not luat["sensitive"] and not c.lower().endswith("id")]


def trung_binh_cot(df: pd.DataFrame, cac_cot) -> dict[str, float]:
    """Trung bình các cột số có mặt và có giá trị."""
    kq = {}
    for c in cac_cot:
        if c in df.columns:
            tb = pd.to_numeric(df[c], errors="coerce").mean()
            if pd.notna(tb):
                kq[c] = float(tb)
    return kq


def khoang_phan_phoi(cac_trung_binh: list[dict]) -> dict[str, tuple[float, float, int]]:
    """[{cột: trung bình}] của các lô sạch -> {cột: (p1, p99, số lô)}; bỏ cột có dưới MIN_LO_THAM_CHIEU lô."""
    theo_cot: dict = {}
    for tb in cac_trung_binh:
        for c, v in tb.items():
            theo_cot.setdefault(c, []).append(v)
    return {c: (phan_vi(v, 0.01), phan_vi(v, 0.99), len(v)) for c, v in theo_cot.items() if len(v) >= MIN_LO_THAM_CHIEU}


def doc_lai_csv(df: pd.DataFrame) -> pd.DataFrame:
    """Ghi ra CSV rồi đọc lại (như lô thật đi qua kho): kiểu cột là kiểu đoán từ tệp, không phải kiểu còn trong bộ nhớ."""
    return pd.read_csv(io.StringIO(df.to_csv(index=False)))


def ky_vong(hop_dong: dict, cac_cot, nguong_ty_le: float = 1.0, khoang: dict | None = None, cot_co_so=None) -> list:
    """
    Danh sách kỳ vọng cho một bảng có các cột `cac_cot`. Kỳ vọng mức cột chỉ sinh cho cột có mặt (cột bắt buộc bị thiếu đã làm
    trượt kỳ vọng tập cột). khoang: {cột: (p1, p99, ...)}; cot_co_so: cột có ít nhất một giá trị (cột trống không có trung bình).
    """
    from great_expectations import expectations as gxe

    mostly = 1 - nguong_ty_le / 100
    cac_cot = set(cac_cot)
    ds = [gxe.ExpectTableColumnsToMatchSet(column_set=[c for c, x in hop_dong["columns"].items() if x["required"]],
                                           exact_match=False, severity=MUC_NANG)]
    for c, luat in hop_dong["columns"].items():
        if c not in cac_cot:
            continue
        if luat["type"] in ("int", "float"):
            # Sai kiểu ở cột không bắt buộc: gate1 cũng chỉ cảnh báo
            ds.append(gxe.ExpectColumnValuesToBeInTypeList(column=c, type_list=KIEU_SO,
                                                           severity=MUC_NANG if luat["required"] else MUC_NHE))
        if luat["type"] == "int":
            ds.append(gxe.ExpectColumnValuesToMatchRegex(column=c, regex=MAU_SO_NGUYEN, mostly=mostly, severity=MUC_NANG))
        if not luat["nullable"]:
            ds.append(gxe.ExpectColumnValuesToNotBeNull(column=c, severity=MUC_NANG))
        elif luat["max_null_pct"] is not None:
            ds.append(gxe.ExpectColumnValuesToNotBeNull(column=c, mostly=1 - luat["max_null_pct"] / 100, severity=MUC_NANG))
        if luat["min"] is not None or luat["max"] is not None:
            ds.append(gxe.ExpectColumnValuesToBeBetween(column=c, min_value=luat["min"], max_value=luat["max"], mostly=mostly,
                                                        severity=MUC_NANG))
        if luat["allowed_values"]:
            ds.append(gxe.ExpectColumnValuesToBeInSet(column=c, value_set=[str(v) for v in luat["allowed_values"]],
                                                      mostly=mostly, severity=MUC_NANG))
        if luat["pattern"]:
            ds.append(gxe.ExpectColumnValuesToMatchRegex(column=c, regex=luat["pattern"], mostly=mostly, severity=MUC_NANG))
    for c in cot_so_can_so(hop_dong):
        if c in (khoang or {}) and c in cac_cot and (cot_co_so is None or c in cot_co_so):
            p1, p99 = khoang[c][:2]
            ds.append(gxe.ExpectColumnMeanToBeBetween(column=c, min_value=p1, max_value=p99, severity=MUC_NANG))
    return ds


class KiemDinh:
    """Ngữ cảnh GX tạm trong bộ nhớ; mỗi loại bảng một batch definition, dùng lại cho mọi lô."""

    def __init__(self, nguong_ty_le: float = 1.0):
        os.environ["GX_ANALYTICS_ENABLED"] = "false"
        import logging

        import great_expectations as gx
        from great_expectations.data_context.types.base import ProgressBarsConfig

        logging.getLogger("great_expectations").setLevel(logging.ERROR)
        self.gx, self.nguong_ty_le = gx, nguong_ty_le
        self.ctx = gx.get_context(mode="ephemeral")
        self.ctx.variables.progress_bars = ProgressBarsConfig(globally=False)
        self.nguon = self.ctx.data_sources.add_pandas("lo_du_lieu")
        self._dinh_nghia, self._suite = {}, {}

    def _batch_definition(self, loai: str):
        if loai not in self._dinh_nghia:
            self._dinh_nghia[loai] = self.nguon.add_dataframe_asset(loai).add_batch_definition_whole_dataframe("ca_lo")
        return self._dinh_nghia[loai]

    def suite(self, loai: str, hop_dong: dict, df: pd.DataFrame, khoang: dict | None):
        co_so = tuple(c for c in cot_so_can_so(hop_dong) if c in df.columns and df[c].notna().any())
        khoa = (loai, tuple(sorted(c for c in hop_dong["columns"] if c in df.columns)), co_so)
        if khoa not in self._suite:
            self._suite[khoa] = self.gx.ExpectationSuite(
                name=f"{loai}_{len(self._suite)}",
                expectations=ky_vong(hop_dong, df.columns, self.nguong_ty_le, khoang, co_so))
        return self._suite[khoa]

    def kiem(self, loai: str, hop_dong: dict, df: pd.DataFrame, khoang: dict | None = None) -> dict:
        """
        Kiểm định một bảng / một lô. Trả về dict (đúng các cột ghi ra CSV): ket_qua (CHAN | CANH_BAO | DAT: có kỳ vọng mức critical
        trượt / chỉ mức warning trượt / đạt), ket_qua_hop_dong (như trên, bỏ kỳ vọng phân phối), truot, giay.
        """
        dau = time.perf_counter()
        suite = self.suite(loai, hop_dong, df, khoang)
        kq = self._batch_definition(loai).get_batch({"dataframe": df}).validate(suite)
        giay = time.perf_counter() - dau
        truot = []
        for r in kq.results:
            if not r.success:
                c = r.expectation_config
                truot.append((c.type, c.kwargs.get("column") or "", str(getattr(c.severity, "value", c.severity))))

        def muc(ds):
            return "CHAN" if any(x[2] == MUC_NANG for x in ds) else "CANH_BAO" if ds else "DAT"

        return {"ket_qua": muc(truot), "ket_qua_hop_dong": muc([x for x in truot if x[0] != PHAN_PHOI]),
                "so_ky_vong": len(kq.results), "truot": "|".join(f"{t}({c})" for t, c, _ in truot), "giay": round(giay, 4)}
