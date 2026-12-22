"""Đọc vi phạm / lô / provenance của một lần chạy và quy về từng lô raw (dùng ở D, E1, E3)."""

import re

BANG_AI = {"patient": "ai_ready_encounters", "vital": "ai_ready_vitals", "lab": "ai_ready_labs"}

GATE1 = {"SCHEMA_COLUMN_RENAMED", "SCHEMA_COLUMN_REMOVED", "SCHEMA_TYPE_CHANGED", "SCHEMA_COLUMN_ADDED",
         "MISSING_REQUIRED_COLUMN", "NO_CONTRACT"}
GATE2 = {"COMPLETENESS", "CONFORMANCE", "PLAUSIBILITY"}
GATE3 = {"DISTRIBUTION_INCONSISTENCY", "LABEL_INTEGRITY", "DUPLICATE_RECORD", "PRIVACY_SENSITIVE_COLUMN",
         "PRIVACY_UNDECLARED_COLUMN", "REIDENTIFICATION_RISK", "MULTIPLE_STAYS"}
# Chỉ báo "tệp này khác lần trước", bản gửi lại nào cũng bị, kể cả bản đúng -> không tính là phát hiện lỗi
KHONG_TINH = {"RAW_BATCH_MODIFIED", "SEMANTIC_MISMATCH", "UNSUBMITTED_RAW_FILE", "UNREGISTERED_DATASET"}
NANG = ("BREAKING", "CRITICAL")
_MAU_RAW = re.compile(r"^raw_([a-z]+)_hospital_(.+)$")
_MAU_G3 = re.compile(r"Lô (hospital_[^\s/]+/[^\s:]+): trung vị '([^']+)'")
_MAU_COT = re.compile(r"^\[Cột: ([^\]]+)\]")
LOAI_STD = {"standardized_patients": "patient", "standardized_labs": "lab", "standardized_vitals": "vital"}


def cong_cua(error_type: str) -> str:
    if error_type in GATE1:
        return "gate1"
    if error_type in GATE2:
        return "gate2"
    if error_type in GATE3:
        return "gate3"
    return {"PIPELINE_OUTPUT_DRIFT": "drift", "PROVENANCE_UNVERIFIED": "provenance"}.get(error_type, "none")


def quy_ve_lo(v: dict) -> tuple[str, str, str] | None:
    """Vi phạm -> (loại bảng raw, 'hospital_X/đợt', cột / biến); không gắn với lô nào -> None."""
    khop = _MAU_RAW.match(v["affected_table"])
    if khop and v["batch"]:
        cot = _MAU_COT.match(v["details"] or "")
        return khop.group(1), v["batch"], cot.group(1) if cot else ""
    if v["affected_table"] in LOAI_STD:
        khop = _MAU_G3.search(v["details"] or "")
        if khop:
            # gcs của standardized_patients đến từ bảng APACHE
            loai = "apache" if khop.group(2) == "gcs" else LOAI_STD[v["affected_table"]]
            return loai, khop.group(1), khop.group(2)
    return None


def vi_pham_theo_lo(vi_pham: list[dict]) -> dict[tuple[str, str], list[dict]]:
    """{(loại, lô): [vi phạm kèm 'cot', 'cong']}, bỏ các loại KHONG_TINH và mức INFO."""
    kq: dict = {}
    for v in vi_pham:
        if v["error_type"] in KHONG_TINH or v["severity"] == "INFO":
            continue
        lo = quy_ve_lo(v)
        if lo:
            kq.setdefault(lo[:2], []).append({**v, "cot": lo[2], "cong": cong_cua(v["error_type"])})
    return kq


def loai_cua(ten_bang: str) -> str:
    return _MAU_RAW.match(ten_bang).group(1)


def lo_bat_thuong(cac_lo: list[dict], theo_lo: dict) -> list[dict]:
    """Mọi lô bị chặn / bỏ qua / cảnh báo của một lần chạy (dùng cho lần THAM CHIẾU sạch)."""
    kq = []
    for b in cac_lo:
        khoa = (loai_cua(b["table_name"]), b["batch"])
        vp = theo_lo.get(khoa, [])
        nang = [v for v in vp if v["severity"] in NANG]
        if b["status"] == "ACCEPTED" and not vp:
            continue
        kq.append({"loai_bang": khoa[0], "lo": khoa[1], "bang": b["table_name"], "so_dong": b["row_count"],
                   "trang_thai_lo": b["status"],
                   "muc": "CHAN" if b["status"] == "BLOCKED" or nang else "BO_QUA" if b["status"] == "SKIPPED" else "CANH_BAO",
                   "vi_pham": " | ".join(sorted({f"{v['error_type']}/{v['severity']}({v['cot']})" for v in vp}))})
    return kq


def dem_lo_sach(cac_lo: list[dict], theo_lo: dict, tiem: set, tu_nhien: set) -> dict:
    """
    Mẫu ÂM của một lần chạy: lô không bị tiêm, không bất thường tự nhiên. Lô bị bỏ qua vì bảng patient CÙNG ĐỢT bị tiêm và bị
    chặn là hậu quả của lượt tiêm (kéo theo): đếm riêng, không tính vào FPR.
    """
    dot_tiem = {lo for _, lo in tiem}
    kq = {"so_lo_sach_da_kiem": 0, "so_lo_sach_bi_chan": 0, "so_lo_sach_bi_canh_bao": 0, "so_lo_bi_keo_theo": 0}
    chi_tiet = []
    for b in cac_lo:
        khoa = (loai_cua(b["table_name"]), b["batch"])
        if khoa in tiem or khoa in tu_nhien:
            continue
        if b["status"] == "SKIPPED" and khoa[1] in dot_tiem:
            kq["so_lo_bi_keo_theo"] += 1
            continue
        kq["so_lo_sach_da_kiem"] += 1
        vp = theo_lo.get(khoa, [])
        if b["status"] != "ACCEPTED" or any(v["severity"] in NANG for v in vp):
            kq["so_lo_sach_bi_chan"] += 1
        elif vp:
            kq["so_lo_sach_bi_canh_bao"] += 1
        else:
            continue
        chi_tiet += [{"loai_bang": khoa[0], "lo": khoa[1], "error_type": v["error_type"], "severity": v["severity"],
                      "cot": v["cot"], "details": v["details"]} for v in vp]
    return {**kq, "_chi_tiet": chi_tiet}


class DemDongLot:
    """Số dòng của một lô raw có mặt ở bảng AI-ready do lần chạy `run_id` ghi, truy qua provenance."""

    def __init__(self, mt, run_id: str):
        self.mt, self.run_id, self._lo = mt, run_id, {}

    def _lo_cua(self, bang_ai: str) -> set:
        from governance_client import provenance

        if bang_ai not in self._lo:
            pb = provenance.get_latest_version(bang_ai)
            self._lo[bang_ai] = ({(b["table_name"], b["batch"]) for b in provenance.source_batches(pb["id"])}
                                 if pb and pb["run_id"] == self.run_id else set())
        return self._lo[bang_ai]

    def dem(self, loai: str, vien: str, dot: str) -> int:
        import lake

        lo = f"hospital_{vien}/{dot}"
        if (f"raw_{loai}_hospital_{vien}", lo) not in self._lo_cua(BANG_AI[loai]):
            return 0
        bang = {"patient": "standardized_patients", "vital": "standardized_vitals", "lab": "standardized_labs"}[loai]
        df = lake.delta_table(lake.join(self.mt.std, bang)).to_pandas(
            partitions=[("source_hospital", "=", str(vien))], columns=["source_batch"])
        return int((df["source_batch"] == lo).sum())
