"""
Lineage (truy vết nguồn gốc dữ liệu): cột nào của bảng nào chảy vào cột nào của bảng nào.

- Trong DB (bảng lineage_edges) chỉ lưu cạnh MỨC CỘT: bang_nguon.cot -> bang_dich.cot, kèm
    + kind  : 'direct' (giá trị cột đích tính từ cột nguồn) | 'indirect' (cột nguồn dùng để lọc / nối / gom nhóm)
    + origin: cạnh từ đâu ra (ORIGIN bên dưới)
- Cạnh giữa các tầng raw -> standardized -> ai_ready được THU TỰ ĐỘNG từ kế hoạch thực thi của Spark bằng
  OpenLineage (governance/openlineage_ingest.py): sửa code biến đổi thì bản đồ đổi theo. Danh sách viết tay
  (record_sample_lineage) chỉ còn là phương án dự phòng khi không có OpenLineage, và dùng trong test.
- Khi tra cứu, ta dựng đồ thị networkx gồm:
    + node cột  "bang.cot"  và cạnh cột -> cột
    + node bảng "bang"      và cạnh bảng -> bảng (suy ra từ cạnh cột)
- Từ đồ thị, tìm mọi bảng phía sau (downstream) và lọc ra bảng tầng AI-ready. Bảng raw của một viện chưa có cạnh
  nào (lần chạy đầu, hoặc mọi lô của viện bị chặn) -> tra theo cạnh của một viện khác cùng loại bảng.

Hàm dùng chung (tài liệu phân công mục 4): record_lineage(nguon, dich, anh_xa_cot)

Chạy thử: python -m governance.lineage
"""

import os
import re
from typing import Iterable, Optional

import networkx as nx

from catalog_access.init_db import DEFAULT_DB_PATH, get_db_connection
from governance.contracts import fill_contract_values

# Đồ thị dựng sẵn theo DB: đường dẫn -> (dấu vết bảng lineage_edges, đồ thị)
_DO_THI_DA_DUNG: dict = {}

# Nguồn gốc của cạnh, theo độ tin cậy tăng dần: cạnh đã có thì chỉ bị ghi đè bởi nguồn tin cậy bằng hoặc hơn
# (vd. cạnh OpenLineage quan sát được không bị lời gọi record_rename_lineage của lần chạy sau hạ xuống 'rename')
ORIGIN = ("manual", "source_registry", "rename", "openlineage")
KIND = ("direct", "indirect")

# Bảng raw của một viện: raw_<loại>_hospital_<mã>
# Mô tả có số viết dạng mẫu {hd:<bảng>:<đường.dẫn>}, điền từ hợp đồng khi ghi (governance/contracts.fill_contract_values)
_CUA_SO_24H = ("{hd:ai_ready_mortality_24h:cohort.window_start_min} <= %s"
               " <= {hd:ai_ready_mortality_24h:cohort.window_end_min}")
_MAU_BANG_RAW = re.compile(r"^(raw_[A-Za-z0-9]+_hospital_)(.+)$")


# ---------------------------------------------------------------------------
# 1. Ghi lineage
# ---------------------------------------------------------------------------

def record_lineage(nguon: str, dich: str, anh_xa_cot: dict[str, str],
                   transformation: str = "direct", db_path: Optional[str] = None, *,
                   kind: str = "direct", origin: str = "manual") -> None:
    """
    Ghi lineage từ bảng `nguon` sang bảng `dich`.
    anh_xa_cot: {cột_nguồn: cột_đích}, ví dụ {"admissionweight": "weight_kg"}.
    Mỗi cặp cột thành 1 dòng trong lineage_edges; cặp đã có thì không ghi lại (không trùng),
    chỉ cập nhật mô tả biến đổi / loại cạnh / nguồn gốc nếu khác - trừ khi cạnh đã có đến từ nguồn tin cậy hơn (ORIGIN).
    kind  : 'direct' | 'indirect' (lọc, nối, gom nhóm) - tham số tùy chọn, lời gọi cũ không đổi.
    origin: 'openlineage' | 'source_registry' | 'rename' | 'manual' (mặc định).
    transformation có số thì viết mẫu {hd:<bảng>:<đường.dẫn>}: điền từ hợp đồng lúc ghi (không gõ số tay).
    """
    if kind not in KIND or origin not in ORIGIN:
        raise ValueError(f"kind phải thuộc {KIND}, origin phải thuộc {ORIGIN}")
    if "{hd:" in transformation:
        transformation = fill_contract_values(transformation)
    conn = get_db_connection(db_path)
    for cot_nguon, cot_dich in anh_xa_cot.items():
        da_co = conn.execute(
            "SELECT id, transformation, kind, origin FROM lineage_edges WHERE source_table = ? AND source_column = ? "
            "AND target_table = ? AND target_column = ?",
            (nguon, cot_nguon, dich, cot_dich),
        ).fetchone()
        if da_co is None:
            conn.execute(
                "INSERT INTO lineage_edges (source_table, source_column, target_table, "
                "target_column, transformation, kind, origin) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (nguon, cot_nguon, dich, cot_dich, transformation, kind, origin),
            )
        elif ((da_co["transformation"], da_co["kind"], da_co["origin"]) != (transformation, kind, origin)
              and ORIGIN.index(origin) >= ORIGIN.index(da_co["origin"] if da_co["origin"] in ORIGIN else "manual")):
            conn.execute("UPDATE lineage_edges SET transformation = ?, kind = ?, origin = ? WHERE id = ?",
                         (transformation, kind, origin, da_co["id"]))
    conn.commit()
    conn.close()


def _ghi_tay(bang_dich: Optional[set], db_path: Optional[str]):
    """Hàm ghi cạnh viết tay (origin='manual'), bỏ qua cạnh không đi vào `bang_dich` (None = mọi bảng)."""
    def ghi(nguon, dich, anh_xa, mo_ta, kind="direct"):
        if bang_dich is None or dich in bang_dich:
            record_lineage(nguon, dich, anh_xa, mo_ta, db_path, kind=kind, origin="manual")
    return ghi


def record_sample_lineage(db_path: Optional[str] = None, cac_vien: Optional[Iterable[str]] = None,
                          bang_dich: Optional[Iterable[str]] = None) -> None:
    """
    Lineage VIẾT TAY của cả dự án: raw (mọi viện) -> standardized -> ai_ready (origin='manual').
    Không nằm trên đường chạy chính nữa: pipeline thu lineage từ Spark bằng OpenLineage (governance/openlineage_ingest.py)
    và chỉ gọi hàm này làm phương án dự phòng (OpenLineage tắt / không có sự kiện); test dùng trực tiếp.
    cac_vien: mã các bệnh viện (mặc định 3 viện mẫu A, B, C của dữ liệu giả).
    bang_dich: chỉ ghi cạnh đi vào các bảng này (None = mọi bảng).
    """
    ghi = _ghi_tay(set(bang_dich) if bang_dich is not None else None, db_path)
    for vien in (cac_vien if cac_vien is not None else "ABC"):
        bn = f"raw_patient_hospital_{vien}"
        ghi(bn, "standardized_patients", {"patientunitstayid": "patient_id"}, "đổi tên cột")
        ghi(bn, "standardized_patients", {"age": "age"}, "'> 89' -> 90, chuyển sang số nguyên")
        ghi(bn, "standardized_patients", {"gender": "gender"}, "Male/Female -> M/F/U")
        ghi(bn, "standardized_patients", {"admissionweight": "weight_kg"},
            "ép số thực; ngoài khoảng hợp lý của hợp đồng -> để trống")
        ghi(bn, "standardized_patients", {"unitdischargestatus": "unitdischargestatus"}, "direct")
        ghi(bn, "standardized_patients", {"uniquepid": "person_id"},
            "mã người, chỉ dùng cho kiểm tra AI-ready (gate3), không lên tầng AI-ready")

        lab = f"raw_lab_hospital_{vien}"
        ghi(lab, "standardized_labs", {"patientunitstayid": "patient_id", "labname": "lab_name"}, "đổi tên cột")
        ghi(lab, "standardized_labs", {"labresult": "lab_value"}, "đổi tên cột, ép số thực")

        ghi(f"raw_vital_hospital_{vien}", "standardized_patients", {"heartrate": "heartrate_mean"},
            "ngoài khoảng hợp lý -> để trống, rồi trung bình theo bệnh nhân")

        # source_hospital / source_batch KHÔNG lấy từ cột hospitalid mà từ đường dẫn file gửi lên
        # (cột _file = _metadata.file_path của Spark, xem pipeline/standardize.py: _nguon)
        for bang_raw, bang_std in ((bn, "standardized_patients"), (lab, "standardized_labs")):
            ghi(bang_raw, bang_std, {"_file": "source_hospital"}, "mã viện lấy từ đường dẫn file: hospital_<mã>/<đợt>/...")
            ghi(bang_raw, bang_std, {"_file": "source_batch"}, "đợt gửi lấy từ đường dẫn file: hospital_<mã>/<đợt>")

    ai = "ai_ready_icu_mortality"
    ghi("standardized_patients", ai, {"patient_id": "patient_hash"}, "giả danh hóa HMAC-SHA256 (khóa bí mật)")
    ghi("standardized_patients", ai, {"person_id": "person_hash"}, "giả danh hóa HMAC-SHA256 mã người (khóa bí mật)")
    ghi("standardized_patients", ai, {"age": "age", "gender": "gender", "weight_kg": "weight_kg",
                                      "heartrate_mean": "heartrate_mean"}, "chọn biến đầu vào AI")
    ghi("standardized_patients", ai, {"unitdischargestatus": "icu_mortality"}, "Expired -> 1, Alive -> 0")

    # Đặc trưng xét nghiệm: AI-ready được ghép từ HAI bảng standardized (patients + labs)
    for cot_ai, mo_ta in (("creatinine_max", "lấy max theo bệnh nhân, lab_name = creatinine"),
                          ("glucose_mean", "lấy trung bình theo bệnh nhân, lab_name = glucose")):
        ghi("standardized_labs", ai, {"lab_value": cot_ai}, mo_ta)
        ghi("standardized_labs", ai, {"lab_name": cot_ai}, "lọc theo loại xét nghiệm", "indirect")
        ghi("standardized_labs", ai, {"patient_id": cot_ai}, "ghép theo bệnh nhân", "indirect")

    record_mortality_24h_lineage(db_path, cac_vien, bang_dich)


def record_mortality_24h_lineage(db_path: Optional[str] = None, cac_vien: Optional[Iterable[str]] = None,
                                 bang_dich: Optional[Iterable[str]] = None) -> None:
    """
    Lineage VIẾT TAY của bảng ai_ready_mortality_24h (mô hình XGBoost của nhóm AI, 23 đặc trưng 24 giờ đầu):
    raw (patient, vital, lab, apache) -> standardized (patients, vitals, labs) -> ai_ready_mortality_24h.
    Phương án dự phòng như record_sample_lineage (origin='manual').
    """
    ghi = _ghi_tay(set(bang_dich) if bang_dich is not None else None, db_path)
    for vien in (cac_vien if cac_vien is not None else "ABC"):
        bn = f"raw_patient_hospital_{vien}"
        ghi(bn, "standardized_patients", {"admissionheight": "height_cm"}, "ép số thực; ngoài [{hd:standardized_patients:height_cm.min}, {hd:standardized_patients:height_cm.max}] cm -> để trống")
        ghi(bn, "standardized_patients", {"unitdischargeoffset": "icu_los_min"}, "đổi tên, ép số nguyên")
        ghi(bn, "standardized_patients", {"hospitaldischargestatus": "hospitaldischargestatus"}, "direct")

        apache = f"raw_apache_hospital_{vien}"
        for cot in ("eyes", "motor", "verbal"):
            ghi(apache, "standardized_patients", {cot: "gcs"},
                "eyes + motor + verbal (-1 -> trống); ngoài [{hd:standardized_patients:gcs.min}, {hd:standardized_patients:gcs.max}] -> trống")
        ghi(apache, "standardized_patients", {"gcs": "gcs"}, "nguồn chỉ ghi tổng điểm; ngoài [{hd:standardized_patients:gcs.min}, {hd:standardized_patients:gcs.max}] -> trống")

        vital = f"raw_vital_hospital_{vien}"
        ghi(vital, "standardized_vitals", {"patientunitstayid": "patient_id", "observationoffset": "observation_offset"},
            "đổi tên cột")
        ghi(vital, "standardized_vitals", {"heartrate": "heartrate"}, "ngoài khoảng của hợp đồng raw_vital -> để trống")
        for cot, mo_ta in (("systemicmean", "< {hd:standardized_vitals:systemicmean.min} -> để trống"), ("sao2", "ngoài [{hd:standardized_vitals:sao2.min}, {hd:standardized_vitals:sao2.max}] -> để trống"),
                           ("respiration", "< {hd:standardized_vitals:respiration.min} -> để trống"),
                           ("temperature", "> {hd:standardized_vitals:transform_rules.temperature_fahrenheit_above} coi là °F, đổi sang °C; ngoài [{hd:standardized_vitals:temperature.min}, {hd:standardized_vitals:temperature.max}] -> để trống")):
            ghi(vital, "standardized_vitals", {cot: cot}, mo_ta)
        ghi(vital, "standardized_vitals", {"_file": "source_hospital"},
            "mã viện lấy từ đường dẫn file: hospital_<mã>/<đợt>/...")
        ghi(vital, "standardized_vitals", {"_file": "source_batch"}, "đợt gửi lấy từ đường dẫn file: hospital_<mã>/<đợt>")

        ghi(f"raw_lab_hospital_{vien}", "standardized_labs", {"labresultoffset": "lab_offset"}, "đổi tên, ép số nguyên")

    ai = "ai_ready_mortality_24h"
    p = "standardized_patients"
    ghi(p, ai, {"patient_id": "patient_hash"}, "giả danh hóa HMAC-SHA256 (khóa bí mật)")
    ghi(p, ai, {"person_id": "person_hash"}, "giả danh hóa HMAC-SHA256 mã người (khóa bí mật)")
    ghi(p, ai, {"source_hospital": "source_system"}, "tra hệ thống nguồn trong sources/*.yaml")
    ghi(p, ai, {"age": "age"}, "cohort: tuổi >= {hd:ai_ready_mortality_24h:cohort.min_age}")
    ghi(p, ai, {"icu_los_min": "mortality"},
        "cohort: nằm ICU >= {hd:ai_ready_mortality_24h:cohort.min_icu_los_min} phút (trống: nguồn không ghi)", "indirect")
    ghi(p, ai, {"gender": "male_sex"}, "M -> 1, F -> 0, còn lại -> trống")
    ghi(p, ai, {"weight_kg": "bmi", "height_cm": "bmi"},
        "cân nặng [{hd:ai_ready_mortality_24h:feature_rules.bmi_weight_kg_min}, "
        "{hd:ai_ready_mortality_24h:feature_rules.bmi_weight_kg_max}] kg / (chiều cao m)^2; "
        "ngoài [{hd:ai_ready_mortality_24h:bmi.min}, {hd:ai_ready_mortality_24h:bmi.max}] -> trống")
    ghi(p, ai, {"gcs": "gcs"}, "direct")
    ghi(p, ai, {"hospitaldischargestatus": "mortality"}, "Expired -> 1, Alive -> 0")

    for cot_std, cac_cot_ai in (("heartrate", ("heartrate_mean", "heartrate_min", "heartrate_max")),
                                ("systemicmean", ("systemicmean_max",)), ("sao2", ("sao2_mean", "sao2_min")),
                                ("respiration", ("respiration_mean", "respiration_max")),
                                ("temperature", ("temperature_mean",))):
        for cot_ai in cac_cot_ai:
            ghi("standardized_vitals", ai, {cot_std: cot_ai},
                f"{cot_ai.rsplit('_', 1)[1]} theo bệnh nhân, " + _CUA_SO_24H % "observation_offset")

    for cot_ai in COT_XET_NGHIEM_24H:
        ten, ham = cot_ai.rsplit("_", 1)
        ghi("standardized_labs", ai, {"lab_value": cot_ai},
            f"{ham} theo bệnh nhân, lab_name ~ {ten}, " + _CUA_SO_24H % "lab_offset")
        ghi("standardized_labs", ai, {"lab_name": cot_ai}, "chuẩn hóa tên xét nghiệm rồi lọc", "indirect")


# Đặc trưng xét nghiệm của ai_ready_mortality_24h (pipeline/build_ai_ready.py dùng cùng danh sách)
COT_XET_NGHIEM_24H = ("creatinine_max", "bun_mean", "lactate_mean", "lactate_max", "wbc_mean", "hemoglobin_mean",
                      "platelets_mean", "bilirubin_mean", "glucose_mean", "glucose_max")


def record_rename_lineage(table: str, cot_moi: str, cot_chuan: str, ghi_chu: str,
                          db_path: Optional[str] = None) -> None:
    """
    Đổi tên cột đã duyệt (cột `cot_moi` bệnh viện gửi = cột `cot_chuan` của hợp đồng): chép mọi cạnh đi ra từ
    `table.cot_chuan` thành cạnh đi ra từ `table.cot_moi` (origin='rename'), để tra tác động / truy nguồn theo tên
    cột mới. Bảng của viện chưa có cạnh nào (lần chạy đầu) -> chép từ cạnh của một viện cùng loại bảng.
    """
    canh_ra = [c for c in get_lineage_edges(db_path) if c["source_table"] == table]
    nguon = table
    if not canh_ra:
        nguon = _bang_mau(build_graph(db_path), table) or table
        canh_ra = [c for c in get_lineage_edges(db_path) if c["source_table"] == nguon]
    for canh in canh_ra:
        if canh["source_column"] == cot_chuan:
            record_lineage(table, canh["target_table"], {cot_moi: canh["target_column"]},
                           f"{ghi_chu} ({cot_moi} = {cot_chuan}); {canh['transformation']}", db_path,
                           kind=canh["kind"], origin="rename")


# ---------------------------------------------------------------------------
# 2. Dựng đồ thị
# ---------------------------------------------------------------------------

def get_lineage_edges(db_path: Optional[str] = None, target_table: Optional[str] = None,
                      origin: Optional[str] = None) -> list[dict]:
    """Đọc cạnh lineage trong DB (lọc theo bảng đích / nguồn gốc nếu truyền)."""
    cau_lenh, tham_so = ("SELECT source_table, source_column, target_table, target_column, transformation, kind, origin "
                         "FROM lineage_edges WHERE 1 = 1"), []
    if target_table is not None:
        cau_lenh += " AND target_table = ?"
        tham_so.append(target_table)
    if origin is not None:
        cau_lenh += " AND origin = ?"
        tham_so.append(origin)
    conn = get_db_connection(db_path)
    dong = conn.execute(cau_lenh + " ORDER BY id", tham_so).fetchall()
    conn.close()
    return [dict(d) for d in dong]


def build_graph(db_path: Optional[str] = None) -> nx.DiGraph:
    """
    Đồ thị có hướng gồm node cột "bang.cot" (kind='column') và node bảng "bang" (kind='table').
    Cạnh cột -> cột mang thuộc tính transformation, edge_kind ('direct' | 'indirect'), origin.
    Đồ thị được giữ lại và chỉ dựng lại khi bảng lineage_edges thay đổi (mỗi vi phạm đều tra đồ thị,
    với 186 viện có hàng chục nghìn cạnh mức cột khi tính cả cạnh gián tiếp).
    """
    duong_dan = os.path.abspath(db_path or DEFAULT_DB_PATH)
    conn = get_db_connection(db_path)
    dau_vet = tuple(conn.execute(
        "SELECT COUNT(*), COALESCE(MAX(id), 0), COALESCE(SUM(CASE kind WHEN 'direct' THEN id ELSE 0 END), 0) "
        "FROM lineage_edges").fetchone())
    conn.close()
    da_dung = _DO_THI_DA_DUNG.get(duong_dan)
    if da_dung and da_dung[0] == dau_vet:
        return da_dung[1]

    do_thi = nx.DiGraph()
    for canh in get_lineage_edges(db_path):
        nguon = f"{canh['source_table']}.{canh['source_column']}"
        dich = f"{canh['target_table']}.{canh['target_column']}"
        do_thi.add_node(nguon, kind="column", table=canh["source_table"], column=canh["source_column"])
        do_thi.add_node(dich, kind="column", table=canh["target_table"], column=canh["target_column"])
        do_thi.add_edge(nguon, dich, transformation=canh["transformation"], edge_kind=canh["kind"],
                        origin=canh["origin"])

        do_thi.add_node(canh["source_table"], kind="table", table=canh["source_table"])
        do_thi.add_node(canh["target_table"], kind="table", table=canh["target_table"])
        do_thi.add_edge(canh["source_table"], canh["target_table"])
    _DO_THI_DA_DUNG[duong_dan] = (dau_vet, do_thi)
    return do_thi


# ---------------------------------------------------------------------------
# 3. Tra cứu tác động
# ---------------------------------------------------------------------------

def _bang_mau(do_thi: nx.DiGraph, table: str) -> Optional[str]:
    """
    raw_<loại>_hospital_X chưa có cạnh đi ra -> một bảng raw_<loại>_hospital_* khác đã có (chọn cố định theo tên).
    Cổng gate1 / gate2 chạy TRƯỚC khi ghi bảng, nên lô đầu tiên của một viện mới (hoặc viện có mọi lô bị chặn) chưa
    có cạnh tự động nào: dùng cạnh của viện khác cùng loại bảng - mọi viện đi qua cùng một code chuẩn hóa.
    """
    khop = _MAU_BANG_RAW.match(table)
    if not khop:
        return None
    return min((n for n, d in do_thi.nodes(data=True)
                if d.get("kind") == "table" and n != table and n.startswith(khop.group(1))
                and _MAU_BANG_RAW.match(n) and do_thi.out_degree(n) > 0), default=None)


def _node_bat_dau(do_thi: nx.DiGraph, table: str, column: Optional[str]) -> tuple[Optional[str], str]:
    """
    Chọn node để bắt đầu tìm, trả về (node, bảng thật sự dùng để tra):
    node cột nếu cột có trong lineage, không thì node bảng (cột chưa có lineage -> tra theo bảng cho chắc: chưa biết
    thì coi như có ảnh hưởng). Bảng raw chưa có cạnh đi ra -> tra theo bảng mẫu cùng loại (_bang_mau).
    """
    bang = table
    if not (table in do_thi and do_thi.out_degree(table) > 0):
        bang = _bang_mau(do_thi, table) or table
    if column and f"{bang}.{column}" in do_thi:
        return f"{bang}.{column}", bang
    if bang in do_thi:
        return bang, bang
    return None, bang


def get_downstream_tables(table: str, column: Optional[str] = None,
                          db_path: Optional[str] = None) -> list[str]:
    """Mọi bảng nằm phía sau `table` (hoặc phía sau cột `table.column`) trong lineage."""
    do_thi = build_graph(db_path)
    bat_dau, bang = _node_bat_dau(do_thi, table, column)
    if bat_dau is None:
        return []
    ket_qua = {do_thi.nodes[n]["table"] for n in nx.descendants(do_thi, bat_dau)}
    ket_qua -= {table, bang}
    return sorted(ket_qua)


def get_table_tier(table: str, db_path: Optional[str] = None) -> str:
    """Tầng của bảng: tra bảng datasets trước; chưa đăng ký thì đoán theo tiền tố tên bảng."""
    conn = get_db_connection(db_path)
    dong = conn.execute("SELECT tier FROM datasets WHERE name = ?", (table,)).fetchone()
    conn.close()
    if dong:
        return dong["tier"]
    if table.startswith("ai_ready_"):
        return "ai_ready"
    if table.startswith("standardized_"):
        return "standardized"
    return "raw"


def get_affected_ai_tables(table: str, column: Optional[str] = None,
                           db_path: Optional[str] = None) -> list[str]:
    """
    Các bảng tầng AI-ready bị ảnh hưởng khi `table` (hoặc cột `table.column`) có vấn đề - theo cả cạnh trực tiếp
    và gián tiếp (cột dùng để lọc / nối hỏng cũng làm hỏng bảng phía sau).
    Nếu bản thân `table` là bảng AI-ready thì nó cũng nằm trong danh sách.
    """
    ung_vien = get_downstream_tables(table, column, db_path)
    if get_table_tier(table, db_path) == "ai_ready":
        ung_vien.append(table)
    return sorted({b for b in ung_vien if get_table_tier(b, db_path) == "ai_ready"})


def get_impact_paths(table: str, column: Optional[str] = None,
                     db_path: Optional[str] = None) -> list[str]:
    """
    Các đường đi từ cột/bảng lỗi tới bảng AI-ready, dạng chuỗi dễ đọc, ví dụ:
    raw_patient_hospital_B.admissionweight -> standardized_patients.weight_kg -> ai_ready_icu_mortality.weight_kg
    (bảng chưa có cạnh, tra theo bảng mẫu cùng loại: đường đi vẫn ghi tên bảng thật).
    """
    do_thi = build_graph(db_path)
    bat_dau, bang = _node_bat_dau(do_thi, table, column)
    if bat_dau is None:
        return []
    loai = do_thi.nodes[bat_dau]["kind"]
    tang: dict = {}
    duong_di = []
    for dich in nx.descendants(do_thi, bat_dau):
        if do_thi.nodes[dich]["kind"] != loai:
            continue
        bang_dich = do_thi.nodes[dich]["table"]
        if bang_dich not in tang:
            tang[bang_dich] = get_table_tier(bang_dich, db_path)
        if tang[bang_dich] != "ai_ready":
            continue
        for path in nx.all_simple_paths(do_thi, bat_dau, dich):
            if bang != table:
                path = [table + n[len(bang):] if n == bang or n.startswith(bang + ".") else n for n in path]
            duong_di.append(" -> ".join(path))
    return sorted(duong_di)


if __name__ == "__main__":
    import os
    import tempfile

    from catalog_access.init_db import init_database

    db = os.path.join(tempfile.mkdtemp(), "thu_lineage.db")
    init_database(db, seed_sample_data=False)
    record_sample_lineage(db)

    g = build_graph(db)
    print(f"Đồ thị lineage: {g.number_of_nodes()} node, {g.number_of_edges()} cạnh")
    print("Phía sau raw_patient_hospital_B:", get_downstream_tables("raw_patient_hospital_B", db_path=db))
    print("Bảng AI bị ảnh hưởng nếu B.admissionweight lỗi:",
          get_affected_ai_tables("raw_patient_hospital_B", "admissionweight", db))
    for p in get_impact_paths("raw_patient_hospital_B", "admissionweight", db):
        print("  ", p)
