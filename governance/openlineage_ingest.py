"""
Thu lineage MỨC CỘT giữa các tầng raw -> standardized -> ai_ready TỰ ĐỘNG từ kế hoạch thực thi của Spark (OpenLineage).

Trước đây cạnh giữa các tầng được viết tay (governance/lineage.py: record_sample_lineage): sửa code biến đổi ở
pipeline/standardize.py, pipeline/build_ai_ready.py thì bản đồ không đổi theo và không có gì cảnh báo. Giờ:

  1. pipeline/spark_session.py gắn listener OpenLineage vào Spark (file transport: mỗi sự kiện một dòng JSON trong
     .lineage/_nhan/<phiên Spark>/su_kien, không cần máy chủ OpenLineage).
  2. Ngay sau mỗi lần ghi một bảng Delta, pipeline gọi thu_lineage(...): chờ (có giới hạn thời gian) sự kiện COMPLETE
     của đúng lệnh ghi đó - listener gửi sự kiện bất đồng bộ trên luồng của Spark, nên có thể đến sau khi save() xong.
  3. Facet columnLineage của sự kiện -> cạnh mức cột: mỗi (bảng nguồn, cột nguồn) trong inputFields của một cột đích là
     một cạnh, ghi qua record_lineage (origin='openlineage'). DIRECT -> kind 'direct'; chỉ có INDIRECT (lọc, nối,
     gom nhóm, rẽ nhánh) -> kind 'indirect'. Dataset (đường dẫn file:// hoặc s3a://) -> tên bảng trong catalog:
       .../hospital_<mã>/<đợt>/<loại>.csv  -> raw_<loại>_hospital_<mã>   (vitalPeriodic -> vital, apacheApsVar -> apache)
       .../hospital_<mã>/<đợt>             -> (OpenLineage gộp theo thư mục) loại file nào trong thư mục có cột đó
       đường dẫn bảng Delta                -> tên bảng theo datasets.file_path của catalog
     Cột metadata _metadata (_metadata.file_path, Spark đọc đường dẫn file) -> cột '_file' như cạnh viết tay cũ.
     Cột bệnh viện gửi dưới tên mới đã được duyệt (schema_approvals, vd. weight = admissionweight) -> ghi theo TÊN
     HỢP ĐỒNG: mỗi cột nguồn chỉ có một cạnh, đổi tên ghi ở provenance của lô (batch_ingestions.mapping).
  4. THAY THẾ, không cộng dồn: xóa cạnh origin in ('openlineage', 'manual') đi vào bảng đó rồi ghi tập cạnh mới.
     Bảng standardized chỉ ghi lại các viện có thay đổi (pipeline/standardize.py) -> chỉ thay cạnh của các viện đó.
     Tập cạnh tự động khác lần trước -> ghi audit + vi phạm INFO LINEAGE_CHANGED liệt kê cạnh thêm / bớt
     (đổi công thức thì bản đồ đổi theo, và người vận hành thấy).
  5. Lưới an toàn: cột thật của bảng không có cạnh nào đi vào -> WARNING LINEAGE_INCOMPLETE; cạnh trỏ tới cột không
     còn tồn tại -> WARNING LINEAGE_STALE.
  6. Không có OpenLineage (OPENLINEAGE_ENABLED=0, không tải được jar, hết giờ chờ sự kiện, sự kiện hỏng) -> dùng danh
     sách viết tay cho bảng đó, in cảnh báo và ghi WARNING LINEAGE_FALLBACK. Pipeline không bao giờ dừng vì lineage.

Sự kiện nhận qua API được lưu ở bảng openlineage_events (kèm bảng / lần chạy đã dùng nó: truy vết cạnh nào đến từ
sự kiện nào). Phần chờ / đọc sự kiện bên pipeline nằm ở governance_client/openlineage.py.
"""

import json
import os
import re
import sys
from collections import defaultdict
from dataclasses import dataclass
from typing import Callable, Iterable, Optional

import yaml

import lake
from catalog_access import get_audit_context, log_event
from catalog_access.data_access import from_catalog_path
from catalog_access.init_db import get_db_connection, now_str
from governance.lineage import get_lineage_edges, record_lineage, record_sample_lineage
# Đọc / chờ sự kiện ở phía pipeline (governance_client); các hàm đặt khóa dataset dùng chung hai phía
from governance_client.openlineage import (_cho_toi_da, _khoa_dataset, _khoa_duong_dan, cho_su_kien,  # noqa: F401
                                           doc_su_kien, ly_do_tat, su_kien_cua_bang, tep_su_kien, vi_tri)

ACTOR = "pipeline_service"
TEP_MO_TA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "lineage_descriptions.yaml")

# Tên file gửi lên -> loại bảng raw (giống pipeline/ingest_raw.FILE_THEO_LOAI, viết lại để governance không phụ thuộc
# pipeline)
LOAI_THEO_FILE = {"patient": "patient", "lab": "lab", "vitalPeriodic": "vital", "apacheApsVar": "apache"}
_MAU_FILE_RAW = re.compile(r"hospital_([^/]+)/([^/]+)/([^/]+)\.csv$")
_MAU_THU_MUC_RAW = re.compile(r"hospital_([^/]+)/([^/]+?)/?$")
_MAU_BANG_TANG = re.compile(r"^(standardized|ai_ready)_[A-Za-z0-9_]+$")
_MAU_BANG_RAW = re.compile(r"^raw_([A-Za-z0-9]+)_hospital_(.+)$")
# Cột metadata của nguồn file trong Spark (đường dẫn file đang đọc) -> cột '_file' của lineage
COT_METADATA = {"_metadata", "_metadata.file_path", "file_path", "_file"}


@dataclass(frozen=True)
class Canh:
    """Một cạnh mức cột đi vào bảng đích."""
    nguon: str
    cot_nguon: str
    cot_dich: str
    kind: str
    mo_ta: str

    @property
    def khoa(self) -> tuple:
        """Khóa so sánh giữa hai lần chạy (mô tả là chữ cho người đọc, không tính)."""
        return self.nguon, self.cot_nguon, self.cot_dich, self.kind


# ---------------------------------------------------------------------------
# 1. Trạng thái OpenLineage và đọc sự kiện
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# 1. Nhận và tìm sự kiện (POST /api/v1/lineage)
# ---------------------------------------------------------------------------

def receive_event(su_kien: dict, db_path: Optional[str] = None) -> dict:
    """Lưu một sự kiện OpenLineage (Spark gửi qua HTTP, hoặc pipeline chuyển tiếp từ tệp). Trả về {"id": ...}."""
    dau_ra = [_khoa_dataset(o.get("namespace", ""), o.get("name", "")) for o in su_kien.get("outputs") or []]
    conn = get_db_connection(db_path)
    try:
        ma = conn.execute(
            "INSERT INTO openlineage_events (event_type, event_time, job_name, ol_run_id, outputs, payload, "
            "received_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (str(su_kien.get("eventType") or ""), str(su_kien.get("eventTime") or ""),
             str((su_kien.get("job") or {}).get("name") or ""), str((su_kien.get("run") or {}).get("runId") or ""),
             "\n".join(dau_ra), json.dumps(su_kien, ensure_ascii=False), now_str())).lastrowid
        conn.commit()
    finally:
        conn.close()
    return {"id": ma}


def latest_event_id(db_path: Optional[str] = None) -> int:
    conn = get_db_connection(db_path)
    try:
        return int(conn.execute("SELECT COALESCE(MAX(id), 0) FROM openlineage_events").fetchone()[0])
    finally:
        conn.close()


def find_event(duong_dan: str, sau_id: int = 0, db_path: Optional[str] = None) -> Optional[dict]:
    """Sự kiện COMPLETE cuối cùng (id > sau_id) có output là bảng ở `duong_dan` kèm facet columnLineage (thêm '_id')."""
    khoa = _khoa_duong_dan(duong_dan)
    conn = get_db_connection(db_path)
    try:
        dong = conn.execute("SELECT id, outputs, payload FROM openlineage_events WHERE id > ? AND event_type = 'COMPLETE' "
                            "ORDER BY id", (int(sau_id),)).fetchall()
    finally:
        conn.close()
    tim_thay = None
    for d in dong:
        if khoa in (d["outputs"] or "").split("\n"):
            su_kien = json.loads(d["payload"])
            if su_kien_cua_bang([su_kien], duong_dan) is not None:
                tim_thay = {**su_kien, "_id": d["id"]}
    return tim_thay


def _doc_su_kien_da_luu(ma: int, db_path: Optional[str]) -> Optional[dict]:
    conn = get_db_connection(db_path)
    try:
        dong = conn.execute("SELECT payload FROM openlineage_events WHERE id = ?", (int(ma),)).fetchone()
    finally:
        conn.close()
    return json.loads(dong["payload"]) if dong else None


# ---------------------------------------------------------------------------
# 2. Sự kiện -> cạnh mức cột
# ---------------------------------------------------------------------------

def _doc_tieu_de(duong_dan: str) -> tuple:
    import csv

    try:
        with lake.open(duong_dan, "r", newline="", encoding="utf-8") as f:
            return tuple(c.strip() for c in next(csv.reader(f), []))
    except (OSError, StopIteration, UnicodeDecodeError):
        return ()


class AnhXaDataset:
    """
    Dataset của OpenLineage (namespace + name) và tên trường -> [(bảng trong catalog, cột)].
    Dựng một lần cho mỗi sự kiện: chỉ mục đường dẫn -> tên bảng từ datasets.file_path, và tiêu đề các file raw đã đọc
    (cho trường hợp OpenLineage đặt tên input theo thư mục đợt gửi thay vì từng file).
    """

    def __init__(self, db_path: Optional[str] = None, doc_tieu_de: Callable[[str], tuple] = _doc_tieu_de):
        self._doc_tieu_de = doc_tieu_de
        self._tieu_de: dict = {}
        self.chi_muc: dict[str, str] = {}
        # Đổi tên đã duyệt: (bảng raw, tên bệnh viện gửi) -> tên theo hợp đồng
        self.doi_ten: dict[tuple[str, str], str] = {}
        conn = get_db_connection(db_path)
        try:
            for dong in conn.execute("SELECT name, file_path FROM datasets WHERE tier != 'raw' AND file_path != ''"):
                if "*" not in dong["file_path"]:
                    self.chi_muc[_khoa_duong_dan(from_catalog_path(dong["file_path"]))] = dong["name"]
            for dong in conn.execute("SELECT table_name, source_column, target_column FROM schema_approvals"):
                self.doi_ten[(dong["table_name"], dong["source_column"])] = dong["target_column"]
        finally:
            conn.close()

    @staticmethod
    def _cot(truong: str, tieu_de: Optional[tuple] = None) -> str:
        """Tên trường của OpenLineage -> cột lineage: cột metadata đường dẫn file -> '_file'."""
        if truong in COT_METADATA and not (tieu_de and truong in tieu_de):
            return "_file"
        return truong

    def _cot_raw(self, bang: str, truong: str) -> str:
        """Cột của bảng raw theo tên hợp đồng: tên mới đã duyệt đổi về tên chuẩn."""
        cot = self._cot(truong)
        return self.doi_ten.get((bang, cot), cot)

    def bang_raw_cua_file(self, duong_dan: str) -> Optional[str]:
        khop = _MAU_FILE_RAW.search(duong_dan)
        if not khop or khop.group(3) not in LOAI_THEO_FILE:
            return None
        return f"raw_{LOAI_THEO_FILE[khop.group(3)]}_hospital_{khop.group(1)}"

    def __call__(self, namespace: str, name: str, truong: str) -> list[tuple[str, str]]:
        khoa = _khoa_dataset(namespace, name)
        bang = self.bang_raw_cua_file(khoa)
        if bang:
            return [(bang, self._cot_raw(bang, truong))]
        khop = _MAU_THU_MUC_RAW.search(khoa)
        if khop:
            # Input đặt tên theo THƯ MỤC đợt gửi: loại file nào trong thư mục có cột này. Cột có ở nhiều loại file
            # (vd. patientunitstayid) -> cạnh từ mọi loại đó: thừa còn hơn thiếu khi tra tác động.
            if khoa not in self._tieu_de:
                self._tieu_de[khoa] = {}
                for ten_file in (lake.listdir(khoa) if lake.isdir(khoa) else []):
                    goc = ten_file.rsplit(".", 1)[0]
                    if ten_file.endswith(".csv") and goc in LOAI_THEO_FILE:
                        self._tieu_de[khoa][LOAI_THEO_FILE[goc]] = self._doc_tieu_de(lake.join(khoa, ten_file))
            ung_vien = self._tieu_de[khoa]
            vien = khop.group(1)
            if truong in COT_METADATA:
                return [(f"raw_{loai}_hospital_{vien}", "_file") for loai in sorted(ung_vien)]
            return [(f"raw_{loai}_hospital_{vien}", self._cot_raw(f"raw_{loai}_hospital_{vien}", truong))
                    for loai, td in sorted(ung_vien.items()) if truong in td]
        if khoa in self.chi_muc:
            return [(self.chi_muc[khoa], self._cot(truong))]
        ten = khoa.rstrip("/").rsplit("/", 1)[-1]
        if _MAU_BANG_TANG.match(ten):
            return [(ten, self._cot(truong))]
        return []


def doc_mo_ta(tep: str = TEP_MO_TA) -> dict:
    """Từ điển mô tả phép biến đổi (governance/lineage_descriptions.yaml); thiếu tệp -> rỗng."""
    try:
        with open(tep, encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    except OSError:
        return {}


def _mo_ta(bang_dich: str, cot_dich: str, cot_nguon: str, bien_doi: list[dict], tu_dien: dict) -> tuple[str, str]:
    """(kind, mô tả) của một cạnh từ các phép biến đổi OpenLineage ghi cho cặp cột đó."""
    loai = sorted({(b.get("type") or "DIRECT").upper() for b in bien_doi}) or ["DIRECT"]
    kind = "direct" if "DIRECT" in loai else "indirect"
    mo_ta = next((b["description"] for b in bien_doi if b.get("description")), "")
    if not mo_ta and kind == "direct":
        muc = tu_dien.get(f"{bang_dich}.{cot_dich}")
        if isinstance(muc, str):
            mo_ta = muc
        elif isinstance(muc, dict):
            mo_ta = muc.get(cot_nguon) or muc.get("*") or ""
    if not mo_ta:
        cac_phep = sorted({f"{(b.get('type') or 'DIRECT').upper()}/{(b.get('subtype') or '?').upper()}"
                           for b in bien_doi}) or ["DIRECT/?"]
        mo_ta = "tự động (OpenLineage): " + ", ".join(cac_phep)
        if any(b.get("masking") for b in bien_doi):
            mo_ta += " (che giấu)"
    return kind, mo_ta


def canh_tu_su_kien(su_kien: dict, duong_dan: str, bang_dich: str,
                    anh_xa: Callable[[str, str, str], list[tuple[str, str]]],
                    tu_dien: Optional[dict] = None) -> tuple[list[Canh], list[str]]:
    """
    Facet columnLineage của output `duong_dan` trong `su_kien` -> (cạnh đi vào `bang_dich`, dataset không ánh xạ được).
    Mỗi inputField là một cạnh; nhiều phép biến đổi trên cùng cặp cột gộp làm một (có DIRECT -> kind 'direct').
    """
    tu_dien = doc_mo_ta() if tu_dien is None else tu_dien
    khoa = _khoa_duong_dan(duong_dan)
    dau_ra = next((o for o in su_kien.get("outputs") or []
                   if _khoa_dataset(o.get("namespace", ""), o.get("name", "")) == khoa), None)
    truong = (((dau_ra or {}).get("facets") or {}).get("columnLineage") or {}).get("fields") or {}
    gop: dict = defaultdict(list)
    khong_ro = set()
    for cot_dich, thong_tin in truong.items():
        for vao in thong_tin.get("inputFields") or []:
            cac_bang = anh_xa(vao.get("namespace", ""), vao.get("name", ""), vao.get("field", ""))
            if not cac_bang:
                khong_ro.add(f"{vao.get('namespace')}:{vao.get('name')}")
                continue
            for bang_nguon, cot_nguon in cac_bang:
                gop[(bang_nguon, cot_nguon, cot_dich)].extend(vao.get("transformations") or [{}])
    canh = []
    for (bang_nguon, cot_nguon, cot_dich), bien_doi in gop.items():
        kind, mo_ta = _mo_ta(bang_dich, cot_dich, cot_nguon, bien_doi, tu_dien)
        canh.append(Canh(bang_nguon, cot_nguon, cot_dich, kind, mo_ta))
    return sorted(canh, key=lambda c: c.khoa), sorted(khong_ro)


# ---------------------------------------------------------------------------
# 3. Thay thế cạnh, báo thay đổi
# ---------------------------------------------------------------------------

def gop_vien(bang: str) -> str:
    """raw_patient_hospital_146 -> raw_patient_hospital_* (so công thức, không so danh sách viện)."""
    khop = _MAU_BANG_RAW.match(bang)
    return f"raw_{khop.group(1)}_hospital_*" if khop else bang


def _vien(bang: str) -> Optional[str]:
    khop = _MAU_BANG_RAW.match(bang)
    return khop.group(2) if khop else None


def _ghi_cac_canh(bang_dich: str, canh: list[Canh], db_path: Optional[str]) -> None:
    """Ghi qua record_lineage, gom các cạnh cùng bảng nguồn / mô tả / loại vào một lời gọi."""
    nhom: dict = defaultdict(list)
    for c in canh:
        nhom[(c.nguon, c.mo_ta, c.kind)].append((c.cot_nguon, c.cot_dich))
    for (nguon, mo_ta, kind), cac_cap in nhom.items():
        lop: list[dict] = []            # anh_xa_cot là dict {cột nguồn: cột đích}: một cột nguồn vào nhiều cột đích
        for cot_nguon, cot_dich in cac_cap:   # thì tách thành nhiều lời gọi
            for anh_xa in lop:
                if cot_nguon not in anh_xa:
                    anh_xa[cot_nguon] = cot_dich
                    break
            else:
                lop.append({cot_nguon: cot_dich})
        for anh_xa in lop:
            record_lineage(nguon, bang_dich, anh_xa, mo_ta, db_path, kind=kind, origin="openlineage")


def thay_the_canh(bang_dich: str, canh_moi: list[Canh], db_path: Optional[str] = None,
                  pham_vi: Optional[Iterable[str]] = None) -> dict:
    """
    Thay toàn bộ cạnh tự động (và cạnh viết tay dự phòng) đi vào `bang_dich` bằng `canh_moi`.
    pham_vi: chỉ thay cạnh đi ra từ bảng raw của các viện này (bảng được ghi lại một phần - chỉ các viện đó), giữ
    nguyên cạnh của viện khác.
    Trả về {"them": [...], "bot": [...], "lan_dau": bool, "cu": [...], "moi": [...]} - so với tập cạnh OpenLineage đã
    có trước đó trong phạm vi (mỗi cạnh: (bảng nguồn, cột nguồn, cột đích, kind)).
    """
    pham_vi = None if pham_vi is None else set(pham_vi)

    def trong_pham_vi(bang: str) -> bool:
        return pham_vi is None or _vien(bang) in pham_vi

    tat_ca = get_lineage_edges(db_path, target_table=bang_dich, origin="openlineage")
    cu = {(c["source_table"], c["source_column"], c["target_column"], c["kind"])
          for c in tat_ca if trong_pham_vi(c["source_table"])}
    canh_moi = [c for c in canh_moi if trong_pham_vi(c.nguon)]
    moi = {c.khoa for c in canh_moi}
    conn = get_db_connection(db_path)
    try:
        dong = conn.execute("SELECT id, source_table FROM lineage_edges WHERE target_table = ? "
                            "AND origin IN ('openlineage', 'manual')", (bang_dich,)).fetchall()
        conn.executemany("DELETE FROM lineage_edges WHERE id = ?",
                         [(d["id"],) for d in dong if trong_pham_vi(d["source_table"])])
        conn.commit()
    finally:
        conn.close()
    _ghi_cac_canh(bang_dich, canh_moi, db_path)
    return {"them": sorted(moi - cu), "bot": sorted(cu - moi), "lan_dau": not tat_ca, "cu": sorted(cu),
            "moi": sorted(moi)}


def mo_ta_thay_doi(bang_dich: str, cu: Iterable[tuple], moi: Iterable[tuple], toi_da: int = 8) -> str:
    """
    Mô tả ngắn gọn thay đổi giữa tập cạnh cũ và mới: so CÔNG THỨC theo dạng gộp viện (raw_*_hospital_*), danh sách
    viện riêng. Ví dụ: "công thức bớt 1 cạnh: standardized_patients.height_cm -> bmi (direct)".
    """
    cu, moi = set(cu), set(moi)
    def gon(tap):
        return {(gop_vien(n), cn, cd, k) for n, cn, cd, k in tap}

    def viet(tap):
        dong = [f"{n}.{cn} -> {cd} ({k})" for n, cn, cd, k in sorted(tap)]
        return ", ".join(dong[:toi_da]) + (f" ... (+{len(dong) - toi_da})" if len(dong) > toi_da else "")

    cong_thuc_them, cong_thuc_bot = gon(moi) - gon(cu), gon(cu) - gon(moi)
    vien_cu, vien_nay = {_vien(c[0]) for c in cu} - {None}, {_vien(c[0]) for c in moi} - {None}
    vien_moi, vien_mat = vien_nay - vien_cu, vien_cu - vien_nay
    phan = []
    if cong_thuc_them:
        phan.append(f"công thức thêm {len(cong_thuc_them)} cạnh: {viet(cong_thuc_them)}")
    if cong_thuc_bot:
        phan.append(f"công thức bớt {len(cong_thuc_bot)} cạnh: {viet(cong_thuc_bot)}")
    if vien_moi:
        phan.append(f"viện mới có dữ liệu chảy vào: {', '.join(sorted(vien_moi)[:toi_da])}")
    if vien_mat:
        phan.append(f"viện không còn dữ liệu chảy vào: {', '.join(sorted(vien_mat)[:toi_da])}")
    if not phan:
        phan.append(f"thêm {len(moi - cu)}, bớt {len(cu - moi)} cạnh của từng viện, công thức không đổi")
    return f"Lineage của {bang_dich} đổi so với lần ghi trước - " + "; ".join(phan)


def bao_thay_doi(bang_dich: str, thay_doi: dict, db_path: Optional[str] = None) -> Optional[dict]:
    """Tập cạnh tự động đổi -> audit + vi phạm INFO LINEAGE_CHANGED. Lần đầu có cạnh tự động -> chỉ ghi audit."""
    from governance.violation_engine import report_violation

    if thay_doi["lan_dau"]:
        log_event(ACTOR, "lineage_initialized", bang_dich, "SUCCESS", db_path=db_path)
        return None
    if not thay_doi["them"] and not thay_doi["bot"]:
        return None
    mo_ta = mo_ta_thay_doi(bang_dich, thay_doi["cu"], thay_doi["moi"])
    log_event(ACTOR, "lineage_changed", bang_dich, "SUCCESS", db_path=db_path)
    print(f"ℹ️  [INFO] LINEAGE_CHANGED: {mo_ta}")
    return report_violation("LINEAGE_CHANGED", "INFO", bang_dich, mo_ta, blocked=False, db_path=db_path,
                            key="lineage", mot_lan_moi_lan_chay=True)


# ---------------------------------------------------------------------------
# 4. Kiểm tra độ đầy đủ (lưới an toàn)
# ---------------------------------------------------------------------------

def kiem_tra_do_day_du(bang: str, cot_thuc_te: Iterable[str], db_path: Optional[str] = None) -> list[dict]:
    """
    Sau khi ghi `bang`: cột thật không có cạnh nào đi vào -> WARNING LINEAGE_INCOMPLETE (dữ liệu của cột đó không
    truy được về nguồn); cạnh đi vào / đi ra trỏ tới cột không còn trong bảng -> WARNING LINEAGE_STALE (bản đồ cũ).
    Trả về các vi phạm đã ghi.
    """
    from governance.violation_engine import report_violation

    cot_thuc_te = set(cot_thuc_te)
    conn = get_db_connection(db_path)
    try:
        vao = conn.execute("SELECT DISTINCT target_column, origin FROM lineage_edges WHERE target_table = ?",
                           (bang,)).fetchall()
        ra = conn.execute("SELECT DISTINCT source_column, origin FROM lineage_edges WHERE source_table = ?",
                          (bang,)).fetchall()
    finally:
        conn.close()
    co_canh_vao = {d["target_column"] for d in vao}
    vi_pham = []
    for cot in sorted(cot_thuc_te - co_canh_vao):
        vi_pham.append(report_violation(
            "LINEAGE_INCOMPLETE", "WARNING", bang,
            "Cột có trong bảng nhưng không có cạnh lineage nào đi vào: không truy được dữ liệu của cột về nguồn "
            "(cột tạo từ hằng số, hoặc nguồn chưa gửi cột này)", column=cot, blocked=False, db_path=db_path,
            mot_lan_moi_lan_chay=True))
    cu = sorted({(d["target_column"], "đi vào", d["origin"]) for d in vao if d["target_column"] not in cot_thuc_te}
                | {(d["source_column"], "đi ra", d["origin"]) for d in ra if d["source_column"] not in cot_thuc_te})
    for cot, huong, nguon_goc in cu:
        vi_pham.append(report_violation(
            "LINEAGE_STALE", "WARNING", bang,
            f"Cạnh lineage {huong} trỏ tới cột không còn trong bảng (nguồn gốc cạnh: {nguon_goc}): bản đồ đã cũ",
            column=cot, blocked=False, db_path=db_path, key=f"{cot}|{huong}", mot_lan_moi_lan_chay=True))
    if vi_pham:
        print(f"⚠️  Lineage của {bang}: " + ", ".join(f"{v['error_type']} {v['column']}" for v in vi_pham))
    return vi_pham


# ---------------------------------------------------------------------------
# 5. Điểm vào cho pipeline
# ---------------------------------------------------------------------------

def _danh_dau_da_dung(ma: int, bang: str, db_path: Optional[str]) -> None:
    """Ghi lại sự kiện đã dùng cho bảng nào, lần chạy nào (truy vết: cạnh nào đến từ sự kiện nào)."""
    conn = get_db_connection(db_path)
    try:
        conn.execute("UPDATE openlineage_events SET used_for = ?, used_in_run = ? WHERE id = ?",
                     (bang, get_audit_context()["run_id"] or "ngoai_lan_chay", int(ma)))
        conn.commit()
    finally:
        conn.close()


def du_phong(bang: str, ly_do: str, db_path: Optional[str] = None,
             cac_vien: Optional[Iterable[str]] = None) -> dict:
    """Không thu được lineage tự động cho `bang`: ghi cạnh viết tay đi vào bảng đó, cảnh báo, WARNING LINEAGE_FALLBACK."""
    from governance.violation_engine import report_violation

    record_sample_lineage(db_path, cac_vien, bang_dich={bang})
    print(f"CẢNH BÁO: không thu được lineage tự động cho {bang} ({ly_do}). Dùng danh sách viết tay "
          "(governance/lineage.py) - có thể lệch với code biến đổi.", file=sys.stderr)
    report_violation("LINEAGE_FALLBACK", "WARNING", bang,
                     f"Không thu được lineage tự động từ OpenLineage ({ly_do}); lineage của bảng dùng danh sách viết "
                     "tay, có thể lệch với code biến đổi hiện tại", blocked=False, db_path=db_path, key="fallback",
                     mot_lan_moi_lan_chay=True)
    return {"nguon": "du_phong", "ly_do": ly_do, "so_canh": len(get_lineage_edges(db_path, target_table=bang))}


def ingest_for_table(bang: str, duong_dan: str, cot_thuc_te: Iterable[str], ma_su_kien: Optional[int] = None,
                     ly_do: Optional[str] = None, db_path: Optional[str] = None,
                     cac_vien: Optional[Iterable[str]] = None, pham_vi: Optional[Iterable[str]] = None) -> dict:
    """
    Dựng lineage của `bang` (vừa ghi ở `duong_dan`) từ sự kiện đã nhận `ma_su_kien`: thu cạnh, thay cạnh cũ, báo thay
    đổi, kiểm tra độ đầy đủ. Không có sự kiện (`ly_do` cho biết vì sao) hoặc lỗi -> lineage viết tay (du_phong).
    pham_vi: lệnh ghi chỉ thay dữ liệu của các viện này (thay_the_canh chỉ thay cạnh của chúng); khi đó sự kiện không
    có cạnh nào là hợp lệ (các viện đó không còn lô nào được nhận). Trả về tóm tắt:
    {"nguon": "openlineage" | "du_phong", "so_canh", "them", "bot", "khong_anh_xa", "ly_do", "vi_pham"}.
    """
    ket_qua = None
    if ly_do is None:
        try:
            su_kien = _doc_su_kien_da_luu(ma_su_kien, db_path) if ma_su_kien is not None else None
            if su_kien is None:
                ly_do = "không có sự kiện OpenLineage của lệnh ghi"
            else:
                canh, khong_ro = canh_tu_su_kien(su_kien, duong_dan, bang, AnhXaDataset(db_path))
                if not canh and pham_vi is None:
                    ly_do = "sự kiện không có cạnh mức cột nào ánh xạ được về bảng trong catalog"
                else:
                    thay_doi = thay_the_canh(bang, canh, db_path, pham_vi)
                    bao_thay_doi(bang, thay_doi, db_path)
                    _danh_dau_da_dung(ma_su_kien, bang, db_path)
                    ket_qua = {"nguon": "openlineage", "so_canh": len(canh), "them": thay_doi["them"],
                               "bot": thay_doi["bot"], "khong_anh_xa": khong_ro}
                    if khong_ro:
                        print(f"Lineage {bang}: bỏ qua {len(khong_ro)} dataset không ánh xạ được về bảng: "
                              + ", ".join(khong_ro[:3]))
        except Exception as loi:            # lineage không bao giờ được làm hỏng lần chạy pipeline
            ly_do = f"lỗi khi đọc sự kiện OpenLineage: {type(loi).__name__}: {loi}"
    if ket_qua is None:
        ket_qua = du_phong(bang, ly_do, db_path, cac_vien)
    ket_qua["vi_pham"] = kiem_tra_do_day_du(bang, cot_thuc_te, db_path)
    return ket_qua


def thu_lineage(spark, bang: str, duong_dan: str, cot_thuc_te: Iterable[str], moc: int,
                db_path: Optional[str] = None, cac_vien: Optional[Iterable[str]] = None,
                pham_vi: Optional[Iterable[str]] = None) -> dict:
    """
    Như governance_client.openlineage.thu_lineage nhưng gọi thẳng trong tiến trình (không qua API): đọc tệp sự kiện,
    lưu sự kiện, rồi ingest_for_table. Dùng cho kiểm thử của nền tảng.
    """
    ly_do = ly_do_tat(spark)
    ma = None
    if ly_do is None:
        try:
            su_kien = cho_su_kien(spark, duong_dan, moc)
            if su_kien is None:
                ly_do = f"không thấy sự kiện COMPLETE của lệnh ghi sau {_cho_toi_da():g} giây"
            else:
                ma = receive_event(su_kien, db_path)["id"]
        except Exception as loi:
            ly_do = f"lỗi khi đọc sự kiện OpenLineage: {type(loi).__name__}: {loi}"
    return ingest_for_table(bang, duong_dan, cot_thuc_te, ma, ly_do, db_path, cac_vien, pham_vi)


# ---------------------------------------------------------------------------
# 6. So với danh sách viết tay (run_eval.py E8, báo cáo)
# ---------------------------------------------------------------------------

def so_sanh_voi_viet_tay(db_path: Optional[str] = None, cac_vien: Optional[Iterable[str]] = None) -> dict:
    """
    So tập cạnh OpenLineage trong DB với tập cạnh viết tay (record_sample_lineage) - dạng gộp viện, không tính kind.
    Trả về {"tu_dong", "viet_tay", "chung", "thieu" (viết tay có, tự động không), "thua" (tự động có, viết tay không),
    "do_phu" (tỷ lệ cạnh viết tay được thu tự động)}.
    """
    import tempfile

    from catalog_access.init_db import init_database

    tu_dong = {(gop_vien(c["source_table"]), c["source_column"], c["target_table"], c["target_column"])
               for c in get_lineage_edges(db_path, origin="openlineage")}
    with tempfile.TemporaryDirectory() as tam:
        db_tam = os.path.join(tam, "viet_tay.db")
        init_database(db_tam, seed_sample_data=False)
        record_sample_lineage(db_tam, list(cac_vien) if cac_vien is not None else ["X"])
        viet_tay = {(gop_vien(c["source_table"]), c["source_column"], c["target_table"], c["target_column"])
                    for c in get_lineage_edges(db_tam)}
    chung = tu_dong & viet_tay
    return {"tu_dong": sorted(tu_dong), "viet_tay": sorted(viet_tay), "chung": sorted(chung),
            "thieu": sorted(viet_tay - tu_dong), "thua": sorted(tu_dong - viet_tay),
            "do_phu": round(len(chung) / len(viet_tay), 4) if viet_tay else None}
