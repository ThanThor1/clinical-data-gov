"""
Kho cấu hình có phiên bản của nền tảng governance (bảng config_documents trong metadata-db).

Ba loại cấu hình trước đây là tệp YAML nằm trong repo, nay là dữ liệu của nền tảng, mỗi lần sửa là một phiên bản mới:
    contracts : hợp đồng dữ liệu (một tài liệu mỗi hợp đồng, tên = tên tệp, vd. raw_patient.yaml)
    sources   : sổ đăng ký nguồn (sources/*.yaml)
    policies  : phân quyền + tài khoản (một tài liệu policies.yaml)

Tệp YAML trong repo chỉ còn dùng để NẠP LẦN ĐẦU (init_database gọi seed_from_files khi loại đó chưa có tài liệu nào).
Sửa cấu hình sau đó: trang Cấu hình của dashboard (thao tác config.* của governance-api, chỉ vai trò data_engineer,
xem governance/config_admin.py) hoặc dòng lệnh
    python -m governance.config_store nap contracts contracts/        # nạp các tệp đã sửa thành phiên bản mới
    python -m governance.config_store xem contracts                   # phiên bản hiện hành của từng tài liệu

Mỗi tài liệu giữ toàn bộ lịch sử (version 1, 2, ...); phiên bản hiện hành = version lớn nhất chưa bị xóa.
Dấu vân tay nội dung (SHA-256) giữ nguyên cách tính cũ theo tệp, nên config_version() của hợp đồng không đổi khi
chuyển từ tệp sang DB.

Biến môi trường CONTRACTS_DIR / SOURCES_DIR / POLICIES_FILE: đọc thẳng từ thư mục / tệp đó thay vì từ DB
(test và thử nghiệm cục bộ một bản cấu hình khác mà không ghi vào DB).
"""

from __future__ import annotations

import argparse
import hashlib
import os
import time
from typing import Optional

import catalog_access.init_db as _init_db
from catalog_access.init_db import get_db_connection, now_str

GOC_REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
LOAI = {
    "contracts": os.path.join(GOC_REPO, "contracts"),
    "sources": os.path.join(GOC_REPO, "sources"),
    "policies": os.path.join(GOC_REPO, "catalog_access"),
}
# Tệp được nạp cho từng loại (policies: chỉ policies.yaml trong catalog_access/)
_MAU_TEP = {"contracts": lambda f: f.endswith((".yaml", ".yml")),
            "sources": lambda f: f.endswith(".yaml"),
            "policies": lambda f: f == "policies.yaml"}

CAU_LENH_BANG = """
CREATE TABLE IF NOT EXISTS config_documents (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    content TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0,
    created_by TEXT NOT NULL,
    note TEXT DEFAULT '',
    created_at TEXT NOT NULL,
    UNIQUE(kind, name, version)
);
"""

# Bộ nhớ đệm đọc: (đích DB, loại) -> (thời điểm kiểm tra, id lớn nhất, {tên: nội dung})
_DEM: dict = {}
DEM_GIAY = 1.0


def _db(db_path: Optional[str]) -> str:
    return db_path or _init_db.DEFAULT_DB_PATH


def create_table(conn) -> None:
    conn.execute(CAU_LENH_BANG)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_config_kind ON config_documents (kind, name)")


def _sha(noi_dung: str) -> str:
    return hashlib.sha256(noi_dung.encode("utf-8")).hexdigest()


def current_documents(kind: str, db_path: Optional[str] = None) -> dict[str, str]:
    """{tên: nội dung} phiên bản hiện hành của mọi tài liệu loại `kind` (đã xóa thì không có), sắp theo tên."""
    khoa = (_db(db_path), kind)
    da_luu = _DEM.get(khoa)
    bay_gio = time.monotonic()
    if da_luu is not None and bay_gio - da_luu[0] < DEM_GIAY:
        return da_luu[2]
    conn = get_db_connection(db_path)
    try:
        moc = conn.execute("SELECT COALESCE(MAX(id), 0) FROM config_documents WHERE kind = ?", (kind,)).fetchone()[0]
        if da_luu is not None and da_luu[1] == moc:
            _DEM[khoa] = (bay_gio, moc, da_luu[2])
            return da_luu[2]
        dong = conn.execute(
            "SELECT d.name, d.content, d.deleted FROM config_documents d "
            "JOIN (SELECT name, MAX(version) AS version FROM config_documents WHERE kind = ? GROUP BY name) m "
            "ON d.name = m.name AND d.version = m.version WHERE d.kind = ? ORDER BY d.name", (kind, kind)).fetchall()
    finally:
        conn.close()
    tai_lieu = {d["name"]: d["content"] for d in dong if not d["deleted"]}
    _DEM[khoa] = (bay_gio, moc, tai_lieu)
    return tai_lieu


def has_documents(kind: str, db_path: Optional[str] = None) -> bool:
    conn = get_db_connection(db_path)
    try:
        return conn.execute("SELECT 1 FROM config_documents WHERE kind = ? LIMIT 1", (kind,)).fetchone() is not None
    finally:
        conn.close()


def put_document(kind: str, name: str, content: str, created_by: str, note: str = "",
                 db_path: Optional[str] = None, deleted: bool = False) -> Optional[int]:
    """
    Ghi phiên bản mới của tài liệu (nội dung trùng phiên bản hiện hành -> không ghi, trả None).
    Trả về số phiên bản mới. Kiểm tra cú pháp (YAML hợp lệ, hợp đồng đủ trường) là việc của bên gọi (governance-api).
    """
    if kind not in LOAI:
        raise ValueError(f"Loại cấu hình không hợp lệ: {kind} (chỉ {', '.join(LOAI)})")
    conn = get_db_connection(db_path)
    try:
        cuoi = conn.execute("SELECT version, sha256, deleted FROM config_documents WHERE kind = ? AND name = ? "
                            "ORDER BY version DESC LIMIT 1", (kind, name)).fetchone()
        if cuoi is not None and cuoi["sha256"] == _sha(content) and bool(cuoi["deleted"]) == deleted:
            return None
        if cuoi is None and deleted:
            return None
        phien_ban = (cuoi["version"] if cuoi else 0) + 1
        conn.execute("INSERT INTO config_documents (kind, name, version, content, sha256, deleted, created_by, note, "
                     "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                     (kind, name, phien_ban, content, _sha(content), int(deleted), created_by, note, now_str()))
        conn.commit()
    finally:
        conn.close()
    _DEM.pop((_db(db_path), kind), None)
    return phien_ban


def document_history(kind: str, name: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    """Lịch sử phiên bản (mới nhất trước), không kèm nội dung."""
    conn = get_db_connection(db_path)
    try:
        cau = ("SELECT kind, name, version, sha256, deleted, created_by, note, created_at FROM config_documents "
               "WHERE kind = ?" + (" AND name = ?" if name else "") + " ORDER BY name, version DESC")
        return [dict(d) for d in conn.execute(cau, (kind, name) if name else (kind,)).fetchall()]
    finally:
        conn.close()


def get_document(kind: str, name: str, version: Optional[int] = None, db_path: Optional[str] = None) -> Optional[dict]:
    conn = get_db_connection(db_path)
    try:
        if version is None:
            dong = conn.execute("SELECT * FROM config_documents WHERE kind = ? AND name = ? ORDER BY version DESC "
                                "LIMIT 1", (kind, name)).fetchone()
        else:
            dong = conn.execute("SELECT * FROM config_documents WHERE kind = ? AND name = ? AND version = ?",
                                (kind, name, int(version))).fetchone()
        return dict(dong) if dong else None
    finally:
        conn.close()


def read_files(kind: str, thu_muc: Optional[str] = None) -> dict[str, str]:
    """{tên tệp: nội dung} các tệp YAML của loại `kind` trong `thu_muc` (mặc định thư mục trong repo)."""
    thu_muc = thu_muc or LOAI[kind]
    if not os.path.isdir(thu_muc):
        return {}
    ket_qua = {}
    for ten in sorted(os.listdir(thu_muc)):
        if _MAU_TEP[kind](ten):
            with open(os.path.join(thu_muc, ten), encoding="utf-8") as f:
                ket_qua[ten] = f.read()
    return ket_qua


def import_files(kind: str, thu_muc: Optional[str] = None, created_by: str = "admin_system",
                 note: str = "nạp từ tệp", db_path: Optional[str] = None, xoa_tep_mat: bool = False) -> dict:
    """
    Nạp các tệp YAML thành phiên bản mới (tệp không đổi thì bỏ qua). xoa_tep_mat: tài liệu không còn tệp -> đánh dấu
    xóa. Trả về {"moi": [tên], "khong_doi": n, "xoa": [tên]}.
    """
    tep = read_files(kind, thu_muc)
    moi, khong_doi, xoa = [], 0, []
    for ten, noi_dung in tep.items():
        if put_document(kind, ten, noi_dung, created_by, note, db_path) is None:
            khong_doi += 1
        else:
            moi.append(ten)
    if xoa_tep_mat:
        for ten, noi_dung in current_documents(kind, db_path).items():
            if ten not in tep and put_document(kind, ten, noi_dung, created_by, note, db_path, deleted=True):
                xoa.append(ten)
    return {"moi": moi, "khong_doi": khong_doi, "xoa": xoa}


def seed_from_files(db_path: Optional[str] = None) -> None:
    """Nạp lần đầu: loại nào chưa có tài liệu nào trong DB thì nạp từ tệp YAML trong repo."""
    for kind in LOAI:
        if not has_documents(kind, db_path):
            import_files(kind, created_by="admin_system", note="nạp lần đầu từ repo", db_path=db_path)


# ---------------------------------------------------------------------------
# Điểm vào cho các bộ đọc cấu hình (governance/contracts.py, governance/sources.py, catalog_access/access.py)
# ---------------------------------------------------------------------------

BIEN_GHI_DE = {"contracts": "CONTRACTS_DIR", "sources": "SOURCES_DIR", "policies": "POLICIES_FILE"}


def documents(kind: str, ghi_de: Optional[str] = None, db_path: Optional[str] = None) -> tuple[str, dict[str, str]]:
    """
    (khóa nguồn, {tên: nội dung}) cấu hình hiện hành loại `kind`:
      1. `ghi_de` (tham số) hoặc biến môi trường CONTRACTS_DIR / SOURCES_DIR / POLICIES_FILE -> đọc tệp;
      2. ngược lại -> kho cấu hình trong metadata-db (nạp từ repo ở lần đầu).
    Khóa nguồn dùng làm khóa bộ nhớ đệm của bên gọi.
    """
    ghi_de = ghi_de or os.environ.get(BIEN_GHI_DE[kind])
    if ghi_de:
        return _doc_tep(kind, os.path.abspath(ghi_de))
    dich = _db(db_path)
    try:
        tai_lieu = current_documents(kind, dich)
    except Exception:                    # DB chưa có bảng config_documents (chưa init_database / DB cũ)
        tai_lieu = {}
    if not tai_lieu:
        # DB chưa khởi tạo kho cấu hình (DB cũ) -> nạp lần đầu
        try:
            conn = get_db_connection(dich)
            create_table(conn)
            conn.commit()
            conn.close()
            seed_from_files(dich)
        except Exception:
            return _doc_tep(kind, LOAI[kind] if kind != "policies" else os.path.join(LOAI[kind], "policies.yaml"))
        _DEM.pop((dich, kind), None)
        tai_lieu = current_documents(kind, dich)
    return f"db:{dich}", tai_lieu


def _doc_tep(kind: str, duong_dan: str) -> tuple[str, dict[str, str]]:
    """Đọc tệp / thư mục ghi đè, có bộ nhớ đệm theo (tên, mtime, kích thước) của các tệp."""
    if os.path.isfile(duong_dan):
        cac_tep = [duong_dan]
    elif os.path.isdir(duong_dan):
        cac_tep = [os.path.join(duong_dan, f) for f in sorted(os.listdir(duong_dan)) if _MAU_TEP[kind](f)]
    else:
        cac_tep = []
    dau_vet = tuple((f, os.stat(f).st_mtime_ns, os.stat(f).st_size) for f in cac_tep)
    khoa = (f"tep:{duong_dan}", kind)
    da_luu = _DEM.get(khoa)
    if da_luu is None or da_luu[1] != dau_vet:
        tai_lieu = {}
        for f in cac_tep:
            with open(f, encoding="utf-8") as tep:
                tai_lieu[os.path.basename(f)] = tep.read()
        _DEM[khoa] = da_luu = (0.0, dau_vet, tai_lieu)
    return khoa[0], da_luu[2]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Kho cấu hình có phiên bản của nền tảng governance")
    lenh = parser.add_subparsers(dest="lenh", required=True)
    nap = lenh.add_parser("nap", help="nạp tệp YAML thành phiên bản mới")
    nap.add_argument("loai", choices=list(LOAI))
    nap.add_argument("thu_muc", nargs="?")
    nap.add_argument("--nguoi", default="admin_system")
    nap.add_argument("--ghi-chu", default="nạp từ tệp")
    nap.add_argument("--xoa-tep-mat", action="store_true")
    xem = lenh.add_parser("xem", help="phiên bản hiện hành")
    xem.add_argument("loai", choices=list(LOAI))
    tham_so = parser.parse_args(argv)
    if tham_so.lenh == "nap":
        kq = import_files(tham_so.loai, tham_so.thu_muc, tham_so.nguoi, tham_so.ghi_chu,
                          xoa_tep_mat=tham_so.xoa_tep_mat)
        print(f"Phiên bản mới: {', '.join(kq['moi']) or '(không)'}; không đổi: {kq['khong_doi']}; "
              f"đánh dấu xóa: {', '.join(kq['xoa']) or '(không)'}")
    else:
        hien_hanh = {}
        for d in document_history(tham_so.loai):
            hien_hanh.setdefault(d["name"], d)
        for ten, d in hien_hanh.items():
            print(f"{ten:40s} v{d['version']:<3d} {d['created_at']}  {d['created_by']}"
                  + ("  (đã xóa)" if d["deleted"] else ""))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
