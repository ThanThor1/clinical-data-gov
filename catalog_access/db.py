"""
Kết nối tới metadata-db của nền tảng governance: PostgreSQL (triển khai, docker-compose) hoặc SQLite (test, chạy thử
trên một máy không cần dịch vụ nào).

Đích kết nối là một chuỗi:
    postgresql://user:mật_khẩu@máy:5432/tên_db     -> PostgreSQL (psycopg 3)
    đường dẫn tệp (vd. metadata.db)                  -> SQLite

Mọi module của nền tảng viết SQL một lần theo cú pháp SQLite (tham số `?`, INSERT OR IGNORE, ...). Với PostgreSQL,
lớp bọc ở đây dịch câu lệnh trước khi gửi:
    ?                                   -> %s           (dấu % trong câu lệnh -> %%)
    INSERT OR IGNORE INTO ...           -> INSERT INTO ... ON CONFLICT DO NOTHING
    INTEGER PRIMARY KEY AUTOINCREMENT   -> BIGSERIAL PRIMARY KEY
    TIMESTAMP DEFAULT CURRENT_TIMESTAMP -> TEXT mặc định 'YYYY-MM-DD HH:MM:SS' (giờ máy chủ, như SQLite)
    INSERT vào bảng có cột id           -> thêm RETURNING id để có cursor.lastrowid
và trả về dòng dạng Row: đọc được theo tên cột lẫn theo vị trí như sqlite3.Row.

Kết nối PostgreSQL được giữ lại trong một bể nhỏ (close() trả kết nối về bể, hủy giao dịch chưa commit - giống SQLite
đóng kết nối mà chưa commit): pipeline mở / đóng kết nối hàng nghìn lần mỗi lần chạy.
"""

from __future__ import annotations

import os
import re
import sqlite3
import threading
from decimal import Decimal
from typing import Any, Iterable, Optional, Sequence

TIEN_TO_PG = ("postgresql://", "postgres://")

# Bảng có cột id tự tăng: INSERT vào các bảng này được thêm RETURNING id (cursor.lastrowid)
BANG_CO_ID = {"datasets", "schema_versions", "lineage_edges", "violations", "violation_acknowledgements",
              "schema_approvals", "audit_log", "batch_ingestions", "dataset_versions", "readiness_reports",
              "config_documents", "openlineage_events", "raw_submissions", "source_submissions",
              "source_conversions"}


def la_postgres(dich: Optional[str]) -> bool:
    return bool(dich) and str(dich).startswith(TIEN_TO_PG)


# ---------------------------------------------------------------------------
# Dịch câu lệnh SQLite -> PostgreSQL
# ---------------------------------------------------------------------------

_MAU_INSERT = re.compile(r"^\s*INSERT\s+(OR\s+IGNORE\s+)?INTO\s+([A-Za-z_][A-Za-z0-9_]*)", re.IGNORECASE)


def _tach_chuoi(sql: str) -> list[tuple[bool, str]]:
    """Tách câu lệnh thành các đoạn (đoạn nằm trong '...'?, nội dung) để không đụng vào chuỗi hằng."""
    doan, hien_tai, trong = [], [], False
    i = 0
    while i < len(sql):
        ky_tu = sql[i]
        if ky_tu == "'":
            if trong and i + 1 < len(sql) and sql[i + 1] == "'":
                hien_tai.append("''")
                i += 2
                continue
            if not trong:
                doan.append((False, "".join(hien_tai)))
                hien_tai = ["'"]
                trong = True
            else:
                hien_tai.append("'")
                doan.append((True, "".join(hien_tai)))
                hien_tai = []
                trong = False
            i += 1
            continue
        hien_tai.append(ky_tu)
        i += 1
    doan.append((trong, "".join(hien_tai)))
    return doan


def dich_sql(sql: str, co_tham_so: bool) -> tuple[str, Optional[str]]:
    """
    Câu lệnh viết cho SQLite -> câu lệnh PostgreSQL. Trả về (câu lệnh, bảng được INSERT nếu cần RETURNING id).
    """
    s = sql.strip().rstrip(";")
    khop = _MAU_INSERT.match(s)
    bo_qua_trung = bool(khop and khop.group(1))
    if bo_qua_trung:
        s = re.sub(r"INSERT\s+OR\s+IGNORE\s+INTO", "INSERT INTO", s, count=1, flags=re.IGNORECASE)
    s = re.sub(r"INTEGER\s+PRIMARY\s+KEY\s+AUTOINCREMENT", "BIGSERIAL PRIMARY KEY", s, flags=re.IGNORECASE)
    s = re.sub(r"TIMESTAMP\s+DEFAULT\s+CURRENT_TIMESTAMP",
               "TEXT DEFAULT to_char(LOCALTIMESTAMP, 'YYYY-MM-DD HH24:MI:SS')", s, flags=re.IGNORECASE)
    ket_qua = []
    for trong_chuoi, noi_dung in _tach_chuoi(s):
        if co_tham_so:
            noi_dung = noi_dung.replace("%", "%%")
            if not trong_chuoi:
                noi_dung = noi_dung.replace("?", "%s")
        ket_qua.append(noi_dung)
    s = "".join(ket_qua)
    if bo_qua_trung:
        s += " ON CONFLICT DO NOTHING"
    bang = khop.group(2).lower() if khop else None
    if bang in BANG_CO_ID and " returning " not in s.lower():
        s += " RETURNING id"
        return s, bang
    return s, None


# ---------------------------------------------------------------------------
# Dòng kết quả: đọc theo tên cột lẫn vị trí (như sqlite3.Row)
# ---------------------------------------------------------------------------

class Row(tuple):
    _cot: tuple = ()

    def __new__(cls, cot: Sequence[str], gia_tri: Sequence[Any]):
        dong = super().__new__(cls, tuple(_chuan_gia_tri(v) for v in gia_tri))
        dong._cot = tuple(cot)
        return dong

    def keys(self) -> list[str]:
        return list(self._cot)

    def __getitem__(self, khoa):
        if isinstance(khoa, str):
            try:
                return tuple.__getitem__(self, self._cot.index(khoa))
            except ValueError:
                raise IndexError(f"Không có cột '{khoa}'") from None
        return tuple.__getitem__(self, khoa)


def _chuan_gia_tri(v):
    """Decimal (SUM / AVG của PostgreSQL) -> int / float như SQLite."""
    if isinstance(v, Decimal):
        return int(v) if v == v.to_integral_value() and v.as_tuple().exponent >= 0 else float(v)
    return v


def _row_factory(con_tro):
    cot = [c.name for c in (con_tro.description or [])]

    def tao(gia_tri):
        return Row(cot, gia_tri)
    return tao


# ---------------------------------------------------------------------------
# Lớp bọc kết nối / con trỏ PostgreSQL
# ---------------------------------------------------------------------------

class _ConTroPg:
    def __init__(self, ket_noi: "KetNoiPg"):
        self._ket_noi = ket_noi
        self._ct = ket_noi._raw.cursor(row_factory=_row_factory)
        self.lastrowid: Optional[int] = None

    @property
    def description(self):
        return self._ct.description

    @property
    def rowcount(self) -> int:
        return self._ct.rowcount

    def execute(self, sql: str, tham_so: Iterable = ()):
        tham_so = tuple(tham_so) if tham_so is not None else ()
        cau, bang = dich_sql(sql, bool(tham_so))
        self._ct.execute(cau, tham_so or None)
        self.lastrowid = None
        if bang is not None:
            dong = self._ct.fetchone()
            self.lastrowid = dong[0] if dong else None
        return self

    def executemany(self, sql: str, nhieu_tham_so: Iterable[Iterable]):
        cau, bang = dich_sql(sql, True)
        if bang is not None:
            cau = cau[: -len(" RETURNING id")]
        self._ct.executemany(cau, [tuple(t) for t in nhieu_tham_so])
        return self

    def fetchone(self):
        return self._ct.fetchone() if self._ct.description else None

    def fetchall(self):
        return self._ct.fetchall() if self._ct.description else []

    def fetchmany(self, n: int = 1):
        return self._ct.fetchmany(n) if self._ct.description else []

    def __iter__(self):
        return iter(self.fetchall())

    def close(self):
        self._ct.close()


class KetNoiPg:
    """Giao diện như sqlite3.Connection (execute, executemany, cursor, commit, rollback, close)."""
    dialect = "postgres"

    def __init__(self, url: str):
        self.url = url
        self._raw = _BE.lay(url)

    def cursor(self) -> _ConTroPg:
        return _ConTroPg(self)

    def execute(self, sql: str, tham_so: Iterable = ()) -> _ConTroPg:
        return self.cursor().execute(sql, tham_so)

    def executemany(self, sql: str, nhieu_tham_so) -> _ConTroPg:
        return self.cursor().executemany(sql, nhieu_tham_so)

    def commit(self) -> None:
        self._raw.commit()

    def rollback(self) -> None:
        self._raw.rollback()

    def close(self) -> None:
        if self._raw is not None:
            _BE.tra(self.url, self._raw)
            self._raw = None

    def __enter__(self):
        return self

    def __exit__(self, loai, *_):
        if loai is None:
            self.commit()
        else:
            self.rollback()
        return False


class _BeKetNoi:
    """
    Bể kết nối PostgreSQL rảnh (dùng chung cho mọi URL, tối đa `toi_da` kết nối, bỏ kết nối cũ nhất khi đầy);
    kết nối được trả về bể sau khi hủy giao dịch dở.
    """

    def __init__(self, toi_da: int = 8):
        self._khoa = threading.Lock()
        self._ranh: list[tuple[str, Any]] = []
        self._toi_da = toi_da

    def lay(self, url: str):
        import psycopg

        with self._khoa:
            for i in range(len(self._ranh) - 1, -1, -1):
                if self._ranh[i][0] == url:
                    kn = self._ranh.pop(i)[1]
                    if not kn.closed:
                        return kn
        return psycopg.connect(url)

    def tra(self, url: str, kn) -> None:
        try:
            if kn.closed:
                return
            kn.rollback()
        except Exception:
            try:
                kn.close()
            except Exception:
                pass
            return
        bo = None
        with self._khoa:
            self._ranh.append((url, kn))
            if len(self._ranh) > self._toi_da:
                bo = self._ranh.pop(0)[1]
        if bo is not None:
            try:
                bo.close()
            except Exception:
                pass

    def dong_het(self) -> None:
        with self._khoa:
            ranh, self._ranh = self._ranh, []
        for _, kn in ranh:
            try:
                kn.close()
            except Exception:
                pass


_BE = _BeKetNoi()


# ---------------------------------------------------------------------------
# Điểm vào
# ---------------------------------------------------------------------------

def ket_noi(dich: str):
    """Mở kết nối tới `dich` (URL PostgreSQL hoặc tệp SQLite)."""
    if la_postgres(dich):
        return KetNoiPg(dich)
    os.makedirs(os.path.dirname(os.path.abspath(dich)), exist_ok=True)
    # timeout: nhiều tiến trình có thể cùng ghi một lúc -> chờ khóa thay vì báo lỗi ngay
    conn = sqlite3.connect(dich, timeout=30)
    conn.row_factory = sqlite3.Row
    # WAL: người đọc không chặn người ghi; synchronous=NORMAL: mỗi lần commit không phải ép ghi đĩa ngay
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def la_ket_noi_pg(conn) -> bool:
    return getattr(conn, "dialect", "") == "postgres"


def cac_cot(conn, bang: str) -> set:
    """Tên các cột hiện có của bảng (rỗng nếu chưa có bảng)."""
    if la_ket_noi_pg(conn):
        dong = conn.execute("SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema = current_schema() AND table_name = ?", (bang,)).fetchall()
        return {d[0] for d in dong}
    return {d["name"] for d in conn.execute(f"PRAGMA table_info({bang});").fetchall()}


def khoa_ghi(conn, bang: str) -> None:
    """
    Bắt đầu giao dịch giữ khóa ghi trên `bang` tới khi commit (hai tiến trình không cùng nối vào cuối chuỗi băm).
    SQLite: BEGIN IMMEDIATE (khóa cả DB). PostgreSQL: LOCK TABLE trong giao dịch hiện tại.
    """
    if la_ket_noi_pg(conn):
        conn.execute(f"LOCK TABLE {bang} IN SHARE ROW EXCLUSIVE MODE")
    else:
        conn.execute("BEGIN IMMEDIATE")


def id_lon_nhat_tung_cap(conn, bang: str) -> int:
    """
    id lớn nhất từng được cấp cho `bang` (kể cả dòng đã bị xóa): SQLite đọc sqlite_sequence, PostgreSQL đọc sequence
    của cột id. 0 nếu chưa cấp lần nào.
    """
    if la_ket_noi_pg(conn):
        dong = conn.execute(f"SELECT last_value, is_called FROM {bang}_id_seq").fetchone()
        return int(dong[0]) if dong and dong[1] else 0
    try:
        dong = conn.execute("SELECT seq FROM sqlite_sequence WHERE name = ?", (bang,)).fetchone()
    except sqlite3.OperationalError:          # bảng sqlite_sequence chỉ có sau lần chèn đầu tiên
        return 0
    return int(dong["seq"]) if dong else 0


def dat_id_da_cap(conn, bang: str, ma: int) -> None:
    """Sau khi chèn dòng với id tự chọn: PostgreSQL phải tự đẩy sequence (SQLite tự cập nhật sqlite_sequence)."""
    if la_ket_noi_pg(conn):
        conn.execute(f"SELECT setval('{bang}_id_seq', GREATEST(?, (SELECT COALESCE(MAX(id), 1) FROM {bang})))", (ma,))


def doc_df(conn, sql: str, tham_so: Iterable = ()):
    """Kết quả truy vấn -> pandas DataFrame (thay pd.read_sql_query, chạy được cả với PostgreSQL)."""
    import pandas as pd

    con_tro = conn.execute(sql, tuple(tham_so or ()))
    cot = [c[0] for c in (con_tro.description or [])]
    return pd.DataFrame([tuple(d) for d in con_tro.fetchall()], columns=cot)
