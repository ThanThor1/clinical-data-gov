"""
Các kiểu can thiệp sổ kiểm toán, làm trên BẢN SAO SQLite. Kẻ can thiệp ghi được vào DB và biết thuật toán băm nhưng không có khóa HMAC.

Mỗi kiểu trả về (mô tả, các id được coi là chỉ đúng chỗ):
    sua_1_dong          dòng bị sửa
    xoa_1_dong_giua     dòng ngay sau chỗ mất (nơi chuỗi đứt) hoặc id của dòng đã mất
    chen_1_dong_gia     dòng giả
    doi_thu_tu_2_dong   dòng đứng trước trong hai dòng bị đổi chỗ
    xoa_n_dong_cuoi     id đầu tiên bị mất
    xoa_n_dong_cuoi_sua_sequence   như trên, kèm hạ sqlite_sequence cho khớp
"""

import hashlib
import hmac
import json
import random
import sqlite3

KHOA_DOAN = b"khoa-doan-mo-khong-dung"
COT = "thoi_gian, ai, lam_gi, bang_nao, ket_qua, run_id, prev_hash, row_hash"


def _dai(conn) -> tuple[int, int]:
    return conn.execute("SELECT MIN(id), MAX(id) FROM audit_log").fetchone()


def _giua(conn, rng, chua_dau: int = 1, chua_cuoi: int = 1) -> int:
    dau, cuoi = _dai(conn)
    return rng.randint(dau + chua_dau, cuoi - chua_cuoi)


def sua_1_dong(conn, rng):
    k = _giua(conn, rng, 0, 0)
    cu = conn.execute("SELECT ket_qua FROM audit_log WHERE id = ?", (k,)).fetchone()[0]
    moi = "ALLOWED" if cu != "ALLOWED" else "DENIED"
    conn.execute("UPDATE audit_log SET ket_qua = ? WHERE id = ?", (moi, k))
    return f"dòng #{k}: ket_qua {cu} -> {moi}", {k}


def xoa_1_dong_giua(conn, rng):
    k = _giua(conn, rng)
    conn.execute("DELETE FROM audit_log WHERE id = ?", (k,))
    return f"xóa dòng #{k}", {k, k + 1}


def chen_1_dong_gia(conn, rng):
    """Đẩy id các dòng sau lên 1 để không trống id, rồi chèn dòng giả nối đúng prev_hash, băm bằng khóa đoán."""
    k = _giua(conn, rng, 0, 1)
    truoc = conn.execute("SELECT row_hash, thoi_gian FROM audit_log WHERE id = ?", (k,)).fetchone()
    conn.execute("UPDATE audit_log SET id = -(id + 1) WHERE id > ?", (k,))
    conn.execute("UPDATE audit_log SET id = -id WHERE id < 0")
    noi_dung = (truoc[1], "researcher_bob", "read:raw", "raw_patient_hospital_146", "ALLOWED", "")
    bam = hmac.new(KHOA_DOAN, json.dumps([truoc[0], k + 1, *noi_dung], ensure_ascii=False).encode(), hashlib.sha256)
    conn.execute(f"INSERT INTO audit_log (id, {COT}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                 (k + 1, *noi_dung, truoc[0], bam.hexdigest()))
    return f"chèn dòng giả thành #{k + 1}", {k + 1}


def doi_thu_tu_2_dong(conn, rng):
    dau, cuoi = _dai(conn)
    a, b = sorted(rng.sample(range(dau, cuoi + 1), 2))
    conn.execute("UPDATE audit_log SET id = -1 WHERE id = ?", (a,))
    conn.execute("UPDATE audit_log SET id = ? WHERE id = ?", (a, b))
    conn.execute("UPDATE audit_log SET id = ? WHERE id = -1", (b,))
    return f"đổi chỗ dòng #{a} và #{b}", {a}


def xoa_n_dong_cuoi(conn, rng):
    dau, cuoi = _dai(conn)
    n = rng.randint(1, min(50, cuoi - dau))
    conn.execute("DELETE FROM audit_log WHERE id > ?", (cuoi - n,))
    return f"xóa {n} dòng cuối (#{cuoi - n + 1}..#{cuoi})", {cuoi - n + 1}


def xoa_n_dong_cuoi_sua_sequence(conn, rng):
    mo_ta, dung = xoa_n_dong_cuoi(conn, rng)
    conn.execute("UPDATE sqlite_sequence SET seq = (SELECT MAX(id) FROM audit_log) WHERE name = 'audit_log'")
    return mo_ta + ", hạ sqlite_sequence cho khớp", dung


CAC_KIEU = {f.__name__: f for f in (sua_1_dong, xoa_1_dong_giua, chen_1_dong_gia, doi_thu_tu_2_dong, xoa_n_dong_cuoi,
                                    xoa_n_dong_cuoi_sua_sequence)}


def can_thiep(tep_db: str, kieu: str, seed: int) -> tuple[str, set]:
    """Can thiệp tại chỗ vào bản sao `tep_db`. Vị trí ngẫu nhiên, tất định theo (kiểu, seed)."""
    conn = sqlite3.connect(tep_db)
    try:
        mo_ta, dung = CAC_KIEU[kieu](conn, random.Random(f"{kieu}/{seed}"))
        conn.commit()
    finally:
        conn.close()
    return mo_ta, dung


def cham(kiem_tra: dict, dung: set) -> dict:
    """verify_audit_chain -> có phát hiện, có chỉ đúng dòng không."""
    phat_hien = not kiem_tra["ok"]
    return {"phat_hien": phat_hien, "dong_loi": kiem_tra["dong_loi"] if phat_hien else "",
            "dung_dong": phat_hien and kiem_tra["dong_loi"] in dung, "dong_dung": "|".join(map(str, sorted(dung))),
            "ly_do": kiem_tra["ly_do"]}
