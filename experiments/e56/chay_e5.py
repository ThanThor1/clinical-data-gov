"""
E5 - Chi phí quản trị: PostgreSQL + governance-api là tiến trình riêng gọi qua HTTP, dữ liệu gốc.

    KD        khởi động (chạy đầy đủ, ghi lại nhưng phân tích BỎ): JVM, bộ nhớ đệm, kết nối
    F1..F3    chạy đầy đủ: xóa standardized / AI-ready / metadata DB trước mỗi lần (không tính giờ)
    T1..T3    tăng dần: đúng 1 viện (cỡ trung vị) gửi lại đợt 3 hợp lệ
Bị ngắt rồi chạy tiếp thì JVM mới lại lạnh: chạy thêm một lần khởi động không ghi CSV trước đơn vị đo đầu tiên.
"""

import os
import time

from experiments.chung.moi_truong import DOT_3, MoiTruong
from experiments.e56 import do_buoc

SO_LAN = 3
SEED = 42


def doc_db(url: str) -> dict:
    """{"tong": pg_database_size, "bang": {bảng: byte kể cả chỉ mục + TOAST}, "max_su_kien": id sự kiện OpenLineage}."""
    import psycopg

    with psycopg.connect(url, autocommit=True) as kn:
        tong = kn.execute("SELECT pg_database_size(current_database())").fetchone()[0]
        bang = dict(kn.execute("SELECT relname, pg_total_relation_size(oid) FROM pg_class WHERE relkind = 'r' "
                               "AND relnamespace = 'public'::regnamespace").fetchall())
        ma = kn.execute("SELECT COALESCE(MAX(id), 0) FROM openlineage_events").fetchone()[0]
    return {"tong": int(tong), "bang": {k: int(v) for k, v in bang.items()}, "max_su_kien": int(ma)}


def doc_openlineage(url: str, sau_id: int, on_dinh: int = 3, toi_da: int = 30) -> dict:
    """
    Sự kiện OpenLineage Spark gửi thẳng tới API sau mốc: số sự kiện, byte payload. Listener gửi bất đồng bộ -> chờ tới khi
    số sự kiện đứng yên `on_dinh` giây. payload là JSON do API ghi lại (có thể lệch vài % so với byte trên đường truyền).
    """
    import psycopg

    truoc, yen = None, 0
    with psycopg.connect(url, autocommit=True) as kn:
        for _ in range(toi_da):
            nay = kn.execute("SELECT COUNT(*), COALESCE(SUM(octet_length(payload)), 0) FROM openlineage_events "
                             "WHERE id > %s", (sau_id,)).fetchone()
            yen = yen + 1 if nay == truoc else 0
            if yen >= on_dinh:
                break
            truoc = nay
            time.sleep(1)
    return {"so_su_kien_openlineage": int(nay[0]), "byte_openlineage": int(nay[1])}


def doc_kiem_toan() -> dict:
    """Bộ đếm ghi sổ kiểm toán phía API (chỉ API do harness mở mới có)."""
    import httpx

    r = httpx.get(f"{os.environ['GOVERNANCE_API_URL']}/_tn/kiem_toan", timeout=30)
    r.raise_for_status()
    return r.json()


def do_mot_lan(mt, ma: str, loai: str, vien: str = "") -> dict:
    """Chạy một lần có đo đủ các mặt. Trả về {tên CSV: [dòng]}. Mọi phép đọc thêm nằm NGOÀI khoảng tính giờ."""
    mt.spark()                                      # khởi động Spark trước: sự kiện khởi động không lẫn vào lần chạy
    raw = do_buoc.byte_raw(mt.raw)
    byte_moi = sum(b for t, b in raw.items() if not vien or t.startswith(f"hospital_{vien}/{DOT_3}/"))
    db0, kt0 = doc_db(mt.db), doc_kiem_toan()
    kq, do = do_buoc.chay_co_do(mt, f"E5 {ma} ({loai})")
    kt1 = doc_kiem_toan()
    ol = doc_openlineage(mt.db, db0["max_su_kien"])
    db1 = doc_db(mt.db)
    if vien and kq["standardize"]["dung_lai"] != [vien]:
        raise RuntimeError(f"{ma}: phải dựng lại đúng viện {vien}, thực tế {kq['standardize']['dung_lai']}")
    chung = {"lan_chay": ma, "loai": loai}
    dong = {**chung, "run_id": kq["run_id"], "trang_thai_run": mt.trang_thai_run(kq["run_id"]), "vien": vien,
            **do_buoc.thong_ke_lo(kq["run_id"]), "giay_mt_chay": round(kq["giay"], 3), **do.tom_tat(),
            "kiem_toan_so_lan": kt1["so_lan"] - kt0["so_lan"], "kiem_toan_giay": round(kt1["giay"] - kt0["giay"], 3),
            **ol, "byte_raw": sum(raw.values()), "byte_raw_moi": byte_moi,
            "db_truoc": db0["tong"], "db_sau": db1["tong"], "db_tang": db1["tong"] - db0["tong"]}
    bang_db = [{**chung, "bang": b, "byte_truoc": db0["bang"].get(b, 0), "byte_sau": s,
                "byte_tang": s - db0["bang"].get(b, 0)} for b, s in sorted(db1["bang"].items(), key=lambda x: -x[1])]
    return {"E5_lan_chay.csv": [dong], "E5_buoc.csv": [{**chung, **d} for d in do.dong_buoc()],
            "E5_api.csv": [{**chung, **d} for d in do.dong_api()], "E5_db.csv": bang_db}


def ke_hoach(thu_nhanh: bool) -> list[str]:
    n = 1 if thu_nhanh else SO_LAN
    return ["KD"] + [f"F{i}" for i in range(1, n + 1)] + [f"T{i}" for i in range(1, n + 1)]


def chon_vien() -> str:
    """Viện eICU cỡ trung vị có đợt 3 (như phần hiệu chỉnh của E1)."""
    from pipeline import inject_errors

    xep = [v for v in inject_errors.xep_hang_vien() if inject_errors.get_batch_3_dir(v)]
    return xep[len(xep) // 2]


def chay(khung, thu_nhanh: bool, **_) -> None:
    mt = MoiTruong("nhanh_e5" if thu_nhanh else "e5", "pg", tep_log=khung.duong("chay.log"))
    khung.khoi_phuc = lambda: mt.khoi_phuc(tat_ca=True)
    khung.dat_ke_hoach(ke_hoach(thu_nhanh))
    nong, so_lan_thu = [], [0]

    def day_du(ma: str, loai: str) -> dict:
        if loai != "khoi_dong":
            lam_nong()
        mt.khoi_phuc()
        mt.lam_moi_dau_ra()
        kq = do_mot_lan(mt, ma, loai)
        nong.append(ma)
        return kq

    def lam_nong() -> None:
        if not nong:
            khung.nhat_ky("Tiến trình mới (JVM lạnh): chạy thêm một lần khởi động, không ghi vào CSV")
            mt.khoi_phuc()
            mt.lam_moi_dau_ra()
            do_buoc.chay_co_do(mt, "E5 khởi động lại sau khi bị ngắt (không ghi)")
            nong.append("lam_nong")

    def tang_dan(ma: str) -> dict:
        lam_nong()
        vien = chon_vien()
        mt.khoi_phuc()
        # Mỗi lần thử một seed khác: cùng seed thì checksum trùng lần thử trước, hồ sơ đã lưu được dùng lại -> đo thiếu
        so_lan_thu[0] += 1
        mt.gui_lai_hop_le(vien, SEED * 1000 + int(ma[1:]) * 100 + so_lan_thu[0])
        return do_mot_lan(mt, ma, "tang_dan", vien)

    try:
        moi = mt.chuan_bi(mt.vien_thu_nhanh() if thu_nhanh else None)
        khung.nhat_ky("Dựng môi trường mới (raw + metadata DB sạch)" if moi else "Dùng tiếp môi trường của lần trước")
        khung.nhat_ky(f"Khởi động: khôi phục {', '.join(mt.khoi_phuc(tat_ca=True)) or 'không viện nào'}")
        for ma in ke_hoach(thu_nhanh):
            if ma == "KD":
                khung.chay_don_vi(ma, lambda: day_du("KD", "khoi_dong"))
            elif ma[0] == "F":
                khung.chay_don_vi(ma, lambda ma=ma: day_du(ma, "day_du"))
            else:
                khung.chay_don_vi(ma, lambda ma=ma: tang_dan(ma))
        khung.nhat_ky(f"Kết thúc: khôi phục {', '.join(mt.khoi_phuc(tat_ca=True)) or 'không viện nào'}")
    finally:
        mt.ket_thuc()
