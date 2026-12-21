"""
Khung chạy chung: ghi CSV bền (append + flush + fsync), tiến độ, chạy tiếp, thử lại, nhật ký.

Đơn vị = phần công việc nhỏ nhất được làm lại trọn vẹn (một lần chạy có tiêm lỗi; hoặc cặp lỗi code + chạy sửa). Mọi dòng
CSV mang cột `don_vi`. Thứ tự ghi: dòng CSV trước, rồi mới đánh dấu XONG trong tien_do.json. Khi chạy lại: đơn vị XONG /
THAT_BAI được bỏ qua; đơn vị dở (có dòng CSV nhưng chưa có trong tien_do.json) bị xóa dòng rồi chạy lại.
"""

import csv
import json
import os
import time
import traceback
from typing import Callable, Optional

XONG, THAT_BAI = "XONG", "THAT_BAI"


def _ghi_ben(duong_dan: str, noi_dung: str) -> None:
    """Ghi đè nguyên tử: tệp tạm + fsync + rename."""
    os.makedirs(os.path.dirname(duong_dan), exist_ok=True)
    tam = duong_dan + ".tam"
    with open(tam, "w", encoding="utf-8", newline="") as f:
        f.write(noi_dung)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tam, duong_dan)


def ghi_json(duong_dan: str, du_lieu) -> None:
    _ghi_ben(duong_dan, json.dumps(du_lieu, ensure_ascii=False, indent=2, default=str) + "\n")


def doc_json(duong_dan: str, mac_dinh=None):
    try:
        with open(duong_dan, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return mac_dinh


def doc_csv(duong_dan: str) -> list[dict]:
    """Các dòng CSV (chuỗi). Bỏ dòng cuối bị cắt dở (mất điện / kill giữa lúc ghi)."""
    if not os.path.exists(duong_dan):
        return []
    with open(duong_dan, encoding="utf-8", newline="") as f:
        doc = csv.reader(f)
        tieu_de = next(doc, None)
        if not tieu_de:
            return []
        return [dict(zip(tieu_de, d)) for d in doc if len(d) == len(tieu_de)]


def ghi_csv(duong_dan: str, cac_dong: list[dict], cot: Optional[list[str]] = None) -> None:
    """Ghi (đè) cả tệp CSV một cách nguyên tử."""
    import io

    cot = cot or (list(cac_dong[0]) if cac_dong else [])
    bo_dem = io.StringIO()
    ghi = csv.DictWriter(bo_dem, fieldnames=cot, lineterminator="\n")
    ghi.writeheader()
    ghi.writerows(cac_dong)
    _ghi_ben(duong_dan, bo_dem.getvalue())


def them_dong(duong_dan: str, cac_dong: list[dict]) -> None:
    """Nối dòng vào CSV, flush + fsync. Tệp chưa có -> ghi tiêu đề; tiêu đề khác -> ValueError (không lặng lẽ lệch cột)."""
    if not cac_dong:
        return
    cot = list(cac_dong[0])
    os.makedirs(os.path.dirname(duong_dan), exist_ok=True)
    moi = not os.path.exists(duong_dan) or os.path.getsize(duong_dan) == 0
    if not moi:
        with open(duong_dan, encoding="utf-8", newline="") as f:
            co = next(csv.reader(f))
        if co != cot:
            raise ValueError(f"{duong_dan}: tiêu đề {co} khác dòng mới {cot}")
        with open(duong_dan, "rb+") as f:                      # dòng cuối bị cắt dở: xuống dòng trước khi nối
            f.seek(-1, os.SEEK_END)
            if f.read(1) != b"\n":
                f.write(b"\n")
    with open(duong_dan, "a", encoding="utf-8", newline="") as f:
        ghi = csv.DictWriter(f, fieldnames=cot, lineterminator="\n")
        if moi:
            ghi.writeheader()
        ghi.writerows(cac_dong)
        f.flush()
        os.fsync(f.fileno())


def xoa_dong_don_vi(duong_dan: str, don_vi: str) -> int:
    """Xóa các dòng của một đơn vị (và dòng bị cắt dở). Trả về số dòng đã xóa."""
    if not os.path.exists(duong_dan):
        return 0
    with open(duong_dan, encoding="utf-8", newline="") as f:
        cot = next(csv.reader(f), [])
    dong = doc_csv(duong_dan)
    giu = [d for d in dong if d.get("don_vi") != don_vi]
    if len(giu) != len(dong):
        ghi_csv(duong_dan, giu, cot)
    return len(dong) - len(giu)


class Khung:
    """Tiến độ + CSV + nhật ký của một thực nghiệm, trong thư mục kết quả `thu_muc`."""

    def __init__(self, tn: str, thu_muc: str, khoi_phuc: Optional[Callable[[], list]] = None):
        self.tn, self.thu_muc = tn, thu_muc
        os.makedirs(thu_muc, exist_ok=True)
        self.tep_tien_do = self.duong("tien_do.json")
        self.tien_do = doc_json(self.tep_tien_do) or {"tn": tn, "ke_hoach": [], "don_vi": {}}
        self.khoi_phuc = khoi_phuc or (lambda: [])

    def duong(self, ten: str) -> str:
        return os.path.join(self.thu_muc, ten)

    # ----- nhật ký -----
    def nhat_ky(self, noi_dung: str) -> None:
        """Một dòng vào nhat_ky.md (được push) và in ra."""
        moi = not os.path.exists(self.duong("nhat_ky.md"))
        with open(self.duong("nhat_ky.md"), "a", encoding="utf-8") as f:
            if moi:
                f.write(f"# Nhật ký thực nghiệm {self.tn}\n\n")
            f.write(f"- {time.strftime('%Y-%m-%d %H:%M:%S')} - {' '.join(str(noi_dung).split())}\n")
            f.flush()
            os.fsync(f.fileno())
        print(f"[nhật ký] {noi_dung}", flush=True)

    # ----- tiến độ -----
    def luu_tien_do(self) -> None:
        self.tien_do["cap_nhat"] = time.strftime("%Y-%m-%d %H:%M:%S")
        ghi_json(self.tep_tien_do, self.tien_do)

    def dat_ke_hoach(self, cac_don_vi: list[str]) -> None:
        """Danh sách đơn vị dự kiến (nối thêm, giữ thứ tự cũ) để --tien-do tính phần còn lại."""
        cu = self.tien_do["ke_hoach"]
        self.tien_do["ke_hoach"] = cu + [d for d in cac_don_vi if d not in set(cu)]
        self.luu_tien_do()

    def trang_thai(self, don_vi: str) -> Optional[str]:
        return (self.tien_do["don_vi"].get(don_vi) or {}).get("trang_thai")

    def da_xong(self, don_vi: str) -> bool:
        return self.trang_thai(don_vi) in (XONG, THAT_BAI)

    def bo_that_bai(self, *cac_don_vi: str) -> None:
        """Cho chạy lại các đơn vị NỀN đã THAT_BAI (vd. MinIO chưa bật): hỏng nền thì cả thực nghiệm không chạy được."""
        for d in cac_don_vi:
            if self.trang_thai(d) == THAT_BAI:
                del self.tien_do["don_vi"][d]
                self.luu_tien_do()
                self.nhat_ky(f"{d}: lần trước THAT_BAI, là đơn vị nền nên chạy lại")

    def _danh_dau(self, don_vi: str, trang_thai: str, giay: float, **them) -> None:
        self.tien_do["don_vi"][don_vi] = {"trang_thai": trang_thai, "giay": round(giay, 1), **them}
        if don_vi not in self.tien_do["ke_hoach"]:
            self.tien_do["ke_hoach"].append(don_vi)
        self.luu_tien_do()

    def _cac_csv(self) -> list[str]:
        return [self.duong(t) for t in sorted(os.listdir(self.thu_muc)) if t.endswith(".csv")]

    def don_dong_do_dang(self, don_vi: str) -> int:
        return sum(xoa_dong_don_vi(t, don_vi) for t in self._cac_csv())

    def chay_don_vi(self, don_vi: str, ham: Callable[[], dict]) -> bool:
        """
        Chạy `ham` (trả về {tên tệp CSV: [dòng]}; None = không có dòng) một lần cho đơn vị này. Lỗi -> ghi nhật ký, khôi phục,
        thử lại 1 lần; vẫn lỗi -> THAT_BAI, trả False và chương trình chạy tiếp phần sau.
        """
        if self.da_xong(don_vi):
            return self.trang_thai(don_vi) == XONG
        bo = self.don_dong_do_dang(don_vi)
        if bo:
            self.nhat_ky(f"{don_vi}: lần trước dở dang, đã xóa {bo} dòng CSV và chạy lại")
        loi_cuoi = ""
        for lan in (1, 2):
            dau = time.perf_counter()
            try:
                print(f"\n=== {self.tn} {don_vi} (lần thử {lan}) ===", flush=True)
                ket_qua = ham() or {}
                for ten, dong in ket_qua.items():
                    them_dong(self.duong(ten), [{"don_vi": don_vi, **d} for d in dong])
                self._danh_dau(don_vi, XONG, time.perf_counter() - dau, lan_thu=lan)
                return True
            except Exception as loi:
                loi_cuoi = f"{type(loi).__name__}: {str(loi).splitlines()[0][:300] if str(loi) else ''}"
                traceback.print_exc()
                self.don_dong_do_dang(don_vi)
                self.nhat_ky(f"{don_vi}: LỖI lần thử {lan}: {loi_cuoi}")
                try:
                    self.nhat_ky(f"{don_vi}: khôi phục sau lỗi: {self.khoi_phuc() or 'không viện nào'}")
                except Exception as loi_kp:
                    self.nhat_ky(f"{don_vi}: khôi phục cũng lỗi: {type(loi_kp).__name__}: {loi_kp}")
        self._danh_dau(don_vi, THAT_BAI, time.perf_counter() - dau, loi=loi_cuoi)
        self.nhat_ky(f"{don_vi}: THAT_BAI sau 2 lần thử, chạy tiếp phần sau")
        return False

    def tom_tat_tien_do(self) -> dict:
        return tinh_tien_do(self.tien_do)


def tinh_tien_do(tien_do: dict) -> dict:
    """{xong, that_bai, tong, tb_giay, con_lai_giay} từ nội dung tien_do.json."""
    dv = tien_do.get("don_vi", {})
    tong = len(tien_do.get("ke_hoach", []))
    xong = [d for d in dv.values() if d["trang_thai"] == XONG]
    hong = sum(d["trang_thai"] == THAT_BAI for d in dv.values())
    tb = sum(d["giay"] for d in xong) / len(xong) if xong else None
    con = max(tong - len(dv), 0)
    return {"xong": len(xong), "that_bai": hong, "tong": tong, "tb_giay": None if tb is None else round(tb, 1),
            "con_lai_giay": None if tb is None else round(tb * con)}
