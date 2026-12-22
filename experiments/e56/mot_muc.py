"""
E6: một (mức, lần) trong MỘT tiến trình riêng (một môi trường, một JVM). Do chay_e6 gọi:

    python -m experiments.e56.mot_muc --viec do  --muc x5 --lan 1 --ket-qua kq.json --log chay.log [--thu-nhanh]
    python -m experiments.e56.mot_muc --viec xoa --moi-truong e6_x5

Các mức:
    core<n>               MẶC ĐỊNH (strong scaling): dữ liệu gốc 187 viện, Spark local[n], JVM mới, chạy đầy đủ một lần
                          (JVM LẠNH như nhau ở mọi mức; thời gian khởi động Spark không tính)
    x<k>, v<n>            TÙY CHỌN (--muc): nhân bản dữ liệu, như core<n> nhưng local[*]
    td<p>                 TÙY CHỌN (--muc; tăng dần đã đo ở E5): dựng metadata DB / đầu ra sạch -> cất đợt 3 của m viện -> chạy (không tính giờ, làm nóng JVM) -> trả
                          đợt 3 -> chạy (tính giờ). Đợt 3 của lần tính giờ là lô MỚI thật: chưa có hồ sơ nào lưu sẵn.
    td_day_du             mốc so sánh của td: làm nóng bằng một lần chạy đầy đủ rồi tính giờ một lần chạy đầy đủ nữa
"""

import argparse
import contextlib
import os
import random
import re
import signal
import sys
import threading
import time
from dataclasses import dataclass

from experiments.chung import duong_dan as dd
from experiments.chung.khung import ghi_json
from experiments.chung.moi_truong import DOT_3, STAGING_GOC, MoiTruong

SO_VIEN_EICU = 186
MAU_MOI_TRUONG = re.compile(r"(nhanh_)?e6_([xv]\d+|td)")
SEED = 42


# ---------------------------------------------------------------------------
# Mức (thuần, không import pipeline)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Muc:
    ten: str
    loai: str          # x | v | core | td | td_day_du
    so: int            # k, số viện, số luồng, % viện
    du_lieu: str       # x<k> | v<n> | td: quyết định môi trường và staging
    nhanh: bool = False

    @property
    def he_so(self) -> int:
        return 1 if self.du_lieu == "td" else (int(self.du_lieu[1:]) if self.du_lieu[0] == "x"
                                               else int(self.du_lieu[1:]) // SO_VIEN_EICU)

    @property
    def moi_truong(self) -> str:
        return f"{'nhanh_' if self.nhanh else ''}e6_{self.du_lieu}"

    @property
    def staging(self) -> str | None:
        """Thư mục staging nhân bản; None = dùng thẳng staging gốc."""
        if self.he_so == 1:
            return None
        return os.path.join(dd.LAM_VIEC, f"staging_{'nhanh_' if self.nhanh else ''}{self.du_lieu}")

    @property
    def spark_master(self) -> str | None:
        return f"local[{self.so}]" if self.loai == "core" else None


def doc_muc(ten: str, nhanh: bool = False) -> Muc:
    """'core4' -> Muc. core* chạy trên dữ liệu gốc (môi trường e6_x1, không nhân bản). Tên sai -> ValueError."""
    ten = ten.strip()
    if ten == "td_day_du":
        return Muc(ten, "td_day_du", 100, "td", nhanh)
    m = re.fullmatch(r"(x|v|core|td)([1-9]\d*)", ten)
    if not m:
        raise ValueError(f"Mức '{ten}' không hợp lệ (vd. x5, v372, core4, td10)")
    loai, so = m.group(1), int(m.group(2))
    if loai == "v" and (so % SO_VIEN_EICU or so == SO_VIEN_EICU):
        raise ValueError(f"Mức '{ten}': số viện phải là bội của {SO_VIEN_EICU} (v372, v744)")
    if loai == "td" and so > 100:
        raise ValueError(f"Mức '{ten}': phần trăm viện phải trong 1..100")
    du_lieu = {"core": "x1", "td": "td"}.get(loai, ten)
    return Muc(ten, loai, so, du_lieu, nhanh)


def so_vien_td(phan_tram: int, tong: int) -> int:
    """td1 = đúng 1 viện; còn lại = % số viện có đợt 3, làm tròn, ít nhất 1."""
    return 1 if phan_tram == 1 else min(tong, max(1, round(tong * phan_tram / 100)))


def chon_vien_td(cac_vien: list[str], phan_tram: int, seed: int = SEED) -> list[str]:
    """
    Các viện có đợt mới: thứ tự ngẫu nhiên cố định nên mức nhỏ nằm trong mức lớn. Viện không phải eICU (c2012, 4.000 lượt =
    hơn nửa số bệnh nhân) xếp cuối: chỉ có mặt ở td100, nếu không một viện quyết định cả phép đo.
    """
    so = sorted((v for v in cac_vien if v.isdigit()), key=int)
    random.Random(seed).shuffle(so)
    thu_tu = so + sorted(v for v in cac_vien if not v.isdigit())
    return thu_tu[:so_vien_td(phan_tram, len(thu_tu))]


# ---------------------------------------------------------------------------
# RAM
# ---------------------------------------------------------------------------

class LayMauRam:
    """
    Lấy mẫu RSS của cây tiến trình mỗi `chu_ky` giây: python (tiến trình này), jvm, api, khac (worker PySpark...). MinIO và
    PostgreSQL chạy trong Docker, KHÔNG nằm trong số này. Cộng RSS đếm trùng trang nhớ dùng chung giữa các tiến trình.
    """
    PHAN = ("python", "jvm", "api", "khac")

    def __init__(self, pid_api: int | None = None, chu_ky: float = 0.5):
        self.pid_api, self.chu_ky = pid_api, chu_ky
        self.dinh = {"tong": 0, **{p: 0 for p in self.PHAN}}
        self.so_mau = 0
        self._dung = threading.Event()

    def mau(self) -> dict:
        import psutil

        goc = psutil.Process()
        cua_api = set()
        if self.pid_api:
            with contextlib.suppress(psutil.Error):
                cua_api = {self.pid_api} | {c.pid for c in psutil.Process(self.pid_api).children(recursive=True)}
        ra = {p: 0 for p in self.PHAN}
        for tt in [goc, *goc.children(recursive=True)]:
            with contextlib.suppress(psutil.Error):
                phan = ("python" if tt.pid == goc.pid else "api" if tt.pid in cua_api
                        else "jvm" if tt.name().startswith("java") else "khac")
                ra[phan] += tt.memory_info().rss
        return ra

    def ghi(self, mau: dict) -> None:
        self.so_mau += 1
        for p in self.PHAN:
            self.dinh[p] = max(self.dinh[p], mau[p])
        self.dinh["tong"] = max(self.dinh["tong"], sum(mau.values()))      # đỉnh của TỔNG, không phải tổng các đỉnh

    def _vong(self) -> None:
        while not self._dung.is_set():
            self.ghi(self.mau())
            self._dung.wait(self.chu_ky)

    def __enter__(self):
        self._luong = threading.Thread(target=self._vong, daemon=True)
        self._luong.start()
        return self

    def __exit__(self, *_):
        self._dung.set()
        self._luong.join(timeout=10)

    def mb(self) -> dict:
        return {f"ram_{k}_mb": round(v / 1024 ** 2) for k, v in self.dinh.items()}


# ---------------------------------------------------------------------------
# Một lần đo (trong tiến trình con)
# ---------------------------------------------------------------------------

def _do(mt, muc: Muc, lan: int) -> tuple:
    """(kết quả pipeline, DoDac, {ram_*_mb}): chạy tính giờ + lấy mẫu RAM. Spark khởi động trước nên không lẫn vào thời gian."""
    from experiments.e56 import do_buoc

    mt.spark()
    with LayMauRam(mt.tien_trinh_api.pid) as ram:
        kq, do = do_buoc.chay_co_do(mt, f"E6 {muc.ten} lần {lan}", **({"cho_phep_chan": True} if muc.he_so > 1 else {}))
    if ram.so_mau == 0:
        raise RuntimeError("Không lấy được mẫu RAM nào")
    return kq, do, ram.mb()


def do_muc(mt, muc: Muc, lan: int, thu_nhanh: bool) -> dict:
    """{"lan_chay": dòng, "buoc": [dòng]} của một (mức, lần)."""
    import lake

    from experiments.e56 import do_buoc, nhan_ban
    from experiments.e56.cat_dot3 import CatDot3

    cat = CatDot3(mt.raw, lake.join(mt.kho, "_cat_dot3"))
    if muc.du_lieu == "td":                          # trước mọi việc khác: lần trước có thể bị kill lúc đang cất
        tra = cat.tra_het()
        if tra:
            print(f"Trả lại đợt 3 đang cất từ lần trước: {', '.join(tra)}", flush=True)
    vien_nhanh = mt.vien_thu_nhanh() if thu_nhanh else None
    if muc.staging:
        mt.tao_staging_goc()
        nhan_ban.nhan_ban(STAGING_GOC, muc.staging, muc.he_so, muc.du_lieu[0], vien_nhanh)
        vien_nhanh = None                            # staging nhân bản đã chỉ gồm các viện này
    if not mt.chuan_bi(vien_nhanh):
        mt.lam_moi_dau_ra()                          # cũng đăng ký lại mọi tệp raw, kể cả đợt 3 sắp cất

    chon: list[str] = []
    if muc.loai == "td_day_du":
        do_buoc.chay_co_do(mt, f"E6 {muc.ten} lần {lan}: làm nóng, không tính giờ")
        mt.lam_moi_dau_ra()
    elif muc.loai == "td":
        chon = chon_vien_td(cat.cac_vien_co_dot(), muc.so)
        try:
            cat.cat(chon)
            do_buoc.chay_co_do(mt, f"E6 {muc.ten} lần {lan}: chưa có đợt 3 của {len(chon)} viện, không tính giờ")
        finally:
            cat.tra_het()
    kq, do, ram = _do(mt, muc, lan)
    dung_lai = kq["standardize"]["dung_lai"]
    if muc.loai == "td" and (not isinstance(dung_lai, list) or set(dung_lai) != set(chon)):
        raise RuntimeError(f"{muc.ten}: phải dựng lại đúng {len(chon)} viện có đợt mới, thực tế {str(dung_lai)[:200]}")

    raw = do_buoc.byte_raw(mt.raw)
    lo_moi = _lo_moi(kq["run_id"], chon, raw) if muc.loai == "td" else {"so_dong_moi": "", "byte_moi": ""}
    chung = {"muc": muc.ten, "lan": lan}
    dong = {**chung, "loai": muc.loai, "du_lieu": muc.du_lieu, "he_so": muc.he_so,
            "so_luong_spark": int(mt.spark().sparkContext.defaultParallelism),
            "jvm": "nong" if muc.du_lieu == "td" else "lanh", "run_id": kq["run_id"],
            "trang_thai_run": mt.trang_thai_run(kq["run_id"]), **do_buoc.thong_ke_lo(kq["run_id"]),
            "bang_ai_khong_ghi": "|".join(kq.get("bang_ai_khong_ghi", [])), "ly_do_khong_ghi": _ly_do_chan(kq),
            "byte_raw": sum(raw.values()), "so_vien_co_dot_moi": len(chon) if chon else "",
            "so_vien_dung_lai": len(dung_lai) if isinstance(dung_lai, list) else str(dung_lai), **lo_moi,
            **do.tom_tat(), **ram}
    return {"lan_chay": dong, "buoc": [{**chung, **d} for d in do.dong_buoc()]}


def _ly_do_chan(kq: dict) -> str:
    """Vi phạm chặn mức bảng (gate3, so lệch) của lần chạy khi có bảng AI-ready không được ghi."""
    if not kq.get("bang_ai_khong_ghi"):
        return ""
    from governance_client.vi_pham import get_violations

    ds = [" ".join(v["details"].split()) for v in get_violations(run_id=kq["run_id"], severity="BREAKING") if not v["batch"]]
    return f"{len(ds)} vi phạm: " + " || ".join(ds[:3])[:600]


def _lo_moi(run_id: str, chon: list[str], raw: dict) -> dict:
    """Khối lượng thật của các đợt mới: % viện không nói lên % dữ liệu."""
    from governance_client import provenance

    lo = {f"hospital_{v}/{DOT_3}" for v in chon}
    return {"so_dong_moi": sum(int(b["row_count"]) for b in provenance.get_batches(run_id) if b["batch"] in lo),
            "byte_moi": sum(b for t, b in raw.items() if t.rsplit("/", 1)[0] in lo)}


# ---------------------------------------------------------------------------
# Vòng đời tiến trình con
# ---------------------------------------------------------------------------

_DANG_DON = threading.Event()


def _nhan_tin_hieu(so, _khung):
    if not _DANG_DON.is_set():                       # đang dọn (trả đợt 3, dừng Spark / API) thì để dọn cho xong
        _DANG_DON.set()
        raise SystemExit(128 + so)


def _chet_theo_cha() -> None:
    """Linux: cha chết (kể cả SIGKILL) -> tiến trình này nhận SIGTERM, không chạy mồ côi."""
    with contextlib.suppress(OSError, AttributeError):
        import ctypes

        ctypes.CDLL("libc.so.6", use_errno=True).prctl(1, signal.SIGTERM)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="E6: một (mức, lần), do chay_e6 gọi")
    p.add_argument("--viec", choices=("do", "xoa"), required=True)
    p.add_argument("--muc")
    p.add_argument("--lan", type=int, default=1)
    p.add_argument("--ket-qua")
    p.add_argument("--log")
    p.add_argument("--moi-truong")
    p.add_argument("--thu-nhanh", action="store_true")
    a = p.parse_args(argv)
    if a.viec == "xoa" and not MAU_MOI_TRUONG.fullmatch(a.moi_truong or ""):
        raise SystemExit(f"'{a.moi_truong}' không phải môi trường của E6, không xóa")
    _chet_theo_cha()
    signal.signal(signal.SIGTERM, _nhan_tin_hieu)

    if a.viec == "xoa":
        MoiTruong(a.moi_truong, "pg").xoa_het()
        return 0

    muc = doc_muc(a.muc, a.thu_nhanh)
    mt = MoiTruong(muc.moi_truong, "pg", spark_master=muc.spark_master, tep_log=a.log, staging=muc.staging)
    dau = time.perf_counter()
    try:
        kq = do_muc(mt, muc, a.lan, a.thu_nhanh)
        ghi_json(a.ket_qua, kq)
    finally:
        _DANG_DON.set()
        try:
            mt.dung_spark()                          # bị ngắt giữa một lệnh gọi JVM thì có thể lỗi: vẫn phải dừng API
        finally:
            mt.dong_api()
    print(f"{muc.ten} lần {a.lan}: {kq['lan_chay']['tong_giay']} s tính giờ, cả tiến trình {time.perf_counter() - dau:.0f} s",
          flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
