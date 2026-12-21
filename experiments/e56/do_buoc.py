"""
Đo một lần chạy pipeline theo bước và theo lời gọi governance-api, bằng cách bọc hàm LÚC CHẠY (không sửa mã nguồn).

Đồng hồ ĐỘC QUYỀN: mỗi khoảnh khắc thuộc đúng một bước - bước trong cùng đang mở. Bước lồng nhau không tính hai lần, nên
tổng các bước + 'khac' = tổng thời gian của chay_mot_lan (đẳng thức theo cách tính, không phải ước lượng).

T_gov đo riêng, chéo với bước: mỗi lời gọi ket_noi._gui (đi - về qua HTTP, đo ở phía client) được ghi vào bước đang mở lúc đó.

Spark LƯỜI: phép biến đổi chỉ chạy khi có action, thời gian rơi vào bước chứa action chứ không vào bước viết phép biến đổi:
    ho_so       collect() của profile_spark trên CSV raw: đọc CSV + tính hồ sơ mọi lô. Hoàn toàn là việc quản trị.
    ho_so_std   collect() của profile_spark trên bảng standardized sắp ghi. Đây là action ĐẦU TIÊN trên bảng đã cache(),
                nên gồm cả đọc CSV + chuẩn hóa + join. Không tách được nếu không thêm action vào pipeline -> bước LẪN.
    ho_so_ai    tương tự cho bảng AI-ready: gồm cả join, giả danh HMAC, tính BMI. Bước LẪN.
    chuan_hoa   dựng kế hoạch, ghi Delta (đọc từ cache, shuffle, Parquet), đếm ô bị làm sạch (2 action, đọc lại CSV).
    ai_ready    đọc bảng Delta, dựng kế hoạch, ghi Delta, đọc lại encounters bằng pandas.
    gate3       mọi action của tinh_thong_ke (bảng AI-ready đã cache + đọc bảng standardized từ Delta) + readiness.check.
"""

import functools
import importlib
import threading
import time
from collections import defaultdict
from contextlib import contextmanager

KHAC = "khac"
# mã bước -> (tên hiện trong báo cáo, loại): du_lieu = việc của pipeline dữ liệu; quan_tri = chỉ có vì quản trị;
# lan = không tách được hai loại (xem trên)
BUOC = {
    "ho_so": ("Lập hồ sơ lô raw", "quan_tri"),
    "gate12": ("Gate 1 + 2", "quan_tri"),
    "chuan_hoa": ("Chuẩn hóa (kế hoạch + ghi Delta)", "du_lieu"),
    "ho_so_std": ("Hồ sơ đầu ra standardized + tính lười của chuẩn hóa", "lan"),
    "ai_ready": ("Dựng AI-ready (kế hoạch + ghi Delta)", "du_lieu"),
    "ho_so_ai": ("Hồ sơ đầu ra AI-ready + tính lười của dựng bảng", "lan"),
    "gate3": ("Gate 3 (kể cả thống kê bằng Spark)", "quan_tri"),
    "so_lech": ("So lệch đầu ra", "quan_tri"),
    "provenance": ("Provenance (kể cả checksum)", "quan_tri"),
    "lineage": ("Lineage (kể cả chờ sự kiện)", "quan_tri"),
    "catalog_quyen": ("Catalog, quyền, hợp đồng", "quan_tri"),
    KHAC: ("Phần khác", "du_lieu"),
}

_S, _B, _R = "pipeline.standardize", "pipeline.build_ai_ready", "pipeline.run_pipeline"
_G = "governance_client."
# (module DÙNG hàm, tên hàm trong module đó, bước, các bước đang mở mà hàm này không được tách ra khỏi)
ANH_XA = [
    (_S, "ban_gui_moi_nhat", "catalog_quyen", ()),
    (_S, "file_checksum", "provenance", ()),
    (_S, "get_schema_approvals", "gate12", ()),
    (_S, "_ghi_lineage_truoc_cong", "lineage", ()),
    (_S, "_kiem_tra_nguon_va_quyen", "catalog_quyen", ()),
    (_S, "_lap_ho_so_moi_loai", "ho_so", ()),
    (_S, "_kiem_tra_cac_lo", "gate12", ()),
    (_S, "record_batch", "provenance", ()),
    (_S, "last_checksums", "provenance", ()),
    (_S, "_pham_vi_dung_lai", "provenance", ()),
    (_S, "_giu_nguyen", "provenance", ()),
    (_S, "_dung_bang_standardized", "chuan_hoa", ()),
    (_S, "_kiem_tra_va_ghi", "chuan_hoa", ()),
    (_S, "profile_spark", "ho_so_std", ("ho_so", "so_lech")),
    (_S, "kiem_tra_dau_ra", "so_lech", ()),
    (_S, "record_dataset_version", "provenance", ()),
    (_S, "register_standardized", "catalog_quyen", ()),
    (_B, "_tao_gold", "ai_ready", ()),
    (_B, "verify_input", "provenance", ()),
    (_B, "profile_spark", "ho_so_ai", ()),
    (_B, "check_pipeline_drift", "so_lech", ()),
    (_B, "check_readiness", "gate3", ()),
    (_B, "record_dataset_version", "provenance", ()),
    (_B, "register_dataset", "catalog_quyen", ()),
    (_R, "_lan_chay_tao_standardized", "provenance", ()),
    (_R, "update_affected_ai_tables", "lineage", ()),
    (_R, "reconcile_catalog", "catalog_quyen", ()),
    (_G + "provenance", "start_run", "provenance", ()),
    (_G + "provenance", "finish_run", "provenance", ()),
    (_G + "openlineage", "vi_tri", "lineage", ()),
    (_G + "openlineage", "thu_lineage", "lineage", ()),
    (_G + "kho", "_hoi_quyen", "catalog_quyen", ()),            # read_table_spark / write_table_spark / require_access
    (_G + "kho", "_bao_an_cot", "catalog_quyen", ()),
    (_G + "hop_dong", "_tai", "catalog_quyen", ()),             # tải hợp đồng / sổ nguồn (nhớ đệm 5 giây)
]


class DongHo:
    """Đồng hồ độc quyền theo ngăn xếp. Chỉ tính luồng đã gọi bat_dau(); luồng khác không làm lệch ngăn xếp."""

    def __init__(self, gio=time.perf_counter):
        self._gio = gio
        self._chong: list[str] = []
        self._luong = None
        self.giay: dict[str, float] = defaultdict(float)
        self.so_lan: dict[str, int] = defaultdict(int)
        self.tong = 0.0

    def dang_do(self) -> bool:
        return bool(self._chong) and threading.get_ident() == self._luong

    def buoc(self) -> str:
        return self._chong[-1]

    def _tinh(self) -> None:
        nay = self._gio()
        self.giay[self._chong[-1]] += nay - self._moc
        self.tong += nay - self._moc
        self._moc = nay

    def bat_dau(self) -> None:
        if self._chong:
            raise RuntimeError("đồng hồ đang chạy")
        self._luong, self._chong, self._moc = threading.get_ident(), [KHAC], self._gio()

    def ket_thuc(self) -> None:
        self._tinh()
        self._chong = []

    @contextmanager
    def do(self, buoc: str):
        self._tinh()
        self._chong.append(buoc)
        self.so_lan[buoc] += 1
        try:
            yield
        finally:
            self._tinh()
            self._chong.pop()


class DoDac:
    """Kết quả đo của MỘT lần chạy: đồng hồ theo bước + các lời gọi API theo (bước, thao tác)."""

    def __init__(self, gio=time.perf_counter):
        self.dong_ho = DongHo(gio)
        self._gio = gio
        self.api: dict[tuple, dict] = {}
        self._da_thay: list[tuple] = []

    # ----- bọc hàm -----
    def _boc(self, ham, buoc: str, giu_trong: tuple):
        dh = self.dong_ho

        @functools.wraps(ham)
        def do(*args, **kw):
            if not dh.dang_do() or dh.buoc() in giu_trong:
                return ham(*args, **kw)
            with dh.do(buoc):
                return ham(*args, **kw)
        return do

    def _boc_gui(self, gui):
        dh = self.dong_ho

        @functools.wraps(gui)
        def do(duong_dan, *args, **kw):
            if not dh.dang_do():
                return gui(duong_dan, *args, **kw)
            dau, phan_hoi = self._gio(), None
            try:
                phan_hoi = gui(duong_dan, *args, **kw)
                return phan_hoi
            finally:
                giay = self._gio() - dau
                o = self.api.setdefault((dh.buoc(), duong_dan.strip("/").replace("/", ".")),
                                        {"so_loi_goi": 0, "giay": 0.0, "byte_gui": 0, "byte_nhan": 0, "so_loi": 0})
                o["so_loi_goi"] += 1
                o["giay"] += giay
                if phan_hoi is not None:
                    o["byte_gui"] += len(phan_hoi.request.content)
                    o["byte_nhan"] += len(phan_hoi.content)
                o["so_loi"] += int(phan_hoi is None or phan_hoi.status_code >= 300)
        return do

    def _boc_ca_lan(self, chay_mot_lan):
        @functools.wraps(chay_mot_lan)
        def do(*args, **kw):
            self.dong_ho.bat_dau()
            try:
                return chay_mot_lan(*args, **kw)
            finally:
                self.dong_ho.ket_thuc()
        return do

    def _thay(self, mo_dun, ten: str, moi) -> None:
        self._da_thay.append((mo_dun, ten, getattr(mo_dun, ten)))
        setattr(mo_dun, ten, moi)

    def cai_dat(self) -> None:
        """Thay từng hàm ở đúng module DÙNG nó. Hàm bị đổi tên trong mã nguồn -> AttributeError ngay, không đo thiếu lặng lẽ."""
        try:
            for ten_mo_dun, ten, buoc, giu_trong in ANH_XA:
                mo_dun = importlib.import_module(ten_mo_dun)
                self._thay(mo_dun, ten, self._boc(getattr(mo_dun, ten), buoc, giu_trong))
            ket_noi = importlib.import_module("governance_client.ket_noi")
            self._thay(ket_noi, "_gui", self._boc_gui(ket_noi._gui))
            run_pipeline = importlib.import_module(_R)
            self._thay(run_pipeline, "chay_mot_lan", self._boc_ca_lan(run_pipeline.chay_mot_lan))
        except BaseException:
            self.go_bo()
            raise

    def go_bo(self) -> None:
        while self._da_thay:
            mo_dun, ten, goc = self._da_thay.pop()
            setattr(mo_dun, ten, goc)

    def __enter__(self):
        self.cai_dat()
        return self

    def __exit__(self, *_):
        self.go_bo()

    # ----- kết quả -----
    def _api_cua(self, buoc: str) -> float:
        return sum(o["giay"] for (b, _), o in self.api.items() if b == buoc)

    def dong_buoc(self) -> list[dict]:
        """Mỗi bước một dòng (kể cả bước không chạy = 0): thời gian độc quyền, phần nằm trong lời gọi API."""
        dong = []
        for ma, (ten, loai) in BUOC.items():
            giay, api = self.dong_ho.giay.get(ma, 0.0), self._api_cua(ma)
            dong.append({"buoc": ma, "ten_buoc": ten, "loai_buoc": loai, "giay": round(giay, 4),
                         "giay_trong_api": round(api, 4), "giay_ngoai_api": round(giay - api, 4),
                         "so_lan_vao": self.dong_ho.so_lan.get(ma, 0)})
        return dong

    def dong_api(self) -> list[dict]:
        return [{"thao_tac": tt, "buoc": b, "so_loi_goi": o["so_loi_goi"], "giay": round(o["giay"], 4),
                 "byte_gui": o["byte_gui"], "byte_nhan": o["byte_nhan"], "so_loi": o["so_loi"]}
                for (b, tt), o in sorted(self.api.items(), key=lambda x: -x[1]["giay"])]

    def tom_tat(self) -> dict:
        """
        T_gov, T_proc và chi phí quản trị PHÍA PIPELINE (có vì quản trị nhưng không nằm trong T_gov): cận dưới = phần ngoài
        API của các bước quan_tri; cận trên = thêm phần ngoài API của các bước lẫn (gồm cả việc xử lý dữ liệu thật).
        """
        tong, t_gov = self.dong_ho.tong, sum(o["giay"] for o in self.api.values())
        ngoai = {loai: sum(d["giay_ngoai_api"] for d in self.dong_buoc() if d["loai_buoc"] == loai)
                 for loai in ("quan_tri", "lan")}
        return {"tong_giay": round(tong, 3), "t_gov_giay": round(t_gov, 3), "t_proc_giay": round(tong - t_gov, 3),
                "gov_tren_proc": round(t_gov / (tong - t_gov), 4) if tong > t_gov else "",
                "qt_pipeline_duoi_giay": round(ngoai["quan_tri"], 3),
                "qt_pipeline_tren_giay": round(ngoai["quan_tri"] + ngoai["lan"], 3),
                "so_loi_goi_api": sum(o["so_loi_goi"] for o in self.api.values()),
                "byte_gui_api": sum(o["byte_gui"] for o in self.api.values()),
                "byte_nhan_api": sum(o["byte_nhan"] for o in self.api.values())}


# ---------------------------------------------------------------------------
# Chạy một lần có đo (cần Spark + dịch vụ), dùng chung cho E5 và E6
# ---------------------------------------------------------------------------

def chay_co_do(mt, ghi_chu: str, cho_phep_chan: bool = False) -> tuple[dict, DoDac]:
    """
    mt.chay() có đo. Spark phải khởi động xong trước để không lẫn vào phép đo khác. Thiếu bảng AI-ready -> RuntimeError, trừ khi
    cho_phep_chan (dữ liệu nhân bản của E6: gate3 có thể chặn vì lô lớn lên): khi đó tên bảng nằm ở kq["bang_ai_khong_ghi"].
    """
    mt.spark()
    with DoDac() as do:
        kq = mt.chay(ghi_chu)
    gold = kq.get("ai_gold") or {}
    thieu = [k for k in ("encounters", "vitals", "labs") if gold.get(k) is None]
    kq["bang_ai_khong_ghi"] = [f"ai_ready_{k}" for k in thieu]
    if thieu and not cho_phep_chan:
        raise RuntimeError(f"{ghi_chu}: lần chạy không ghi được bảng AI-ready {', '.join(thieu)}, thời gian không so được")
    return kq, do


def thong_ke_lo(run_id: str) -> dict:
    """Số viện, lô, dòng raw mà lần chạy thật sự kiểm tra (đọc từ provenance)."""
    from governance_client import provenance

    lo = provenance.get_batches(run_id)
    return {"so_vien": len({b["batch"].split("/")[0] for b in lo}), "so_lo": len(lo),
            "so_lo_bi_chan": sum(b["status"] != "ACCEPTED" for b in lo), "so_dong_raw": sum(int(b["row_count"]) for b in lo)}


def byte_raw(raw_dir: str) -> dict[str, int]:
    """{đường dẫn tương đối: byte} của mọi tệp trong tầng raw."""
    import lake

    return {t: lake.size(lake.join(raw_dir, t)) for t in lake.walk_files(raw_dir)}
