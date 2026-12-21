"""
E6 - Strong scaling: cùng dữ liệu gốc 187 viện, Spark local[1], local[2], local[4], local[6], 2 lần mỗi mức, ghi đỉnh RAM.
PostgreSQL + API qua HTTP. Các mức tùy chọn qua --muc: x*, v* (nhân bản dữ liệu), td* (chạy tăng dần, mặc định đã đo ở E5).

Tiến trình này chỉ giữ Khung (CSV, tiến độ); mỗi (mức, lần) là một tiến trình con experiments.e56.mot_muc với môi trường
riêng (nhanh_)e6_<dữ liệu>. Đơn vị = "<mức>_<lần>".
"""

import os
import re
import shutil
import signal
import subprocess
import sys

from experiments.chung import duong_dan as dd
from experiments.chung.khung import doc_json
from experiments.e56 import mot_muc
from experiments.e56.mot_muc import Muc, doc_muc

MAC_DINH = ["core1", "core2", "core4", "core6"]
NHANH = MAC_DINH
SO_LAN = {"x": 2, "v": 2, "core": 2, "td": 3, "td_day_du": 3}
THU_TU = ("x", "v", "core", "td_day_du", "td")
CHO_DUNG_GIAY = 120


def nguong_dia_gb() -> float:
    return float(os.environ.get("TN_E6_DIA_TOI_THIEU_GB", dd.DIA_TRONG_TOI_THIEU_GB))


# ---------------------------------------------------------------------------
# Chọn mức
# ---------------------------------------------------------------------------

def loc_muc(yeu_cau: list[str] | None, so_luong: int, nhanh: bool = False) -> tuple[list[Muc], list[str]]:
    """(các mức sẽ chạy, lý do bỏ qua). Có td* thì tự thêm td_day_du (mốc so sánh cùng điều kiện JVM nóng)."""
    cac = [doc_muc(t, nhanh) for t in dict.fromkeys(t.strip() for t in (yeu_cau or (NHANH if nhanh else MAC_DINH)) if t.strip())]
    if any(m.loai == "td" for m in cac) and not any(m.loai == "td_day_du" for m in cac):
        cac.append(doc_muc("td_day_du", nhanh))
    bo = [f"Bỏ qua {m.ten}: máy chỉ có {so_luong} luồng" for m in cac if m.loai == "core" and m.so > so_luong]
    cac = [m for m in cac if not (m.loai == "core" and m.so > so_luong)]
    return sorted(cac, key=lambda m: (THU_TU.index(m.loai), m.so)), bo


def don_vi(muc: Muc) -> list[str]:
    return [f"{muc.ten}_{i}" for i in range(1, (1 if muc.nhanh else SO_LAN[muc.loai]) + 1)]


# ---------------------------------------------------------------------------
# Đĩa
# ---------------------------------------------------------------------------

def _goc_docker() -> str | None:
    """Thư mục dữ liệu của Docker (volume MinIO / PostgreSQL nằm trong đó); None nếu không hỏi được."""
    try:
        r = subprocess.run(["docker", "info", "--format", "{{.DockerRootDir}}"], capture_output=True, text=True, timeout=20)
    except (OSError, subprocess.SubprocessError):
        return None
    d = r.stdout.strip()
    return d if r.returncode == 0 and os.path.isdir(d) else None


def dia_trong(goc_docker: str | None) -> float:
    """Chỗ trống nhỏ nhất (GB) giữa phân vùng của repo và phân vùng của Docker."""
    cac = [dd.ROOT] + ([goc_docker] if goc_docker else [])
    return min(dd.dia_trong_gb(d) for d in cac)


def moi_truong_xoa_duoc(khung, cac_muc: list[Muc], giu: Muc) -> list[Muc]:
    """
    Mỗi môi trường E6 mà MỌI đơn vị dùng nó (lần gọi này + kế hoạch các lần gọi trước) đã xong; trừ môi trường đang cần.
    Trả về một Muc đại diện cho mỗi môi trường.
    """
    cu = {re.sub(r"_\d+$", "", d) for d in khung.tien_do["ke_hoach"]}
    theo_mt: dict[str, list[Muc]] = {}
    for m in {m.ten: m for m in [*cac_muc, *(doc_muc(t, giu.nhanh) for t in sorted(cu))]}.values():
        theo_mt.setdefault(m.moi_truong, []).append(m)
    return [ds[0] for ten, ds in theo_mt.items()
            if ten != giu.moi_truong and all(khung.da_xong(d) for m in ds for d in don_vi(m))]


def xoa_moi_truong(muc: Muc) -> None:
    """Xóa kho MinIO + metadata DB + staging nhân bản của một mức E6 (CSV kết quả giữ nguyên). Tên lạ -> ValueError."""
    if not mot_muc.MAU_MOI_TRUONG.fullmatch(muc.moi_truong):
        raise ValueError(muc.moi_truong)
    thu_muc = os.path.join(dd.LAM_VIEC, muc.moi_truong)
    if os.path.isdir(thu_muc):
        r = subprocess.run([sys.executable, "-m", "experiments.e56.mot_muc", "--viec", "xoa", "--moi-truong", muc.moi_truong],
                           cwd=dd.ROOT, capture_output=True, text=True)
        if r.returncode:
            raise RuntimeError(f"không xóa được {muc.moi_truong}: {(r.stderr or r.stdout).strip()[-300:]}")
        shutil.rmtree(thu_muc)
    if muc.staging:
        if not re.fullmatch(r"staging_(nhanh_)?[xv]\d+", os.path.basename(muc.staging)):
            raise ValueError(muc.staging)
        shutil.rmtree(muc.staging, ignore_errors=True)


def du_dia(khung, muc: Muc, cac_muc: list[Muc], do_trong, xoa=xoa_moi_truong) -> bool:
    """Đủ chỗ để chạy `muc`? Thiếu thì xóa dần môi trường của các mức đã đo xong; vẫn thiếu -> False + nhật ký."""
    nguong = nguong_dia_gb()
    if do_trong() >= nguong:
        return True
    for cu in moi_truong_xoa_duoc(khung, cac_muc, muc):
        if not (os.path.isdir(os.path.join(dd.LAM_VIEC, cu.moi_truong)) or (cu.staging and os.path.isdir(cu.staging))):
            continue
        truoc = do_trong()
        try:
            xoa(cu)
        except Exception as loi:
            khung.nhat_ky(f"Không dọn được {cu.moi_truong}: {loi}")
            continue
        khung.nhat_ky(f"Đĩa còn {truoc:.1f} GB < {nguong:g} GB: xóa kho + DB + staging của {cu.moi_truong} (đã đo xong, "
                      f"CSV giữ nguyên) -> còn {do_trong():.1f} GB")
        if do_trong() >= nguong:
            return True
    khung.nhat_ky(f"BỎ QUA {muc.ten}: đĩa còn {do_trong():.1f} GB < {nguong:g} GB và không còn gì của E6 để xóa. Dọn đĩa rồi "
                  "chạy lại cùng lệnh để đo tiếp mức này")
    return False


# ---------------------------------------------------------------------------
# Tiến trình con
# ---------------------------------------------------------------------------

def _dung_con(tt: subprocess.Popen) -> None:
    """Báo con dừng (nó tự trả đợt 3, tắt Spark + API), quá hạn thì giết; quét nốt cháu còn sót (JVM, API)."""
    import psutil

    try:
        chau = psutil.Process(tt.pid).children(recursive=True)
    except psutil.Error:
        chau = []
    if tt.poll() is None:
        tt.send_signal(signal.SIGTERM)
        try:
            tt.wait(timeout=CHO_DUNG_GIAY)
        except subprocess.TimeoutExpired:
            tt.kill()
            tt.wait()
    for p in chau:
        try:
            p.kill()                                 # psutil so cả thời điểm tạo: không giết nhầm pid được cấp lại
        except psutil.Error:
            pass


def chay_lenh(lenh: list[str], tep_log: str) -> int:
    """
    Chạy tiến trình con, đợi xong, trả mã thoát. Con ở phiên riêng nên Ctrl-C chỉ tới cha; cha báo con đúng một lần rồi
    ném tiếp KeyboardInterrupt. Cha bị kill -9 thì con nhận SIGTERM (mot_muc._chet_theo_cha).
    """
    with open(tep_log, "a", encoding="utf-8") as log:
        tt = subprocess.Popen(lenh, cwd=dd.ROOT, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            return tt.wait()
        except BaseException:
            _dung_con(tt)
            raise


def _duoi_log(tep: str, tu_byte: int, so_dong: int = 5) -> str:
    with open(tep, "rb") as f:
        f.seek(tu_byte)
        dong = f.read().decode("utf-8", "replace").strip().splitlines()
    return " / ".join(d.strip() for d in dong[-so_dong:])[-600:]


def chay_con(khung, muc: Muc, lan: int, thu_nhanh: bool) -> dict:
    """Đo một (mức, lần) trong tiến trình con -> {tên CSV: [dòng]}. Con lỗi / chết / không trả kết quả -> RuntimeError."""
    tep = os.path.join(dd.LAM_VIEC, "e6_ket_qua", f"{'nhanh_' if thu_nhanh else ''}{muc.ten}_{lan}.json")
    os.makedirs(os.path.dirname(tep), exist_ok=True)
    if os.path.exists(tep):
        os.remove(tep)
    log = khung.duong("chay.log")
    moc = os.path.getsize(log) if os.path.exists(log) else 0
    ma = chay_lenh([sys.executable, "-m", "experiments.e56.mot_muc", "--viec", "do", "--muc", muc.ten, "--lan", str(lan),
                    "--ket-qua", tep, "--log", log] + (["--thu-nhanh"] if thu_nhanh else []), log)
    kq = doc_json(tep) if ma == 0 else None
    if not kq:
        raise RuntimeError(f"{muc.ten} lần {lan}: tiến trình con thoát mã {ma}: {_duoi_log(log, moc)}")
    return {"E6_lan_chay.csv": [kq["lan_chay"]], "E6_buoc.csv": kq["buoc"]}


def chay(khung, thu_nhanh: bool, muc: list[str] | None = None, **_) -> None:
    cac_muc, bo = loc_muc(muc, os.cpu_count() or 1, thu_nhanh)
    for ly_do in bo:
        khung.nhat_ky(ly_do)
    khung.nhat_ky(f"Các mức: {', '.join(m.ten for m in cac_muc)}")
    khung.dat_ke_hoach([d for m in cac_muc for d in don_vi(m)])
    goc_docker = _goc_docker()
    if goc_docker is None:
        khung.nhat_ky("Không hỏi được thư mục dữ liệu của Docker: chỉ kiểm tra đĩa trống ở phân vùng của repo")
    for m in cac_muc:
        con = [(i, d) for i, d in enumerate(don_vi(m), 1) if not khung.da_xong(d)]
        if con and not du_dia(khung, m, cac_muc, lambda: dia_trong(goc_docker)):
            continue
        for lan, d in con:
            khung.chay_don_vi(d, lambda m=m, lan=lan: chay_con(khung, m, lan, thu_nhanh))
