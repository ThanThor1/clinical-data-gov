"""
Bệnh viện gửi một đợt dữ liệu lên tầng raw (phía hệ sinh thái, chạy bằng token của tài khoản benh_vien_<mã>).

    gui_dot("146", "2026-12-06_09-15-00", {"patient.csv": df_bn, "lab.csv": df_xn, "vitalPeriodic.csv": df_sh})

  1. hỏi governance-api có được GHI từng bảng raw_<loại>_hospital_<mã> không (từ chối -> AccessDenied, audit DENIED);
  2. ghi các tệp CSV vào raw/hospital_<mã>/<đợt>/ trên kho (MinIO: tài khoản chỉ được ghi tiền tố raw/);
  3. báo nền tảng danh sách tệp (đường dẫn, số dòng, SHA-256 tính từ đúng các byte đã ghi) -> catalog + audit.
Gửi lại (sửa đợt cũ): cùng `dot`, gui_lai=True - pipeline sẽ thấy checksum đổi (RAW_BATCH_MODIFIED) và kiểm lại lô.

Viện thuộc nguồn khác định dạng (sổ nguồn: format khác csv_wide) gửi TỆP GỐC, giữ nguyên từng byte, vào vùng landing:

    gui_tep_goc("c2012", "2026-12-06_09-15-00", {"records": <byte của set-a.tar.gz>, "outcomes": <byte của Outcomes>})

pipeline chuyển đổi các đợt này về lược đồ chuẩn rồi ghi vào raw (pipeline/chuyen_doi_nguon.py).
"""

from __future__ import annotations

import hashlib
import io
from typing import Optional

import pandas as pd

import lake
from governance_client import hop_dong, ket_noi
from governance_client.kho import to_catalog_path

# Tên tệp trong thư mục đợt -> loại bảng raw (khớp pipeline/ingest_raw.FILE_THEO_LOAI)
LOAI_THEO_TEP = {"patient.csv": "patient", "lab.csv": "lab", "vitalPeriodic.csv": "vital", "apacheApsVar.csv": "apache"}


def _csv_bytes(df: pd.DataFrame) -> bytes:
    bo_dem = io.StringIO()
    df.to_csv(bo_dem, index=False)
    return bo_dem.getvalue().encode("utf-8")


def gui_dot(ma_vien: str, dot: str, tep: dict[str, pd.DataFrame], raw_dir: Optional[str] = None,
            gui_lai: bool = False) -> dict:
    """Gửi (hoặc gửi lại) đợt `dot` của viện `ma_vien`. Trả về kết quả của nền tảng: {"bang": [...], "so_tep"}."""
    raw_dir = raw_dir or lake.tier_dir("raw")
    ma_vien = str(ma_vien)
    for ten in tep:
        if ten not in LOAI_THEO_TEP:
            raise ValueError(f"Tệp '{ten}' không thuộc loại nào ({', '.join(LOAI_THEO_TEP)})")
        # Hỏi quyền trước khi ghi (danh tính lấy từ token: nền tảng ghi audit đúng tài khoản bệnh viện)
        ket_noi.goi("access.decide", nguoi_dung="", bang=f"raw_{LOAI_THEO_TEP[ten]}_hospital_{ma_vien}",
                    action="write")
    nguon = hop_dong.source_of_hospital(ma_vien)
    if nguon["format"] != "csv_wide":
        raise ValueError(f"Viện {ma_vien} thuộc nguồn '{nguon['name']}' (định dạng {nguon['format']}): gửi tệp gốc bằng "
                         "gui_tep_goc, không gửi thẳng vào raw")

    # Nền tảng tự tính lại đường dẫn (raw/hospital_<mã>/<đợt>/<tệp>) và từ chối nếu khác đường dẫn báo lên
    return ket_noi.goi("ingest.submit", ma_vien=ma_vien, dot=dot, cac_tep=_ghi_raw(ma_vien, dot, tep, raw_dir),
                       gui_lai=gui_lai)


def _ghi_raw(ma_vien: str, dot: str, tep: dict[str, pd.DataFrame], raw_dir: str) -> list[dict]:
    """Ghi các tệp CSV của một đợt vào raw/hospital_<mã>/<đợt>/. Trả về danh sách tệp để báo nền tảng."""
    thu_muc = lake.join(raw_dir, f"hospital_{ma_vien}", dot)
    lake.makedirs(thu_muc)
    cac_tep = []
    for ten, df in tep.items():
        du_lieu = _csv_bytes(df)
        duong_dan = lake.join(thu_muc, ten)
        with lake.open(duong_dan, "wb") as f:
            f.write(du_lieu)
        cac_tep.append({"loai": LOAI_THEO_TEP[ten], "duong_dan": to_catalog_path(duong_dan),
                        "so_dong": int(len(df)), "checksum": hashlib.sha256(du_lieu).hexdigest()})
    return cac_tep


def gui_tep_goc(ma_vien: str, dot: str, tep: dict[str, bytes], landing_dir: Optional[str] = None,
                gui_lai: bool = False, db_path: Optional[str] = None) -> dict:
    """
    Gửi (hoặc gửi lại) tệp GỐC của đợt `dot` vào vùng landing. tep: {loại tệp trong `files` của sổ nguồn: các byte}.
    Tên tệp mang 12 ký tự đầu của SHA-256 nên bản gửi lại nằm cạnh bản cũ, không ghi đè. Trả về {"so_tep"}.
    """
    ma_vien = str(ma_vien)
    # Hỏi quyền trước khi ghi; danh tính lấy từ token (tài khoản bệnh viện, hoặc dịch vụ khi nền tảng nạp dữ liệu demo)
    ket_noi.goi("access.decide", bang=f"landing_hospital_{ma_vien}", action="write", db_path=db_path)
    nguon = hop_dong.source_of_hospital(ma_vien, db_path)
    if sorted(tep) != sorted(nguon.get("files") or {}):
        raise ValueError(f"Đợt gửi của nguồn '{nguon['name']}' phải gồm đúng các tệp: "
                         f"{', '.join(sorted(nguon.get('files') or {})) or '(nguồn này gửi thẳng vào raw)'}")
    thu_muc = lake.join(landing_dir or lake.landing_dir(), f"hospital_{ma_vien}", dot)
    lake.makedirs(thu_muc)
    cac_tep = []
    for loai, du_lieu in tep.items():
        checksum = hashlib.sha256(du_lieu).hexdigest()
        duong_dan = lake.join(thu_muc, f"{checksum[:12]}_{nguon['files'][loai]}")
        with lake.open(duong_dan, "wb") as f:
            f.write(du_lieu)
        cac_tep.append({"loai": loai, "duong_dan": to_catalog_path(duong_dan), "checksum": checksum})
    return ket_noi.goi("ingest.submit_source", ma_vien=ma_vien, dot=dot, cac_tep=cac_tep, gui_lai=gui_lai,
                       db_path=db_path)


def dot_cho_chuyen_doi(db_path: Optional[str] = None) -> list[dict]:
    """Các đợt tệp gốc chờ chuyển đổi: [{"hospital", "batch", "tep": [{"id", "file_type", "file_path", "checksum"}]}]."""
    return ket_noi.goi("ingest.source_pending", db_path=db_path) or []


def ghi_dot_da_chuyen(dot_goc: dict, tep: dict[str, pd.DataFrame], tep_goc_cua: dict[str, list[str]],
                      raw_dir: Optional[str] = None, db_path: Optional[str] = None) -> dict:
    """
    Pipeline ghi các tệp chuẩn sinh ra từ một đợt tệp gốc vào raw và đăng ký như một đợt gửi bình thường (người gửi =
    tài khoản dịch vụ), rồi báo đợt gốc CONVERTED kèm liên kết từng tệp raw -> tệp gốc.
    tep_goc_cua: {tên tệp raw: [loại tệp gốc nó lấy dữ liệu]}.
    """
    ma_vien, dot = dot_goc["hospital"], dot_goc["batch"]
    raw_dir = raw_dir or lake.tier_dir("raw")
    da_co = ban_gui_moi_nhat(db_path)
    gui_lai = any(to_catalog_path(lake.join(raw_dir, f"hospital_{ma_vien}", dot, ten)) in da_co for ten in tep)
    cac_tep = _ghi_raw(ma_vien, dot, tep, raw_dir)
    kq = ket_noi.goi("ingest.submit", ma_vien=ma_vien, dot=dot, cac_tep=cac_tep, gui_lai=gui_lai, db_path=db_path)
    ma_goc = {t["file_type"]: t["id"] for t in dot_goc["tep"]}
    lien_ket = [{"duong_dan": t["duong_dan"], "checksum": t["checksum"],
                 "tep_goc": [ma_goc[loai] for loai in tep_goc_cua[lake.basename(t["duong_dan"])]]} for t in cac_tep]
    ket_noi.goi("ingest.source_finish", cac_id=list(ma_goc.values()), status="CONVERTED", lien_ket=lien_ket,
                db_path=db_path)
    return kq


def bao_chuyen_doi_loi(dot_goc: dict, ly_do: str, db_path: Optional[str] = None) -> None:
    """Đợt gốc không chuyển đổi được: status FAILED kèm lý do."""
    ket_noi.goi("ingest.source_finish", cac_id=[t["id"] for t in dot_goc["tep"]], status="FAILED", details=ly_do,
                db_path=db_path)


def yeu_cau_chuyen_doi_lai(ma_vien: str, dot: str, db_path: Optional[str] = None) -> int:
    return ket_noi.goi("ingest.source_requeue", ma_vien=ma_vien, dot=dot, db_path=db_path)


def get_source_submissions(limit: int = 200, hospitals: Optional[list[str]] = None,
                           db_path: Optional[str] = None) -> list[dict]:
    """Các tệp gốc đã gửi vào vùng landing gần nhất, kèm status (RECEIVED | CONVERTED | FAILED) và lý do."""
    return ket_noi.goi("ingest.source_submissions", limit=limit, hospitals=hospitals, db_path=db_path)


def _dem_va_bam(duong_dan: str) -> tuple[int, str]:
    """(số dòng dữ liệu không tính tiêu đề, SHA-256) của tệp CSV, đọc một lượt."""
    bam, so_dong = hashlib.sha256(), 0
    with lake.open(duong_dan, "rb") as f:
        for khoi in iter(lambda: f.read(1 << 20), b""):
            bam.update(khoi)
            so_dong += khoi.count(b"\n")
    return max(so_dong - 1, 0), bam.hexdigest()


def bao_tep_nen_tang(raw_dir: Optional[str] = None, vien: Optional[str] = None,
                     db_path: Optional[str] = None) -> int:
    """
    Dữ liệu do CHÍNH nền tảng nạp vào raw (dữ liệu demo nạp sẵn: pipeline/ingest_raw; lỗi giả lập / khôi phục:
    pipeline/inject_errors): báo mọi tệp raw/hospital_<mã>/<đợt>/<tệp> (chỉ viện `vien` nếu truyền) như một lần gửi,
    để pipeline (chỉ xử lý tệp đã báo gửi) nhận chúng. Chạy bằng token dịch vụ; tệp không đổi thì nền tảng bỏ qua.
    Trả về số tệp nền tảng ghi nhận mới.
    """
    raw_dir = raw_dir or lake.tier_dir("raw")
    cac_tep = []
    for thu_muc_vien in sorted(lake.glob(lake.join(raw_dir, f"hospital_{vien}" if vien else "hospital_*"))):
        ma = lake.basename(thu_muc_vien)[len("hospital_"):]
        if not lake.isdir(thu_muc_vien):
            continue
        for dot in sorted(lake.listdir(thu_muc_vien)):
            for ten, loai in LOAI_THEO_TEP.items():
                duong_dan = lake.join(thu_muc_vien, dot, ten)
                if not lake.isfile(duong_dan):
                    continue
                so_dong, checksum = _dem_va_bam(duong_dan)
                cac_tep.append({"ma_vien": ma, "dot": dot, "loai": loai, "duong_dan": to_catalog_path(duong_dan),
                                "so_dong": so_dong, "checksum": checksum})
    if not cac_tep:
        return 0
    return ket_noi.goi("ingest.record_platform", cac_tep=cac_tep, db_path=db_path)


def ban_gui_moi_nhat(db_path: Optional[str] = None) -> dict[str, str]:
    """{đường dẫn catalog của tệp: checksum của bản báo gửi mới nhất}."""
    return ket_noi.goi("ingest.latest", db_path=db_path)


def get_submissions(limit: int = 200, hospital: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    """Các tệp bệnh viện đã gửi gần nhất, kèm ket_qua (kết quả cổng của đúng bản gửi đó, '' nếu chưa xử lý)."""
    return ket_noi.goi("ingest.submissions", limit=limit, hospital=hospital, db_path=db_path)
