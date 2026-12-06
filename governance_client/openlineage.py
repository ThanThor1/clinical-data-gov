"""
Lineage mức cột từ OpenLineage - phần chạy BÊN PIPELINE.

Spark (listener OpenLineage, pipeline/spark_session.py) sinh sự kiện cho mỗi lệnh ghi bảng. Sự kiện đến nền tảng
governance theo một trong hai đường:
  - http (triển khai, đặt GOVERNANCE_API_URL): Spark gửi thẳng từng sự kiện tới governance-api
    POST /api/v1/lineage (đúng cách Marquez nhận lineage). Pipeline chỉ hỏi API "đã nhận sự kiện COMPLETE của lệnh
    ghi bảng X chưa" rồi yêu cầu API dựng cạnh.
  - file (chạy cục bộ không có API riêng, test): Spark ghi sự kiện ra tệp JSON-lines; pipeline đọc tệp, chờ sự kiện
    của lệnh ghi, rồi gửi sự kiện đó lên API (cùng endpoint).
Sau đó API (governance/openlineage_ingest.py: ingest_for_table) ánh xạ dataset về bảng trong catalog, thay cạnh, báo
thay đổi, kiểm tra độ đầy đủ; không có sự kiện thì dùng lineage viết tay (LINEAGE_FALLBACK).
"""

import json
import os
import time
from typing import Iterable, Optional

import lake
from governance_client import ket_noi


def _cho_toi_da() -> float:
    """Số giây tối đa chờ sự kiện COMPLETE sau một lần ghi (OPENLINEAGE_CHO_GIAY, mặc định 60)."""
    try:
        return float(os.environ.get("OPENLINEAGE_CHO_GIAY", "60"))
    except ValueError:
        return 60.0


def ly_do_tat(spark) -> Optional[str]:
    """Lý do OpenLineage KHÔNG thu được lineage trong phiên Spark này; None = đang chạy."""
    from pipeline import spark_session

    if not spark_session.openlineage_enabled():
        return "OPENLINEAGE_ENABLED=0"
    cau_hinh = spark.sparkContext.getConf()
    if spark_session.OPENLINEAGE_LISTENER not in (cau_hinh.get("spark.extraListeners", "") or ""):
        return spark_session.OPENLINEAGE_LY_DO_TAT or "phiên Spark không gắn listener OpenLineage"
    if not (cau_hinh.get("spark.openlineage.transport.location", "")
            or cau_hinh.get("spark.openlineage.transport.url", "")):
        return "phiên Spark không cấu hình nơi gửi sự kiện OpenLineage"
    return None


def che_do(spark) -> str:
    """'http' (Spark gửi sự kiện thẳng tới governance-api) hoặc 'file' (tệp JSON-lines)."""
    return "http" if spark.sparkContext.getConf().get("spark.openlineage.transport.type", "") == "http" else "file"


def tep_su_kien(spark) -> str:
    """Tệp JSON-lines listener đang ghi sự kiện vào."""
    return spark.sparkContext.getConf().get("spark.openlineage.transport.location", "")


def vi_tri(spark, db_path: Optional[str] = None) -> int:
    """
    Mốc hiện tại, gọi TRƯỚC khi ghi bảng (sự kiện của lệnh ghi nằm sau mốc này): chế độ http -> id sự kiện lớn nhất
    governance-api đã nhận; chế độ file -> kích thước tệp sự kiện (byte).
    """
    if che_do(spark) == "http":
        return int(ket_noi.goi("lineage.latest_event_id", db_path=db_path))
    try:
        return os.path.getsize(tep_su_kien(spark))
    except OSError:
        return 0


def doc_su_kien(tep: str, tu_byte: int = 0) -> list[dict]:
    """Các sự kiện (dòng JSON trọn vẹn) từ byte `tu_byte`. Dòng đang ghi dở / hỏng thì bỏ qua."""
    try:
        with open(tep, "rb") as f:
            f.seek(tu_byte)
            du_lieu = f.read()
    except OSError:
        return []
    ket_qua = []
    for dong in du_lieu.split(b"\n")[:-1]:          # phần sau dấu xuống dòng cuối cùng có thể chưa ghi xong
        if dong.strip():
            try:
                ket_qua.append(json.loads(dong))
            except ValueError:
                continue
    return ket_qua


def _khoa_dataset(namespace: str, name: str) -> str:
    """Khóa so khớp một dataset của OpenLineage với đường dẫn bảng: s3://bucket/khóa hoặc đường dẫn tuyệt đối local."""
    if namespace.startswith(("s3://", "s3a://", "s3n://")):
        return lake.normalize(namespace.rstrip("/") + "/" + name.lstrip("/"))
    if name.startswith(("s3://", "s3a://", "s3n://")):
        return lake.normalize(name)
    duong_dan = name[len("file:"):] if name.startswith("file:") else name
    return os.path.realpath(duong_dan)


def _khoa_duong_dan(duong_dan: str) -> str:
    return lake.normalize(duong_dan) if lake.is_remote(duong_dan) else os.path.realpath(duong_dan)


def su_kien_cua_bang(cac_su_kien: Iterable[dict], duong_dan: str) -> Optional[dict]:
    """Sự kiện COMPLETE cuối cùng có output là bảng ở `duong_dan` và mang facet columnLineage."""
    khoa = _khoa_duong_dan(duong_dan)
    tim_thay = None
    for su_kien in cac_su_kien:
        if su_kien.get("eventType") != "COMPLETE":
            continue
        for dau_ra in su_kien.get("outputs") or []:
            if (_khoa_dataset(dau_ra.get("namespace", ""), dau_ra.get("name", "")) == khoa
                    and "columnLineage" in (dau_ra.get("facets") or {})):
                tim_thay = su_kien
    return tim_thay


def cho_su_kien(spark, duong_dan: str, moc: int, cho_toi_da: Optional[float] = None,
                db_path: Optional[str] = None) -> Optional[dict]:
    """
    Chờ sự kiện COMPLETE của lệnh ghi bảng `duong_dan` (sau mốc `moc`). Listener gửi sự kiện bất đồng bộ sau khi
    lệnh ghi xong, nên thăm dò tệp tới khi thấy hoặc hết `cho_toi_da` giây (OPENLINEAGE_CHO_GIAY). Không thấy -> None.
    """
    het_han = time.monotonic() + (_cho_toi_da() if cho_toi_da is None else cho_toi_da)
    tep = tep_su_kien(spark)
    http = che_do(spark) == "http"
    cho = 0.05
    while True:
        if http:
            su_kien = ket_noi.goi("lineage.find_event", duong_dan=duong_dan, sau_id=moc, db_path=db_path)
        else:
            su_kien = su_kien_cua_bang(doc_su_kien(tep, moc), duong_dan)
        if su_kien is not None or time.monotonic() >= het_han:
            return su_kien
        time.sleep(cho)
        cho = min(cho * 2, 1.0)


# ---------------------------------------------------------------------------
# Điểm vào cho pipeline
# ---------------------------------------------------------------------------

def thu_lineage(spark, bang: str, duong_dan: str, cot_thuc_te: Iterable[str], moc: int,
                db_path: Optional[str] = None, cac_vien: Optional[Iterable[str]] = None,
                pham_vi: Optional[Iterable[str]] = None) -> dict:
    """
    Gọi ngay sau khi ghi bảng Delta `bang` ở `duong_dan` (`moc` = vi_tri(spark) lấy TRƯỚC lệnh ghi): chờ sự kiện
    COMPLETE của lệnh ghi, rồi yêu cầu governance-api dựng cạnh lineage (hoặc dùng lineage viết tay nếu không có sự
    kiện). Lỗi gì cũng không làm dừng pipeline. Trả về tóm tắt như governance-api trả
    ({"nguon": "openlineage" | "du_phong", "so_canh", "them", "bot", "khong_anh_xa", "ly_do", "vi_pham"}).
    """
    ly_do = ly_do_tat(spark)
    ma_su_kien = None
    if ly_do is None:
        try:
            su_kien = cho_su_kien(spark, duong_dan, moc, db_path=db_path)
            if su_kien is None:
                ly_do = f"không thấy sự kiện COMPLETE của lệnh ghi sau {_cho_toi_da():g} giây"
            elif che_do(spark) == "http":
                ma_su_kien = su_kien["_id"]
            else:
                ma_su_kien = ket_noi.goi("lineage.receive", su_kien=su_kien, db_path=db_path)["id"]
        except Exception as loi:            # lineage không bao giờ được làm hỏng lần chạy pipeline
            ly_do = f"lỗi khi đọc sự kiện OpenLineage: {type(loi).__name__}: {loi}"
    return ket_noi.goi("lineage.ingest", bang=bang, duong_dan=duong_dan, cot_thuc_te=sorted(cot_thuc_te),
                       ma_su_kien=ma_su_kien, ly_do=ly_do, cac_vien=None if cac_vien is None else sorted(cac_vien),
                       pham_vi=None if pham_vi is None else sorted(pham_vi), db_path=db_path)
