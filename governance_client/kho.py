"""
Đọc / ghi kho dữ liệu (MinIO / thư mục local) BÊN PIPELINE, có hỏi quyền governance-api trước.

Dữ liệu bệnh nhân không đi qua nền tảng governance: trước mỗi lần đọc / ghi, hàm ở đây hỏi API "người này có được
đọc / ghi bảng này không, cột nào phải ẩn" (API kiểm tra phân quyền và ghi audit), rồi TỰ đọc / ghi kho và ẩn cột.

    read_table(nguoi_dung, bang)                    pandas (CSV / Parquet / Delta), ẩn cột nhạy cảm theo vai trò
    read_table_spark(spark, nguoi_dung, bang)       DataFrame Spark
    write_table_spark(spark, nguoi_dung, bang, sdf) ghi bảng Delta Lake (ghi đè / thay từng phân vùng)
Bị từ chối -> AccessDenied (dòng DENIED đã nằm trong sổ audit của nền tảng).

Kèm các tiện ích về đường dẫn và dấu vân tay dữ liệu mà pipeline tự tính rồi báo lên nền tảng (checksum SHA-256 của
file / của đúng một phiên bản bảng Delta, số phiên bản Delta).
"""

import hashlib
import os
from typing import Iterable, List, Optional
from urllib.parse import unquote, urlparse

import pandas as pd

import lake
from governance_client.loi import AccessDenied  # noqa: F401  (tái xuất cho bên gọi)

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


# ---------------------------------------------------------------------------
# Đường dẫn
# ---------------------------------------------------------------------------

def to_catalog_path(path: str) -> str:
    """Đường dẫn lưu trong catalog: s3://... giữ nguyên; file local tương đối với gốc repo nếu nằm trong repo, không thì tuyệt đối."""
    if lake.is_remote(path):
        return lake.normalize(path)
    tuyet_doi = os.path.abspath(path)
    if os.path.commonpath([tuyet_doi, ROOT]) == ROOT:
        return os.path.relpath(tuyet_doi, ROOT)
    return tuyet_doi


def from_catalog_path(path: str) -> str:
    """Ngược lại của to_catalog_path."""
    if lake.is_remote(path):
        return lake.normalize(path)
    return path if os.path.isabs(path) else os.path.join(ROOT, path)


def is_delta_table(path: str) -> bool:
    """Thư mục có _delta_log -> bảng Delta Lake."""
    return lake.isdir(lake.join(path, "_delta_log"))


def _doc_pandas(duong_dan: str) -> pd.DataFrame:
    if is_delta_table(duong_dan):
        return lake.delta_table(duong_dan).to_pandas()
    if lake.isdir(duong_dan) or duong_dan.endswith(".parquet"):
        return pd.read_parquet(duong_dan, storage_options=_tuy_chon_pandas(duong_dan))
    with lake.open(duong_dan, "rb") as f:
        return pd.read_csv(f)


def _tuy_chon_pandas(duong_dan: str):
    """storage_options cho pandas khi đọc s3://; đường dẫn local không cần."""
    if not lake.is_remote(duong_dan):
        return None
    khoa, bi_mat = lake.s3_credentials()
    return {"key": khoa, "secret": bi_mat, "client_kwargs": {"endpoint_url": lake.s3_endpoint()},
            "config_kwargs": {"s3": {"addressing_style": "path"}}}


# ---------------------------------------------------------------------------
# Dấu vân tay dữ liệu
# ---------------------------------------------------------------------------

def file_checksum(duong_dan: str) -> str:
    """SHA-256 nội dung file (đọc từng khối 1 MB, file lớn cũng không tốn RAM)."""
    bam = hashlib.sha256()
    with lake.open(duong_dan, "rb") as f:
        for khoi in iter(lambda: f.read(1 << 20), b""):
            bam.update(khoi)
    return bam.hexdigest()


def _bam_danh_sach(thu_muc: str, cac_file) -> str:
    """Checksum của một tập file: SHA-256 của các dòng 'đường_dẫn_tương_đối:sha256' đã sắp xếp."""
    bam = hashlib.sha256()
    for ten in sorted(cac_file):
        bam.update(f"{ten}:{file_checksum(lake.join(thu_muc, ten))}\n".encode("utf-8"))
    return bam.hexdigest()


def delta_version(duong_dan: str) -> Optional[int]:
    """Phiên bản hiện tại của bảng Delta (None nếu không phải bảng Delta)."""
    if not is_delta_table(duong_dan):
        return None
    return lake.delta_table(duong_dan).version()


def path_checksum(duong_dan: str, version: Optional[int] = None) -> str:
    """
    Checksum của một file, hoặc của một bảng:
      - bảng Delta : các file Parquet thuộc phiên bản `version` (mặc định phiên bản hiện tại)
      - thư mục khác (Parquet): mọi file dữ liệu trong thư mục (bỏ file ẩn / file bắt đầu bằng '_')
    """
    if lake.isfile(duong_dan):
        return file_checksum(duong_dan)
    if is_delta_table(duong_dan):
        cac_uri = lake.delta_table(duong_dan, version=version).file_uris()
        return _bam_danh_sach(duong_dan, [_tuong_doi(u, duong_dan) for u in cac_uri])
    cac_file = [f for f in lake.walk_files(duong_dan)
                if not any(phan.startswith(("_", ".")) for phan in f.split("/"))]
    return _bam_danh_sach(duong_dan, cac_file)


def _tuong_doi(uri: str, thu_muc_bang: str) -> str:
    """Đường dẫn của một file Parquet (từ DeltaTable.file_uris) tương đối với thư mục bảng; s3:// hay file:// đều được."""
    if lake.is_remote(thu_muc_bang):
        return lake.normalize(uri)[len(lake.normalize(thu_muc_bang).rstrip("/")) + 1:]
    return os.path.relpath(unquote(urlparse(uri).path), thu_muc_bang)


# ---------------------------------------------------------------------------
# Đọc / ghi có hỏi quyền governance-api
# ---------------------------------------------------------------------------

def _hoi_quyen(nguoi_dung: str, bang: str, action: str, db_path: Optional[str]) -> dict:
    """{"file_path": vị trí trong catalog, "an": [cột phải ẩn với người này]}; bị từ chối -> AccessDenied."""
    from governance_client import ket_noi

    return ket_noi.goi("access.decide", nguoi_dung=nguoi_dung, bang=bang, action=action, db_path=db_path)


def _bao_an_cot(nguoi_dung: str, bang: str, can_an: list[str], db_path: Optional[str]) -> None:
    from governance_client import ket_noi

    ket_noi.goi("access.log_mask", nguoi_dung=nguoi_dung, bang=bang, cac_cot=can_an, db_path=db_path)


def _cac_file(bang: str, path: Optional[str], duyet: dict) -> List[str]:
    if path:
        return [path]
    if not duyet.get("file_path"):
        raise FileNotFoundError(f"Bảng '{bang}' chưa đăng ký vị trí file trong catalog")
    cac_file = lake.glob(from_catalog_path(duyet["file_path"]))
    if not cac_file:
        raise FileNotFoundError(f"Không tìm thấy file nào của bảng '{bang}' ({duyet['file_path']})")
    return cac_file


def read_table(nguoi_dung: str, bang: str, path: Optional[str] = None, db_path: Optional[str] = None) -> pd.DataFrame:
    """
    Đọc bảng `bang` với tư cách `nguoi_dung` (pandas). Không có quyền -> AccessDenied. Cột nhạy cảm vai trò này không
    được xem -> bỏ khỏi kết quả và báo nền tảng ghi audit 'mask:<các cột>'.
    """
    duyet = _hoi_quyen(nguoi_dung, bang, "read", db_path)
    cac_file = _cac_file(bang, path, duyet)
    df = _doc_pandas(cac_file[0]) if len(cac_file) == 1 else pd.concat([_doc_pandas(f) for f in cac_file],
                                                                       ignore_index=True)
    can_an = [c for c in duyet.get("an", []) if c in df.columns]
    if can_an:
        df = df.drop(columns=can_an)
        _bao_an_cot(nguoi_dung, bang, can_an, db_path)
    return df


def read_table_spark(spark, nguoi_dung: str, bang: str, path: Optional[str] = None, db_path: Optional[str] = None):
    """Như read_table nhưng đọc bằng Spark (bảng Delta hoặc Parquet), trả về DataFrame Spark."""
    duyet = _hoi_quyen(nguoi_dung, bang, "read", db_path)
    cac_file = _cac_file(bang, path, duyet)
    if len(cac_file) != 1:
        raise ValueError(f"read_table_spark chỉ đọc bảng một thư mục (Delta / Parquet), '{bang}' có {len(cac_file)} file")
    duong_dan = cac_file[0]
    sdf = (spark.read.format("delta").load(lake.spark_uri(duong_dan)) if is_delta_table(duong_dan)
           else spark.read.parquet(lake.spark_uri(duong_dan)))
    can_an = [c for c in duyet.get("an", []) if c in sdf.columns]
    if can_an:
        sdf = sdf.drop(*can_an)
        _bao_an_cot(nguoi_dung, bang, can_an, db_path)
    return sdf


def require_access(nguoi_dung: str, bang: str, action: str = "read", db_path: Optional[str] = None) -> None:
    """Chỉ hỏi quyền (không đọc dữ liệu), ví dụ trước khi Spark đọc thẳng các file raw. Từ chối -> AccessDenied."""
    _hoi_quyen(nguoi_dung, bang, action, db_path)


def write_table_spark(
    spark,
    nguoi_dung: str,
    bang: str,
    sdf,
    path: Optional[str] = None,
    db_path: Optional[str] = None,
    so_file: Optional[int] = None,
    phan_vung: Optional[str] = None,
    chi_thay: Optional[Iterable[str]] = None
) -> str:
    """
    Ghi DataFrame Spark thành một phiên bản mới của bảng Delta Lake (ghi đè, giao dịch ACID:
    lỗi giữa chừng thì phiên bản cũ vẫn nguyên vẹn). Không có quyền ghi -> AccessDenied.
    so_file  : gom còn bấy nhiêu file Parquet (tránh sinh nhiều file nhỏ). Trả về đường dẫn bảng.
    phan_vung: phân vùng bảng theo cột này (mỗi giá trị một file Parquet).
    chi_thay : chỉ thay các phân vùng có giá trị này (Delta replaceWhere), giữ nguyên phần còn lại; `sdf` chỉ được
               chứa dòng thuộc các phân vùng đó. Schema phải trùng bảng đang có (không đổi schema khi thay một phần).
    """
    duyet = _hoi_quyen(nguoi_dung, bang, "write", db_path)
    if path is None:
        if not duyet.get("file_path") or "*" in duyet["file_path"]:
            raise ValueError(f"Phải truyền path cụ thể khi ghi bảng '{bang}'")
        path = from_catalog_path(duyet["file_path"])
    if chi_thay is not None and not phan_vung:
        raise ValueError("chi_thay cần phan_vung")
    if phan_vung:
        bo_ghi = sdf.repartition(phan_vung).write.format("delta").mode("overwrite").partitionBy(phan_vung)
    else:
        bo_ghi = (sdf.coalesce(so_file) if so_file else sdf).write.format("delta").mode("overwrite")
    if chi_thay is None:
        # Schema đã được gate1 đối chiếu với hợp đồng; hợp đồng đổi phiên bản thì bảng đổi schema theo
        bo_ghi = bo_ghi.option("overwriteSchema", "true")
    else:
        gia_tri = sorted(set(chi_thay))
        if not gia_tri:
            raise ValueError("chi_thay rỗng: không có phân vùng nào để thay")
        bo_ghi = bo_ghi.option("replaceWhere", f"{phan_vung} IN ({', '.join(_chuoi_sql(v) for v in gia_tri)})")
    bo_ghi.save(lake.spark_uri(path))
    return path


def _chuoi_sql(gia_tri: str) -> str:
    return "'" + str(gia_tri).replace("'", "''") + "'"


def partition_columns(path: str) -> list[str]:
    """Cột phân vùng của bảng Delta ([] nếu không phân vùng hoặc không phải bảng Delta)."""
    if not is_delta_table(path):
        return []
    return list(lake.delta_table(path).metadata().partition_columns)




__all__ = ["AccessDenied", "read_table", "read_table_spark", "write_table_spark", "require_access",
           "partition_columns", "is_delta_table", "to_catalog_path", "from_catalog_path", "file_checksum",
           "delta_version", "path_checksum"]
