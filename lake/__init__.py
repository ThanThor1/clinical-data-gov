"""
Lớp lưu trữ dùng chung: dữ liệu nằm trên MinIO (S3) hoặc trên đĩa local, code phía trên không cần biết.

Công tắc là biến môi trường LAKE_URI:
    (không đặt)       -> mặc định s3://lakehouse: 3 tầng raw / standardized / ai_ready nằm trong bucket "lakehouse"
                         trên MinIO (cần `docker compose up -d minio minio-init`)
    s3://<bucket>     -> bucket khác trên MinIO
    local             -> 3 tầng nằm trong thư mục data/ của repo (kiểm thử dùng chế độ này, không cần Docker)

Cạnh 3 tầng, kho còn có VÙNG LANDING (landing/hospital_<mã>/<đợt>/): tệp gốc của nguồn có định dạng khác, giữ nguyên
từng byte như bệnh viện gửi, chờ pipeline chuyển sang tầng raw (pipeline/chuyen_doi_nguon.py). Vùng landing không phải
một tầng dữ liệu; đừng nhầm với data/01_landing (bộ dữ liệu tải về, luôn trên đĩa local).

Kết nối MinIO (chỉ dùng khi LAKE_URI bắt đầu bằng s3://):
    S3_ENDPOINT     http://localhost:9000 (mặc định); trong Docker compose là http://minio:9000
    S3_ACCESS_KEY   mặc định minioadmin   (cùng giá trị MINIO_ROOT_USER của dịch vụ minio)
    S3_SECRET_KEY   mặc định minioadmin   (cùng giá trị MINIO_ROOT_PASSWORD)

Đường dẫn là chuỗi: đường dẫn local thường, hoặc "s3://bucket/khóa". Các hàm ở đây (join, exists, listdir, glob, open,
rmtree, copy...) chạy được với cả hai loại. Spark dùng scheme s3a:// (spark_uri), thư viện deltalake dùng s3://
kèm delta_storage_options(). Thư mục đầu vào (data/01_landing, data/02_staging) luôn là đĩa local.
"""

import os
import posixpath
import shutil
from typing import Optional

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, "data")

_S3_SCHEMES = ("s3://", "s3a://", "s3n://")


# ----- cấu hình -----

DEFAULT_LAKE_URI = "s3://lakehouse"


def lake_uri() -> Optional[str]:
    """LAKE_URI (đã chuẩn hóa về s3://), mặc định MinIO s3://lakehouse; None nếu LAKE_URI=local (đĩa local)."""
    uri = os.environ.get("LAKE_URI", "").strip().rstrip("/") or DEFAULT_LAKE_URI
    if uri.lower() in ("local", "file", "disk"):
        return None
    return normalize(uri)


def lake_root() -> str:
    """Gốc chứa 3 tầng dữ liệu: bucket MinIO hoặc thư mục data/."""
    return lake_uri() or DATA_DIR


def tier_dir(ten_tang: str) -> str:
    """Thư mục của một tầng: raw, standardized hoặc ai_ready."""
    return join(lake_root(), ten_tang)


def landing_dir() -> str:
    """Vùng landing trong kho: tệp gốc của nguồn khác định dạng (không sửa, không xóa)."""
    return join(lake_root(), "landing")


def s3_endpoint() -> str:
    return os.environ.get("S3_ENDPOINT", "http://localhost:9000")


def s3_credentials() -> tuple:
    return os.environ.get("S3_ACCESS_KEY", "minioadmin"), os.environ.get("S3_SECRET_KEY", "minioadmin")


def normalize(path: str) -> str:
    """s3a://, s3n:// -> s3://"""
    for scheme in _S3_SCHEMES[1:]:
        if path.startswith(scheme):
            return "s3://" + path[len(scheme):]
    return path


def is_remote(path: str) -> bool:
    return str(path).startswith(_S3_SCHEMES)


def spark_uri(path: str) -> str:
    """Địa chỉ cho Spark: s3:// -> s3a://; đường dẫn local giữ nguyên."""
    path = normalize(path)
    return "s3a://" + path[len("s3://"):] if is_remote(path) else path


def delta_storage_options(path: str) -> Optional[dict]:
    """storage_options cho deltalake.DeltaTable; None với đường dẫn local."""
    if not is_remote(path):
        return None
    khoa, bi_mat = s3_credentials()
    return {
        "AWS_ENDPOINT_URL": s3_endpoint(),
        "AWS_ACCESS_KEY_ID": khoa,
        "AWS_SECRET_ACCESS_KEY": bi_mat,
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true" if s3_endpoint().startswith("http://") else "false",
        # MinIO không có khóa ghi điều kiện của DynamoDB; pipeline chỉ có MỘT bên ghi (Spark) nên an toàn
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def delta_table(path: str, **kwargs):
    """DeltaTable (thư viện deltalake, không cần Java) của đường dẫn local hoặc s3://."""
    from deltalake import DeltaTable
    return DeltaTable(normalize(path), storage_options=delta_storage_options(path), **kwargs)


# ----- hệ thống file -----

_fs_s3 = None
_fs_s3_cau_hinh = None


def _s3():
    """Kết nối s3fs tới MinIO (tạo lại nếu endpoint / khóa đổi, ví dụ trong test)."""
    global _fs_s3, _fs_s3_cau_hinh
    cau_hinh = (s3_endpoint(), s3_credentials())
    if _fs_s3 is None or _fs_s3_cau_hinh != cau_hinh:
        import s3fs
        khoa, bi_mat = cau_hinh[1]
        _fs_s3 = s3fs.S3FileSystem(
            key=khoa, secret=bi_mat, client_kwargs={"endpoint_url": cau_hinh[0]},
            config_kwargs={"s3": {"addressing_style": "path"}}, use_listings_cache=False)
        _fs_s3_cau_hinh = cau_hinh
    return _fs_s3


def _bo_scheme(path: str) -> str:
    return normalize(path)[len("s3://"):]


def join(*parts: str) -> str:
    """Nối đường dẫn: dùng "/" cho s3://, os.path.join cho local."""
    if parts and is_remote(parts[0]):
        return normalize(parts[0]).rstrip("/") + "/" + "/".join(p.strip("/") for p in parts[1:] if p)
    return os.path.join(*parts)


def basename(path: str) -> str:
    return posixpath.basename(normalize(path).rstrip("/")) if is_remote(path) else os.path.basename(path)


def dirname(path: str) -> str:
    return posixpath.dirname(normalize(path).rstrip("/")) if is_remote(path) else os.path.dirname(path)


def ensure_bucket(path: Optional[str] = None) -> None:
    """Tạo bucket nếu chưa có (đường dẫn local: không làm gì)."""
    path = path or lake_root()
    if not is_remote(path):
        return
    bucket = _bo_scheme(path).split("/")[0]
    if not _s3().exists(bucket):
        _s3().mkdir(bucket)


def makedirs(path: str) -> None:
    """Tạo thư mục. Trên S3 không có thư mục thật nên chỉ đảm bảo bucket tồn tại."""
    if is_remote(path):
        ensure_bucket(path)
    else:
        os.makedirs(path, exist_ok=True)


def exists(path: str) -> bool:
    return _s3().exists(_bo_scheme(path)) if is_remote(path) else os.path.exists(path)


def isfile(path: str) -> bool:
    return _s3().isfile(_bo_scheme(path)) if is_remote(path) else os.path.isfile(path)


def isdir(path: str) -> bool:
    return _s3().isdir(_bo_scheme(path)) if is_remote(path) else os.path.isdir(path)


def listdir(path: str) -> list:
    """Tên các mục con trực tiếp (như os.listdir); thư mục không tồn tại -> []."""
    if not is_remote(path):
        return os.listdir(path) if os.path.isdir(path) else []
    try:
        muc = _s3().ls(_bo_scheme(path), detail=False)
    except FileNotFoundError:
        return []
    return sorted(posixpath.basename(m.rstrip("/")) for m in muc)


def glob(mau: str) -> list:
    """Giống glob.glob (sắp xếp theo tên); mẫu s3:// trả về đường dẫn s3://."""
    if not is_remote(mau):
        import glob as _glob
        return sorted(_glob.glob(mau))
    return sorted("s3://" + p for p in _s3().glob(_bo_scheme(mau)))


def walk_files(path: str) -> list:
    """Đường dẫn tương đối (dấu "/") của mọi file dưới path, theo thứ tự tên."""
    if not is_remote(path):
        ket_qua = []
        for goc, _, ten_file in os.walk(path):
            ket_qua += [os.path.relpath(os.path.join(goc, f), path).replace(os.sep, "/") for f in ten_file]
        return sorted(ket_qua)
    goc = _bo_scheme(path).rstrip("/")
    return sorted(p[len(goc) + 1:] for p in _s3().find(goc))


def open(path: str, mode: str = "rb", **kwargs):  # noqa: A001 - cố ý trùng tên hàm dựng sẵn, như os.open
    """Mở file local hoặc s3:// (đọc / ghi); ghi file local sẽ tự tạo thư mục cha."""
    import builtins
    if is_remote(path):
        return _s3().open(_bo_scheme(path), mode, **kwargs)
    if "w" in mode or "a" in mode:
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    return builtins.open(path, mode, **kwargs)


def size(path: str) -> int:
    return _s3().size(_bo_scheme(path)) if is_remote(path) else os.path.getsize(path)


def rmtree(path: str) -> None:
    """Xóa thư mục / tiền tố cùng mọi thứ bên trong (không có thì bỏ qua)."""
    if is_remote(path):
        # Xóa TỪNG object (DeleteObject), không dùng lệnh xóa hàng loạt DeleteObjects của s3fs: botocore mới gửi
        # checksum CRC thay cho Content-MD5 nên MinIO bản 2024 từ chối (MissingContentMD5)
        from concurrent.futures import ThreadPoolExecutor
        cac_khoa = _s3().find(_bo_scheme(path)) if _s3().exists(_bo_scheme(path)) else []
        with ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(_s3().rm_file, cac_khoa))
    elif os.path.isdir(path):
        shutil.rmtree(path)


def copy(nguon: str, dich: str) -> None:
    """Sao chép một file, nguồn và đích có thể là local hoặc s3:// (kể cả khác loại)."""
    if is_remote(nguon) and is_remote(dich):
        _s3().copy(_bo_scheme(nguon), _bo_scheme(dich))
        return
    with open(nguon, "rb") as vao, open(dich, "wb") as ra:
        shutil.copyfileobj(vao, ra)


def upload_tree(thu_muc_local: str, dich: str) -> int:
    """Chép cả thư mục local lên dich (local hoặc s3://); trả về số file."""
    n = 0
    for tuong_doi in walk_files(thu_muc_local):
        copy(os.path.join(thu_muc_local, *tuong_doi.split("/")), join(dich, tuong_doi))
        n += 1
    return n
