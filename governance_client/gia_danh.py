"""
Giả danh hóa mã bệnh nhân BÊN PIPELINE: patient_hash = HMAC-SHA256(khóa bí mật, patient_id).

Khóa giả danh thuộc về hệ sinh thái bệnh viện (biến môi trường PATIENT_HASH_SECRET hoặc tệp PATIENT_HASH_KEY_FILE,
mặc định .secrets/patient_hash.key); nền tảng governance không giữ khóa này và không thấy mã bệnh nhân gốc - nó chỉ
kiểm tra (gate3) rằng tầng AI-ready không còn cột định danh.
SHA-256 thường KHÔNG đủ: patientunitstayid chỉ là số nguyên vài trăm nghìn, thử hết các số là dò ngược được; với HMAC,
không có khóa thì không tính được mã giả danh.
"""

import hashlib
import hmac
from typing import Optional

import pandas as pd

from governance_client.khoa import get_key


def get_secret() -> bytes:
    """Khóa bí mật dùng cho HMAC giả danh (xem thứ tự lấy khóa ở đầu file)."""
    return get_key("PATIENT_HASH_SECRET", "PATIENT_HASH_KEY_FILE", "patient_hash.key")


def _chuan_hoa_ma(gia_tri) -> str:
    """141234, 141234.0 và '141234' phải ra cùng một mã giả danh."""
    if isinstance(gia_tri, float) and gia_tri.is_integer():
        gia_tri = int(gia_tri)
    return str(gia_tri).strip()


def pseudonymize_id(gia_tri, secret: Optional[bytes] = None) -> str:
    """Mã giả danh (64 ký tự hex) của một mã bệnh nhân."""
    khoa = secret if secret is not None else get_secret()
    return hmac.new(khoa, _chuan_hoa_ma(gia_tri).encode("utf-8"), hashlib.sha256).hexdigest()


def pseudonymize_series(cot: pd.Series, secret: Optional[bytes] = None) -> pd.Series:
    """Giả danh cả một cột (đọc khóa một lần cho cả cột)."""
    khoa = secret if secret is not None else get_secret()
    return cot.map(lambda x: pseudonymize_id(x, khoa))


def pseudonymize_spark(sdf, cot_nguon: str = "patient_id", cot_dich: str = "patient_hash",
                       secret: Optional[bytes] = None):
    """
    Thêm cột `cot_dich` = HMAC-SHA256(khóa, `cot_nguon`) vào DataFrame Spark, cho kết quả trùng khớp
    pseudonymize_id. Viết bằng hàm có sẵn của Spark (sha2, unhex, concat) theo RFC 2104:
        HMAC(K, m) = SHA256((K' xor opad) || SHA256((K' xor ipad) || m))
    -> chạy trong JVM của executor, không cần UDF Python.

    Khóa (đã XOR với ipad / opad) KHÔNG được viết thành hằng số trong biểu thức: hằng số nằm trong kế hoạch
    truy vấn và hiện lên giao diện Spark UI (cổng 4040), ai xem được UI là suy ra được khóa. Thay vào đó
    khóa đi vào job qua một bảng 1 dòng ghép bằng broadcast join; kế hoạch chỉ ghi tên cột.
    """
    from pyspark.sql import functions as F

    khoa = secret if secret is not None else get_secret()
    if len(khoa) > 64:                    # khóa dài hơn khối 64 byte thì băm trước (RFC 2104)
        khoa = hashlib.sha256(khoa).digest()
    khoa = khoa.ljust(64, b"\0")
    # Đúng 1 phân vùng: dữ liệu cục bộ đi vào JVM qua Python worker, mặc định chia theo số core
    # (local[*] 12 core -> 12 tiến trình Python, gần 1 GB RAM chỉ để chuyển 1 dòng khóa)
    phien = sdf.sparkSession
    bang_khoa = phien.createDataFrame(
        phien.sparkContext.parallelize([(bytes(b ^ 0x36 for b in khoa), bytes(b ^ 0x5C for b in khoa))], 1),
        "_ipad binary, _opad binary")

    thong_diep = F.encode(F.trim(F.col(cot_nguon).cast("string")), "UTF-8")
    trong = F.unhex(F.sha2(F.concat(F.col("_ipad"), thong_diep), 256))
    return (sdf.crossJoin(F.broadcast(bang_khoa))
            .withColumn(cot_dich, F.sha2(F.concat(F.col("_opad"), trong), 256))
            .drop("_ipad", "_opad"))
