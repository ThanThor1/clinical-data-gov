"""
Phiên bản code của PIPELINE (bên gọi governance-api): pipeline tự tính và gửi kèm khi mở lần chạy / ghi phiên bản bảng
/ kiểm tra lệch đầu ra. Nền tảng governance không biết code của các pipeline nó quản lý.
"""

import glob
import hashlib
import os
import subprocess
from functools import lru_cache

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

# Mã nguồn quyết định đầu ra của pipeline (đổi file nào là phiên bản code đổi)
MA_NGUON_PIPELINE = ("pipeline/*.py", "governance/*.py", "governance_client/*.py", "sources/*.yaml")


@lru_cache(maxsize=1)
def _git_describe() -> str:
    try:
        ket_qua = subprocess.run(["git", "describe", "--always", "--dirty"], cwd=ROOT,
                                 capture_output=True, text=True, timeout=5)
        if ket_qua.returncode == 0 and ket_qua.stdout.strip():
            return ket_qua.stdout.strip()
    except (OSError, subprocess.SubprocessError):
        pass
    return os.environ.get("CODE_VERSION", "")


@lru_cache(maxsize=1)
def source_hash() -> str:
    """SHA-256 (12 ký tự đầu) nội dung mã nguồn quyết định đầu ra: pipeline/*.py, governance/*.py, sources/*.yaml."""
    bam = hashlib.sha256()
    for mau in MA_NGUON_PIPELINE:
        for duong_dan in sorted(glob.glob(os.path.join(ROOT, mau))):
            bam.update(os.path.relpath(duong_dan, ROOT).encode())
            with open(duong_dan, "rb") as f:
                bam.update(f.read())
    return bam.hexdigest()[:12]


def get_code_version() -> str:
    """
    Phiên bản code đang chạy: '<git describe>+src.<băm mã nguồn>', ví dụ '5b38172-dirty+src.3fa1c09b2e7d'.
    git describe chỉ thêm '-dirty' (không đổi khi sửa tiếp code chưa commit) nên kèm băm NỘI DUNG mã nguồn:
    sửa một dòng code pipeline là phiên bản đổi. Không có git (ví dụ trong container) -> biến môi trường CODE_VERSION.
    Đang bật lỗi pipeline giả lập (PIPELINE_LOI_GIA_LAP, xem pipeline/inject_errors.py) -> thêm '+loi.<tên lỗi>',
    vì code chạy thật lúc đó khác code gốc.
    """
    phien_ban = f"{_git_describe() or 'khong-git'}+src.{source_hash()}"
    loi = os.environ.get("PIPELINE_LOI_GIA_LAP", "")
    return phien_ban + (f"+loi.{loi}" if loi else "")


