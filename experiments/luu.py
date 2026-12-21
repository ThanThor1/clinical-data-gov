"""
Lưu kết quả lên GitHub:  python -m experiments.luu --tn E1

git add experiments/ket_qua/<TN> -> commit "ket qua <TN>: <tiến độ>" -> push nhánh hiện tại. Chỉ commit thư mục kết quả này,
không đụng thay đổi khác đang có trong repo. Push lỗi thì giữ commit cục bộ và cảnh báo (mã thoát vẫn 0).
"""

import argparse
import os
import subprocess
import sys

from experiments.chung import duong_dan as dd
from experiments.chung.khung import doc_json, tinh_tien_do


def git(*lenh, timeout=300) -> subprocess.CompletedProcess:
    # Không hỏi mật khẩu ở terminal: thiếu quyền thì báo lỗi ngay thay vì treo
    return subprocess.run(["git", *lenh], cwd=dd.ROOT, capture_output=True, text=True, timeout=timeout,
                          env={**os.environ, "GIT_TERMINAL_PROMPT": "0"})


def luu(tn: str, thu_nhanh: bool = False) -> int:
    thu_muc = dd.thu_muc_ket_qua(tn, thu_nhanh)
    if not os.path.isdir(thu_muc):
        print(f"Chưa có thư mục {thu_muc}")
        return 1
    tuong_doi = os.path.relpath(thu_muc, dd.ROOT)
    td = doc_json(os.path.join(thu_muc, "tien_do.json")) or {}
    t = tinh_tien_do(td)
    tien_do = f"{t['xong']}/{t['tong']} xong" + (f", {t['that_bai']} THAT_BAI" if t["that_bai"] else "")
    # _thu_nhanh nằm trong .gitignore: chỉ thêm khi gọi rõ --thu-nhanh (thử push ở nhánh nháp); không kèm *.log
    if thu_nhanh:
        r = git("add", "-f", "--", *[os.path.join(tuong_doi, f) for f in sorted(os.listdir(thu_muc))
                                     if f.endswith((".csv", ".json", ".md", ".png"))])
    else:
        r = git("add", "--", tuong_doi)
    if r.returncode:
        print(f"CẢNH BÁO: git add lỗi: {r.stderr.strip()}")
        return 1
    if git("diff", "--cached", "--quiet", "--", tuong_doi).returncode == 0:
        print("Không có kết quả mới để commit")
    else:
        r = git("commit", "-m", f"ket qua {tn}: {tien_do}", "--", tuong_doi)
        if r.returncode:
            print(f"CẢNH BÁO: git commit lỗi: {(r.stderr or r.stdout).strip()}")
            return 1
        print(r.stdout.strip().splitlines()[0])
    nhanh = git("branch", "--show-current").stdout.strip()
    if not nhanh:
        print("CẢNH BÁO: không ở trên nhánh nào (detached HEAD), chưa push. Tạo nhánh: git switch -c ket-qua-<tên>")
        return 0
    try:
        r = git("push", "-u", "origin", f"HEAD:refs/heads/{nhanh}")
        loi = r.stderr.strip() if r.returncode else ""
    except subprocess.TimeoutExpired:
        loi = "quá 5 phút"
    if loi:
        print(f"CẢNH BÁO: push nhánh {nhanh} KHÔNG được, commit vẫn còn trên máy này:\n{loi}\n"
              f"Khi có mạng / quyền: git pull --rebase origin {nhanh} && git push origin {nhanh}")
    else:
        print(f"Đã push nhánh {nhanh}")
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Commit + push kết quả một thực nghiệm")
    p.add_argument("--tn", required=True, choices=dd.CAC_TN)
    p.add_argument("--thu-nhanh", action="store_true", help="kết quả thử nhanh (chỉ để thử push ở nhánh nháp)")
    a = p.parse_args(argv)
    return luu(a.tn, a.thu_nhanh)


if __name__ == "__main__":
    sys.exit(main())
