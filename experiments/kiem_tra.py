"""Kiểm tra máy trước khi chạy thật:  python -m experiments.kiem_tra   -> OK / LỖI từng mục (mã thoát 1 nếu có LỖI)."""

import importlib.metadata as md
import os
import socket
import subprocess
import sys
import uuid

from experiments.chung import duong_dan as dd
from experiments.luu import git

RAM_TRONG_TOI_THIEU_GB = 4


def _cong_mo(cong: int) -> bool:
    with socket.socket() as s:
        s.settimeout(1)
        return s.connect_ex(("127.0.0.1", cong)) == 0


def tag():
    if git("rev-parse", "-q", "--verify", f"refs/tags/{dd.TAG}").returncode:
        return False, f"chưa có tag {dd.TAG}: git fetch --tags"
    khac = [d for d in git("diff", "--name-only", dd.TAG, "--", ".", ":!experiments/ket_qua").stdout.splitlines() if d]
    moi = [d[3:] for d in git("status", "--porcelain", "--", ".", ":!experiments/ket_qua").stdout.splitlines()
           if d.startswith("??") and d.endswith(".py")]
    return not khac and not moi, "code đúng " + dd.TAG if not khac and not moi else f"khác tag ở: {', '.join((khac + moi)[:8])}"


def du_lieu():
    can = [os.path.join(dd.LANDING, t) for t in ("patient.csv", "lab.csv", "vitalPeriodic.csv", "apacheApsVar.csv")]
    can += [os.path.join(dd.LANDING, "challenge2012", t) for t in ("set-a.tar.gz", "Outcomes-a.txt")]
    thieu = [os.path.relpath(t, dd.ROOT) for t in can if not os.path.isfile(t)]
    return not thieu, "đủ 6 tệp trong data/01_landing" if not thieu else "thiếu " + ", ".join(thieu)


def minio():
    try:
        import s3fs

        fs = s3fs.S3FileSystem(key=dd.S3_ACCESS_KEY, secret=dd.S3_SECRET_KEY,
                               client_kwargs={"endpoint_url": dd.S3_ENDPOINT}, use_listings_cache=False)
        fs.ls("")
        return True, f"MinIO {dd.S3_ENDPOINT}"
    except Exception as loi:
        return False, (f"MinIO {dd.S3_ENDPOINT} không trả lời ({type(loi).__name__}): "
                       "docker compose -f experiments/docker-compose.yml up -d --wait")


def postgres():
    try:
        import psycopg

        with psycopg.connect(dd.PG_URL, connect_timeout=5) as kn:
            quyen = kn.execute("SELECT rolcreatedb OR rolsuper FROM pg_roles WHERE rolname = current_user").fetchone()[0]
        return bool(quyen), "PostgreSQL (E5, E6)" + ("" if quyen else ": tài khoản không được tạo database")
    except Exception as loi:
        return False, (f"PostgreSQL không trả lời ({type(loi).__name__}): "
                       "docker compose -f experiments/docker-compose.yml up -d --wait")


def java():
    r = subprocess.run(["java", "-version"], capture_output=True, text=True)
    dong = (r.stderr or r.stdout).splitlines()[0]
    so = int(dong.split('"')[1].split(".")[0].split("-")[0])
    return so >= 17, f"{dong}" + ("" if so >= 17 else " (cần 17 trở lên)")


def goi_python():
    can = {"pyspark": "4.2.0", "delta-spark": "4.4.1", "great_expectations": "1.25.0", "psutil": None, "matplotlib": None}
    sai = []
    for ten, pb in can.items():
        try:
            co = md.version(ten)
            if pb and co != pb:
                sai.append(f"{ten} {co} (cần {pb})")
        except md.PackageNotFoundError:
            sai.append(f"thiếu {ten}")
    return not sai, "đủ gói Python" if not sai else ", ".join(sai) + ": pip install -r requirements.txt -r experiments/requirements.txt"


def ram():
    import psutil

    trong = psutil.virtual_memory().available / 1024 ** 3
    return trong >= RAM_TRONG_TOI_THIEU_GB, f"RAM còn trống {trong:.1f} GB (cần >= {RAM_TRONG_TOI_THIEU_GB} GB; tắt bớt ứng dụng)"


def dia():
    trong = dd.dia_trong_gb()
    return trong >= dd.DIA_TRONG_TOI_THIEU_GB, f"đĩa còn trống {trong:.0f} GB (cần >= {dd.DIA_TRONG_TOI_THIEU_GB} GB)"


def da_tat():
    import psutil

    mo = [ten for ten, cong in (("dashboard :8501", 8501), ("Airflow :8088", 8088)) if _cong_mo(cong)]
    for tt in psutil.process_iter(["cmdline"]):
        lenh = " ".join(tt.info["cmdline"] or [])
        for dau, ten in (("streamlit run", "streamlit"), ("-m simulator", "simulator"), ("pipeline.lich_chay", "lịch chạy pipeline"),
                         ("experiments.chay", "một thực nghiệm khác")):
            if dau in lenh and "kiem_tra" not in lenh and tt.pid != os.getpid():
                mo.append(f"{ten} (pid {tt.pid})")
    return not mo, "dashboard / Airflow / simulator đã tắt" if not mo else "còn chạy: " + ", ".join(sorted(set(mo)))


def ghi_thu():
    os.makedirs(dd.KET_QUA, exist_ok=True)
    tep, ma = os.path.join(dd.KET_QUA, f".thu_{uuid.uuid4().hex[:8]}.csv"), uuid.uuid4().hex
    try:
        with open(tep, "w") as f:
            f.write(ma)
        with open(tep) as f:
            ok = f.read() == ma
    finally:
        if os.path.exists(tep):
            os.remove(tep)
    trong_docker = os.path.exists("/.dockerenv")
    return ok and not trong_docker, (f"ghi và đọc lại được {os.path.relpath(dd.KET_QUA, dd.ROOT)}/"
                                     + (" nhưng đang ở TRONG container: chạy harness trên máy thật" if trong_docker else ""))


def push():
    nhanh = git("branch", "--show-current").stdout.strip()
    r = git("push", "--dry-run", "origin", f"HEAD:refs/heads/{nhanh}", timeout=60)
    return r.returncode == 0, f"push được nhánh {nhanh}" if r.returncode == 0 else f"push nhánh {nhanh}: {r.stderr.strip()[:200]}"


CAC_MUC = [("Code", tag), ("Dữ liệu", du_lieu), ("Java", java), ("Gói Python", goi_python), ("MinIO", minio),
           ("PostgreSQL", postgres), ("RAM", ram), ("Đĩa", dia), ("Dịch vụ khác", da_tat), ("Ghi kết quả", ghi_thu),
           ("git push", push)]


def main() -> int:
    hong = 0
    for ten, ham in CAC_MUC:
        try:
            ok, mo_ta = ham()
        except Exception as loi:
            ok, mo_ta = False, f"{type(loi).__name__}: {loi}"
        hong += not ok
        print(f"[{'OK ' if ok else 'LỖI'}] {ten:<13} {mo_ta}")
    print("\nSẵn sàng chạy." if not hong else f"\nCòn {hong} mục LỖI, xử lý xong rồi chạy lại lệnh này.")
    return 1 if hong else 0


if __name__ == "__main__":
    sys.exit(main())
