"""
Môi trường riêng của một thực nghiệm: kho riêng trên MinIO (s3://<bucket>/<tên>), metadata DB riêng, khóa riêng, nơi nhận sự
kiện OpenLineage riêng. Không đụng s3://lakehouse, metadata.db hay data/02_staging của repo.

Hai chế độ:
    sqlite  API chạy trong tiến trình, metadata DB là tệp SQLite trong experiments/_lam_viec/<tên>/   (D, E1, E2, E3, E4)
    pg      API là tiến trình riêng gọi qua HTTP, metadata DB là một database PostgreSQL riêng         (E5, E6)

Biến môi trường phải đặt TRƯỚC khi import pipeline / catalog_access (hằng RAW_DIR, DEFAULT_DB_PATH tính lúc import), nên
MoiTruong(...) là việc đầu tiên một thực nghiệm làm; mỗi tiến trình chỉ dùng một môi trường.
"""

import contextlib
import json
import os
import secrets
import socket
import subprocess
import sys
import time

from experiments.chung import duong_dan as dd
from experiments.chung.khung import doc_json, ghi_json

STAGING_GOC = os.path.join(dd.LAM_VIEC, "staging_goc")
NGAY_GOC = (2026, 1, 5)              # đợt gửi mang ngày cố định: tên lô giống nhau trên mọi máy, mọi ngày chạy
DOT_3 = "2026-01-05_20-00-00"

# Biến của người dùng có thể làm lệch thực nghiệm: bỏ hết trước khi đặt biến của harness
BIEN_BO = ("PIPELINE_LOI_GIA_LAP", "PIPELINE_DRIFT_CHECK", "GOVERNANCE_API_URL", "GOVERNANCE_SERVICE_TOKEN",
           "CLINICAL_GOV_DB", "CONTRACTS_DIR", "SOURCES_DIR", "POLICIES_FILE", "OPENLINEAGE_ENABLED",
           "OPENLINEAGE_CHO_GIAY", "SPARK_SHUFFLE_PARTITIONS", "SPARK_DRIVER_HOST", "SPARK_EXECUTOR_MEMORY",
           "PIPELINE_LOCK_FILE", "PATIENT_HASH_KEY_FILE", "AUDIT_LOG_KEY_FILE", "GOVERNANCE_API_KEY_FILE")


def _khoa_rieng() -> dict:
    """Khóa HMAC của thực nghiệm (sinh một lần, giữ lại để chạy tiếp được); không dùng .secrets/ của repo."""
    tep = os.path.join(dd.LAM_VIEC, "khoa.json")
    khoa = doc_json(tep)
    if not khoa:
        khoa = {k: secrets.token_hex(16) for k in ("PATIENT_HASH_SECRET", "AUDIT_LOG_SECRET", "GOVERNANCE_API_SECRET")}
        ghi_json(tep, khoa)
        os.chmod(tep, 0o600)
    return khoa


def _phien_ban_dong_bang() -> str:
    """
    Phiên bản code ghi vào provenance: cố định trong suốt thực nghiệm. `git describe` đổi mỗi lần experiments.luu commit
    kết quả -> pipeline tưởng code đổi, dựng lại toàn bộ và bật bộ so lệch oan. Băm mã nguồn (+src.<...>) vẫn tính thật.
    """
    r = subprocess.run(["git", "describe", "--tags", "--match", dd.TAG, "--abbrev=0"], cwd=dd.ROOT,
                       capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 and r.stdout.strip() else "thuc-nghiem"


class MoiTruong:
    def __init__(self, ten: str, che_do: str = "sqlite", spark_master: str | None = None, tep_log: str | None = None,
                 staging: str | None = None):
        if "pipeline" in sys.modules or "catalog_access" in sys.modules:
            raise RuntimeError("MoiTruong phải được tạo trước khi import pipeline / catalog_access")
        if che_do not in ("sqlite", "pg"):
            raise ValueError(che_do)
        self.ten, self.che_do = ten, che_do
        self.thu_muc = os.path.join(dd.LAM_VIEC, ten)
        os.makedirs(self.thu_muc, exist_ok=True)
        self.tep_log = tep_log or os.path.join(self.thu_muc, "chay.log")
        self.staging = staging or STAGING_GOC
        self.kho = f"s3://{dd.BUCKET}/{ten}"
        self.raw, self.std, self.ai = (f"{self.kho}/{t}" for t in ("raw", "standardized", "ai_ready"))
        self.tep_san_sang = os.path.join(self.thu_muc, "san_sang.json")
        self.tep_ban = os.path.join(self.thu_muc, "vien_dang_hong.json")
        self.ten_db = "cdg_tn_" + "".join(c if c.isalnum() else "_" for c in ten.lower())
        self.db = (dd.PG_URL.rsplit("/", 1)[0] + "/" + self.ten_db if che_do == "pg"
                   else os.path.join(self.thu_muc, "metadata.db"))
        self.tien_trinh_api = None

        self._giu_khoa()
        for bien in BIEN_BO:
            os.environ.pop(bien, None)
        os.environ.update(_khoa_rieng())
        os.environ.update(LAKE_URI=self.kho, S3_ENDPOINT=dd.S3_ENDPOINT, S3_ACCESS_KEY=dd.S3_ACCESS_KEY,
                          S3_SECRET_KEY=dd.S3_SECRET_KEY, SPARK_UI="0", CLINICAL_GOV_DB=self.db,
                          SPARK_MASTER=spark_master or os.environ.get("TN_SPARK_MASTER", "local[*]"),
                          SPARK_DRIVER_MEMORY=os.environ.get("TN_SPARK_DRIVER_MEMORY", "2g"),
                          OPENLINEAGE_DIR=os.path.join(self.thu_muc, "lineage"))
        from governance_client import phien_ban_code

        phien_ban = _phien_ban_dong_bang()
        phien_ban_code._git_describe = lambda: phien_ban
        self._dong_bang_ngay()

    def _giu_khoa(self) -> None:
        """Hai tiến trình không cùng chạy một môi trường (khóa tự nhả khi tiến trình chết)."""
        import fcntl

        self._tep_khoa = open(os.path.join(self.thu_muc, "dang_chay.khoa"), "w")
        try:
            fcntl.flock(self._tep_khoa, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit(f"Môi trường {self.ten} đang được một tiến trình khác dùng") from None

    @staticmethod
    def _dong_bang_ngay() -> None:
        import datetime as _dt

        from pipeline import split_snapshots

        class NgayCoDinh(_dt.datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(*NGAY_GOC, tzinfo=tz)

        split_snapshots.datetime = NgayCoDinh

    # ----- chuẩn bị dữ liệu -----
    def chuan_bi(self, cac_vien: list[str] | None = None, lam_lai: bool = False) -> bool:
        """
        Có raw + DB sạch, đủ viện. Đã sẵn sàng (lần trước bị ngắt) -> dùng tiếp, trả False; dựng mới -> True.
        cac_vien: chỉ nạp các viện này (chế độ thử nhanh).
        """
        import lake

        lake.ensure_bucket(self.kho)
        dau = {"cac_vien": sorted(cac_vien) if cac_vien else "tất cả", "staging": self.staging, "db": self.db}
        if self.staging == STAGING_GOC:
            self.tao_staging_goc()
        if not lam_lai and doc_json(self.tep_san_sang) == dau and self._con_du():
            self.mo_api()
            return False
        with contextlib.suppress(FileNotFoundError):
            os.remove(self.tep_san_sang)
        self.dong_api()
        self._xoa_db()
        lake.rmtree(self.kho)
        self.mo_api()
        with self.im_lang():
            from pipeline.ingest_raw import register_raw_tables
            from pipeline.split_snapshots import split_into_timestamps

            split_into_timestamps(self._staging_chon(cac_vien), self.raw)
            register_raw_tables(raw_dir=self.raw)
        ghi_json(self.tep_ban, [])
        ghi_json(self.tep_san_sang, dau)
        return True

    def lam_moi_dau_ra(self) -> None:
        """Giữ raw, xóa standardized / AI-ready và metadata DB: lần chạy kế tiếp là 'chạy đầy đủ lần đầu'."""
        import lake
        from pipeline.ingest_raw import register_raw_tables

        self.dong_api()
        self._xoa_db()
        lake.rmtree(self.std)
        lake.rmtree(self.ai)
        self.mo_api()
        with self.im_lang():
            register_raw_tables(raw_dir=self.raw)

    def _con_du(self) -> bool:
        import lake

        if not lake.isdir(self.raw):
            return False
        if self.che_do == "sqlite":
            return os.path.exists(self.db)
        import psycopg

        with psycopg.connect(dd.PG_URL, autocommit=True) as kn:
            return kn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (self.ten_db,)).fetchone() is not None

    def tao_staging_goc(self) -> None:
        """Tách landing -> staging RIÊNG (data/02_staging có thể đang là bản --top 3 của demo)."""
        xong = os.path.join(STAGING_GOC, "_xong")
        if os.path.exists(xong):
            return
        import shutil

        shutil.rmtree(STAGING_GOC, ignore_errors=True)
        os.makedirs(STAGING_GOC)
        with self.im_lang():
            from pipeline import source_adapters, split_hospitals

            split_hospitals.main(staging_dir=STAGING_GOC)
            source_adapters.main(staging_dir=STAGING_GOC, sources_dir=os.path.join(dd.ROOT, "sources"))
        open(xong, "w").close()

    def vien_thu_nhanh(self, them: tuple = ()) -> list[str]:
        """Chế độ --thu-nhanh: 3 viện eICU đông bệnh nhân nhất (tất định), cộng `them` (vd. ("c2012",))."""
        self.tao_staging_goc()
        so = {}
        for t in os.listdir(STAGING_GOC):
            ma = t[len("hospital_"):]
            if t.startswith("hospital_") and ma.isdigit():
                with open(os.path.join(STAGING_GOC, t, "patient.csv"), encoding="utf-8") as f:
                    so[ma] = sum(1 for _ in f) - 1
        return sorted(so, key=lambda v: (-so[v], int(v)))[:3] + list(them)

    def _staging_chon(self, cac_vien) -> str:
        if not cac_vien:
            return self.staging
        import shutil

        chon = os.path.join(self.thu_muc, "staging")
        shutil.rmtree(chon, ignore_errors=True)
        os.makedirs(chon)
        for v in cac_vien:
            os.symlink(os.path.join(self.staging, f"hospital_{v}"), os.path.join(chon, f"hospital_{v}"))
        return chon

    def _xoa_db(self) -> None:
        if self.che_do == "sqlite":
            from governance_client import ket_noi

            ket_noi._TRONG_TIEN_TRINH.clear()
            for duoi in ("", "-wal", "-shm"):
                with contextlib.suppress(FileNotFoundError):
                    os.remove(self.db + duoi)
            return
        import psycopg

        with psycopg.connect(dd.PG_URL, autocommit=True) as kn:
            kn.execute(f"DROP DATABASE IF EXISTS {self.ten_db} WITH (FORCE)")
            kn.execute(f"CREATE DATABASE {self.ten_db}")

    def xoa_het(self) -> None:
        """Bỏ kho + DB của môi trường này (CSV kết quả nằm ở chỗ khác, không đụng)."""
        import lake

        self.dung_spark()
        self.dong_api()
        with contextlib.suppress(FileNotFoundError):
            os.remove(self.tep_san_sang)
        lake.rmtree(self.kho)
        if self.che_do == "sqlite":
            self._xoa_db()
        else:
            import psycopg

            with psycopg.connect(dd.PG_URL, autocommit=True) as kn:
                kn.execute(f"DROP DATABASE IF EXISTS {self.ten_db} WITH (FORCE)")

    # ----- governance-api -----
    def mo_api(self) -> None:
        if self.che_do == "sqlite":
            from catalog_access.init_db import init_database

            init_database(self.db, seed_sample_data=False)
            return
        if self.tien_trinh_api is not None and self.tien_trinh_api.poll() is None:
            return
        self.khoi_dong_api()

    def khoi_dong_api(self) -> str:
        """Tiến trình API riêng trên DB của môi trường này; đặt GOVERNANCE_API_URL. Trả về URL."""
        import httpx

        with socket.socket() as so:
            so.bind(("127.0.0.1", 0))
            cong = so.getsockname()[1]
        token = secrets.token_hex(16)
        env = {k: v for k, v in os.environ.items() if k != "GOVERNANCE_API_URL"}
        env.update(CLINICAL_GOV_DB=self.db, GOVERNANCE_SERVICE_TOKEN=token)
        log = open(os.path.join(self.thu_muc, "governance_api.log"), "a")
        self.tien_trinh_api = subprocess.Popen(
            [sys.executable, "-m", "experiments.chung.api_do", "--port", str(cong)], cwd=dd.ROOT, env=env, stdout=log,
            stderr=subprocess.STDOUT)
        url = f"http://127.0.0.1:{cong}"
        for _ in range(600):
            if self.tien_trinh_api.poll() is not None:
                raise RuntimeError(f"governance-api dừng khi khởi động, xem {log.name}")
            with contextlib.suppress(httpx.HTTPError):
                if httpx.get(f"{url}/api/v1/health", timeout=1).status_code == 200:
                    os.environ.update(GOVERNANCE_API_URL=url, GOVERNANCE_SERVICE_TOKEN=token)
                    return url
            time.sleep(0.1)
        raise RuntimeError("governance-api không lên sau 60 giây")

    def dong_api(self) -> None:
        if self.tien_trinh_api is not None and self.tien_trinh_api.poll() is None:
            self.tien_trinh_api.terminate()
            try:
                self.tien_trinh_api.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.tien_trinh_api.kill()
        self.tien_trinh_api = None
        url = os.environ.pop("GOVERNANCE_API_URL", "").rstrip("/")
        ket_noi = sys.modules.get("governance_client.ket_noi")
        khach = ket_noi._HTTP.pop(url, None) if ket_noi else None    # client giữ theo URL, lần mở sau là cổng khác
        if khach is not None:
            khach.close()
        os.environ.pop("GOVERNANCE_SERVICE_TOKEN", None)

    # ----- chạy pipeline -----
    @contextlib.contextmanager
    def im_lang(self):
        """Chữ in của pipeline chỉ vào chay.log."""
        with open(self.tep_log, "a", encoding="utf-8") as f, contextlib.redirect_stdout(f):
            yield

    def spark(self):
        from pipeline.spark_session import get_spark

        # Kết thúc rồi mà API đổi cổng thì listener OpenLineage gửi nhầm chỗ -> phiên mới
        if getattr(self, "_url_spark", None) != os.environ.get("GOVERNANCE_API_URL"):
            self.dung_spark()
        phien = get_spark(f"tn-{self.ten}")
        self._url_spark = os.environ.get("GOVERNANCE_API_URL")
        return phien

    def dung_spark(self) -> None:
        if "pyspark" in sys.modules:
            from pipeline.spark_session import stop_spark

            stop_spark()

    def chay(self, ghi_chu: str) -> dict:
        """Một lần chạy pipeline (đúng luồng vận hành chay_mot_lan). Trả về kết quả + 'giay' (không tính khởi động Spark)."""
        from pipeline import run_pipeline

        phien = self.spark()
        with self.im_lang():
            print(f"\n######## {ghi_chu}", flush=True)
            dau = time.perf_counter()
            kq = run_pipeline.chay_mot_lan(phien, raw_dir=self.raw, std_dir=self.std, ai_dir=self.ai, ghi_chu=ghi_chu)
            kq["giay"] = time.perf_counter() - dau
        return kq

    def trang_thai_run(self, run_id: str) -> str:
        from governance_client import provenance

        return next((r["status"] for r in provenance.get_runs(limit=50) if r["run_id"] == run_id), "")

    # ----- dữ liệu raw: đánh dấu viện bị sửa, khôi phục -----
    def danh_dau_hong(self, vien: str) -> None:
        ban = doc_json(self.tep_ban, []) or []
        if vien not in ban:
            ghi_json(self.tep_ban, ban + [vien])

    def khoi_phuc(self, tat_ca: bool = False) -> list[str]:
        """
        Khôi phục đợt 3 bằng inject_errors.sua_lai() và tắt lỗi code giả lập. tat_ca=True (lúc khởi động / kết thúc): MỌI
        viện có bản sao lưu trong _backup_inject; False (giữa hai lần chạy): chỉ các viện đang bị sửa.
        """
        import lake
        from pipeline import inject_errors

        os.environ.pop(inject_errors.BIEN_LOI_PIPELINE, None)
        if tat_ca:
            cac_vien = [t[len("hospital_"):] for t in lake.listdir(inject_errors.BACKUP_DIR) if t.startswith("hospital_")]
        else:
            cac_vien = doc_json(self.tep_ban, []) or []
        with self.im_lang():
            for v in cac_vien:
                inject_errors.sua_lai(v)
        ghi_json(self.tep_ban, [])
        return cac_vien

    def ghi_de_dot3(self, vien: str, sua) -> dict:
        """Sao lưu đợt 3 của viện, đọc các tệp, gọi sua({tên tệp: DataFrame}) -> tập tên tệp đã đổi, ghi đè, báo gửi lại."""
        import lake
        from pipeline import inject_errors
        from pipeline.ingest_raw import FILE_THEO_LOAI

        thu_muc = inject_errors.get_batch_3_dir(vien)
        if thu_muc is None:
            raise RuntimeError(f"viện {vien} không có đợt 3")
        self.danh_dau_hong(vien)
        with self.im_lang():
            inject_errors.backup_batch_3(vien, thu_muc)
            tep = {t: inject_errors.doc_csv(lake.join(thu_muc, t)) for t in FILE_THEO_LOAI.values()
                   if lake.exists(lake.join(thu_muc, t))}
            doi, thong_tin = sua(tep)
            for t in doi:
                inject_errors.ghi_csv(tep[t], lake.join(thu_muc, t))
            inject_errors._bao_gui_lai(vien, None, None)
        return thong_tin

    def gui_lai_hop_le(self, vien: str, seed: int) -> None:
        """Viện gửi lại đợt 3 HỢP LỆ, cùng nội dung nhưng khác checksum: đảo thứ tự dòng của mọi tệp."""
        def sua(tep):
            doi = []
            for ten, df in tep.items():
                if len(df) > 1:
                    moi = df.sample(frac=1, random_state=seed)
                    if list(moi.index) == list(df.index):
                        moi = df.iloc[::-1]
                    tep[ten] = moi
                    doi.append(ten)
            if not doi:
                raise RuntimeError(f"viện {vien}: mọi tệp đợt 3 chỉ có một dòng, không đổi được checksum")
            return doi, {}
        self.ghi_de_dot3(vien, sua)

    def ket_thuc(self) -> None:
        try:
            self.dung_spark()                        # bị ngắt giữa một lệnh gọi JVM thì có thể lỗi: vẫn phải dừng API
        finally:
            self.dong_api()


# ---------------------------------------------------------------------------
# moi_truong.json
# ---------------------------------------------------------------------------

def _lenh(*lenh) -> str:
    try:
        r = subprocess.run(lenh, capture_output=True, text=True, cwd=dd.ROOT, timeout=20)
        return (r.stdout or r.stderr).strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def thong_tin_may(che_do: str) -> dict:
    import platform
    from importlib.metadata import PackageNotFoundError, version

    import psutil

    def pb(goi):
        try:
            return version(goi)
        except PackageNotFoundError:
            return None

    cpu = platform.processor()
    with contextlib.suppress(OSError):
        cpu = next(d.split(":", 1)[1].strip() for d in open("/proc/cpuinfo") if d.startswith("model name"))
    he = platform.platform()
    with contextlib.suppress(OSError):
        he = next(d.split("=", 1)[1].strip().strip('"') for d in open("/etc/os-release")
                  if d.startswith("PRETTY_NAME")) + f" ({platform.release()})"
    ram = psutil.virtual_memory()
    bien = {k: os.environ[k] for k in sorted(os.environ)
            if k.startswith(("SPARK_", "OPENLINEAGE_", "PIPELINE_", "TN_", "LAKE_", "S3_ENDPOINT")) and "KEY" not in k}
    if che_do == "pg":
        api = "tiến trình riêng, gọi qua HTTP (127.0.0.1)"
    else:
        api = "trong tiến trình (TestClient)"
    return {"thoi_diem": time.strftime("%Y-%m-%d %H:%M:%S"), "commit": _lenh("git", "rev-parse", "HEAD"),
            "tag": _lenh("git", "describe", "--tags", "--always", "--dirty"),
            "cpu": cpu, "so_core_vat_ly": psutil.cpu_count(logical=False), "so_luong": psutil.cpu_count(),
            "ram_gb": round(ram.total / 1024 ** 3, 1), "ram_trong_gb": round(ram.available / 1024 ** 3, 1),
            "dia_trong_gb": round(dd.dia_trong_gb(), 1), "he_dieu_hanh": he,
            "java": _lenh("java", "-version").splitlines()[:1], "python": platform.python_version(),
            "spark": pb("pyspark"), "delta_spark": pb("delta-spark"), "deltalake": pb("deltalake"),
            "great_expectations": pb("great_expectations"), "pandas": pb("pandas"), "numpy": pb("numpy"),
            "metadata_db": "PostgreSQL" if che_do == "pg" else "SQLite", "governance_api": api,
            "kho": f"MinIO {dd.S3_ENDPOINT}", "bien_moi_truong": bien}


def ghi_moi_truong(thu_muc: str, che_do: str) -> None:
    """moi_truong.json: thông tin lần khởi động mới nhất + lịch sử các lần trước (chạy tiếp có thể ở phiên khác)."""
    tep = os.path.join(thu_muc, "moi_truong.json")
    cu = doc_json(tep) or {}
    lich_su = cu.pop("cac_lan_truoc", [])
    if cu:
        lich_su.append({k: cu.get(k) for k in ("thoi_diem", "commit", "tag", "cpu", "ram_trong_gb", "dia_trong_gb")})
    ghi_json(tep, {**thong_tin_may(che_do), "cac_lan_truoc": lich_su})


def json_gon(x) -> str:
    return json.dumps(x, ensure_ascii=False, default=str)
