"""
Chuẩn hóa: tầng RAW -> tầng STANDARDIZED, chạy bằng Apache Spark.

Dữ liệu thật (eICU demo): 186 bệnh viện x 3 đợt x 3 loại = 1.674 file CSV gửi lên, khoảng 2 triệu dòng.

  1. Tìm mọi file gửi lên CÓ BÁO GỬI (raw_submissions: cùng đường dẫn, cùng checksum với bản báo gửi mới nhất; tệp
     ai đó ghi thẳng vào raw mà không báo -> bỏ qua, WARNING UNSUBMITTED_RAW_FILE), đọc dòng tiêu đề, gắn đổi tên cột đã được kỹ sư dữ liệu duyệt (schema_approvals);
     ghi lineage (cả tham số gốc của nguồn khác chuẩn, sources/*.yaml) và cảnh báo nguồn khác định nghĩa;
     kiểm tra quyền đọc từng bảng raw bằng tài khoản pipeline_service (ghi audit; không có quyền thì dừng).
  2. Lập hồ sơ chất lượng cho TẤT CẢ các lô bằng một job Spark mỗi loại dữ liệu (groupBy theo file:
     số ô trống, sai kiểu, ngoài khoảng, ... của từng cột) - xem governance/profiling.py.
     Xử lý tăng dần: hồ sơ được lưu theo checksum file, lần chạy sau chỉ tính cho file mới / bị sửa.
     Lưu ý: Spark đọc nhiều file CSV một lúc thì khớp cột theo VỊ TRÍ, không theo tên. Vì vậy file được
     gom theo dòng tiêu đề và đọc từng nhóm: file bị đổi tên / xóa / thêm cột nằm riêng một nhóm,
     không làm lệch cột của các viện khác.
  3. Cổng gate1 (cấu trúc) + gate2 (giá trị, khung Kahn) chạy trên hồ sơ của từng lô - đây là nơi DUY NHẤT hai cổng
     này chạy, theo thứ tự đợt gửi của từng viện; ghi provenance
     của lô (file, SHA-256, số dòng, ACCEPTED / BLOCKED / SKIPPED). File đã được nhận ở lần chạy trước mà nay
     checksum khác (viện gửi đè lên đợt cũ) -> WARNING RAW_BATCH_MODIFIED rồi kiểm tra lại như lô mới.
  4. Chọn viện phải dựng lại: 3 bảng standardized phân vùng theo viện (source_hospital) và kết quả của một viện chỉ
     phụ thuộc lô của chính viện đó, nên chỉ viện có tập lô đầu vào khác phiên bản đang có (lô mới, lô bị sửa, lô
     vừa bị chặn / hết bị chặn, đổi tên vừa duyệt) được đọc lại từ raw. Code pipeline hoặc hợp đồng đổi -> dựng lại
     toàn bộ. Không viện nào đổi -> giữ nguyên bảng, không đọc raw (vien_can_dung_lai).
  5. Spark đọc lại CHỈ các lô đã qua cổng của các viện đó và chuẩn hóa: đổi tên cột, '> 89' -> 90, Male/Female ->
     M/F/U, giá trị ngoài khoảng hợp lý của hợp đồng -> để trống (đã cảnh báo ở gate2), nhịp tim trung bình
     mỗi bệnh nhân, GCS từ bảng APACHE (không bắt buộc), sinh hiệu dạng dài (nhiệt độ °F -> °C, giá trị phi
     sinh lý -> trống theo luật làm sạch của hợp đồng standardized_vitals).
  6. Kiểm tra đầu ra (CẢ bảng sau khi ghi) có lệch khi code pipeline đổi không (governance/pipeline_drift.py; bảng do
     code tạo ra nên không chạy lại gate1 / gate2), ghi Delta Lake qua write_table_spark (chỉ thay phân vùng của
     các viện dựng lại), ghi phiên bản (dataset_versions, kèm số phiên bản Delta, phiên bản code, hồ sơ đầu ra)
     cùng danh sách lô đầu vào.
  7. Lineage raw -> standardized thu TỰ ĐỘNG từ kế hoạch thực thi của lệnh ghi (OpenLineage,
     governance/openlineage_ingest.py): sửa phép chuẩn hóa ở file này thì bản đồ lineage đổi theo.

Chạy: python -m pipeline.standardize   (từ gốc repo)
"""

import csv
import dataclasses
import os
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import lake
# Mọi trao đổi với nền tảng governance đi qua governance-api (thư viện governance_client)
from governance_client import openlineage as openlineage_ingest
from governance_client.catalog import register_dataset
from governance_client.cong import (check_gate, check_pipeline_drift, get_latest_schema, get_schema_approvals,
                                    load_cached_profiles, save_profiles)
from governance_client.hop_dong import (catalog_metadata, check_source_semantics, contract_label, contract_rule,
                                        find_contract, record_source_lineage)
from governance_client.ho_so import empty_profile, profile_spark
from governance_client.kho import (from_catalog_path, is_delta_table, partition_columns, require_access,
                                   to_catalog_path, write_table_spark)
from governance_client.tiep_nhan import ban_gui_moi_nhat
from governance_client.lineage import record_sample_lineage
from governance_client.provenance import (batch_context, delta_version, direct_input_batches, file_checksum,
                                          get_batches_by_id, get_code_version, get_config_version,
                                          get_latest_version, last_checksums, pipeline_run, record_batch,
                                          record_dataset_version, record_unchanged_version)
from governance_client.vi_pham import report_violation
from pipeline.ingest_raw import FILE_THEO_LOAI, LOAI_TUY_CHON
from pipeline.inject_errors import loi_pipeline
from pipeline.spark_session import get_spark
from pipeline.split_snapshots import danh_sach_vien

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, "data")
RAW_DIR = lake.tier_dir("raw")                  # tầng RAW và STANDARDIZED nằm trên MinIO (mặc định),
STD_DIR = lake.tier_dir("standardized")         # LAKE_URI=local thì trong data/

# Tài khoản dịch vụ của pipeline (vai trò data_engineer trong catalog_access/policies.yaml)
ACTOR = "pipeline_service"

# Đường dẫn file gửi lên -> mã viện (nhóm 1) và đợt gửi (nhóm 2)
MAU_FILE = r"hospital_([^/]+)/([^/]+)/[^/]+$"

# Bảng standardized phân vùng theo viện: mỗi lần chạy chỉ dựng lại (đọc lại raw, ghi lại phân vùng) viện có thay đổi
COT_VIEN = "source_hospital"
BANG_STD = ("standardized_patients", "standardized_labs", "standardized_vitals")


@dataclass(frozen=True)
class FileGui:
    """Một file bệnh viện gửi lên trong một đợt."""
    vien: str
    dot: str
    loai: str
    duong_dan: str
    tieu_de: tuple
    checksum: str
    # Đổi tên cột đã duyệt áp cho file này: ((tên bệnh viện gửi, tên theo hợp đồng, id lần duyệt), ...)
    doi_ten: tuple = ()

    @property
    def bang(self):
        return f"raw_{self.loai}_hospital_{self.vien}"

    @property
    def nhan_lo(self):
        return f"hospital_{self.vien}/{self.dot}"

    @property
    def mo_ta_doi_ten(self):
        return ", ".join(f"{cu} -> {moi} (duyệt #{ma})" for cu, moi, ma in self.doi_ten)


def ap_doi_ten_da_duyet(cac_file, db_path=None):
    """
    Gắn các đổi tên cột đã duyệt (governance/schema_registry.approve_rename) vào file của đúng bảng, khi file
    còn dùng tên mới và chưa có cột theo tên hợp đồng.
    """
    theo_bang = defaultdict(list)
    for a in get_schema_approvals(db_path=db_path):
        theo_bang[a["table_name"]].append(a)
    ket_qua = []
    for f in cac_file:
        doi_ten = tuple((a["source_column"], a["target_column"], a["id"]) for a in theo_bang.get(f.bang, [])
                        if a["source_column"] in f.tieu_de and a["target_column"] not in f.tieu_de)
        ket_qua.append(dataclasses.replace(f, doi_ten=doi_ten) if doi_ten else f)
    return ket_qua


def _khoa_duong_dan(uri):
    """Khóa so khớp đường dẫn file: _metadata.file_path của Spark (file:/..., s3a://...) và đường dẫn của code về cùng một dạng."""
    uri = unquote(uri)
    if lake.is_remote(uri):
        return lake.normalize(uri)
    return os.path.normpath(urlparse(uri).path if "://" in uri or uri.startswith("file:") else uri)


def _doc_tieu_de(duong_dan):
    with lake.open(duong_dan, "r", newline="", encoding="utf-8") as f:
        return tuple(c.strip() for c in next(csv.reader(f), []))


def _khoa_bao_gui(duong_dan_catalog):
    """Đường dẫn catalog trong raw_submissions -> cùng dạng với FileGui.duong_dan (local: tuyệt đối, đã giải symlink)."""
    duong_dan = from_catalog_path(duong_dan_catalog)
    return lake.normalize(duong_dan) if lake.is_remote(duong_dan) else os.path.realpath(duong_dan)


def tim_file_gui(raw_dir=RAW_DIR, db_path=None, bao_chua_gui=False):
    """
    Các file ĐÃ BÁO GỬI trong tầng raw: <raw>/hospital_<mã>/<đợt>/<loại>.csv (raw nằm trên MinIO hoặc đĩa local).
    Pipeline không tin mọi tệp nằm trong raw: tệp không có dòng raw_submissions cùng đường dẫn, hoặc checksum khác bản
    báo gửi mới nhất (bị ghi đè mà không báo), bị bỏ qua. bao_chua_gui=True -> mỗi tệp bị bỏ qua ghi một WARNING
    UNSUBMITTED_RAW_FILE (bên gọi chỉ bật một lần mỗi lần chạy).
    """
    da_gui = {_khoa_bao_gui(p): c for p, c in (ban_gui_moi_nhat(db_path) or {}).items()}
    cac_file, bo_qua = [], []
    for f in _quet_tang_raw(raw_dir):
        (cac_file if da_gui.get(f.duong_dan) == f.checksum else bo_qua).append(f)
    for f in bo_qua:
        print(f"  Bỏ qua {f.nhan_lo}/{lake.basename(f.duong_dan)}: "
              + ("chưa được báo gửi" if f.duong_dan not in da_gui else "nội dung khác bản đã báo gửi"))
        if bao_chua_gui:
            with batch_context(f.nhan_lo):
                report_violation(
                    "UNSUBMITTED_RAW_FILE", "WARNING", f.bang,
                    f"Tệp {f.nhan_lo}/{lake.basename(f.duong_dan)} nằm trong tầng raw nhưng "
                    + ("không có lần báo gửi nào (raw_submissions)" if f.duong_dan not in da_gui else
                       f"SHA-256 {f.checksum[:12]}… khác bản báo gửi mới nhất ({da_gui[f.duong_dan][:12]}…)")
                    + ": không đưa vào lô. Bệnh viện phải gửi qua API (ingest.submit)",
                    key=to_catalog_path(f.duong_dan), blocked=False, in_ra=False, mot_lan_moi_lan_chay=True,
                    db_path=db_path)
    return cac_file


def _quet_tang_raw(raw_dir):
    """Mọi file nằm trong tầng raw theo mẫu <raw>/hospital_<mã>/<đợt>/<loại>.csv, chưa xét đã báo gửi hay chưa."""
    # Đường dẫn local: tuyệt đối, đã giải symlink một lần cho cả thư mục: Spark trả về đúng chuỗi này trong
    # _metadata.file_path nên so khớp được mà không phải xử lý từng file. Đường dẫn s3:// giữ nguyên.
    raw_dir = lake.normalize(raw_dir) if lake.is_remote(raw_dir) else os.path.realpath(raw_dir)
    cac_file = []
    for vien in danh_sach_vien(raw_dir):
        thu_muc_vien = lake.join(raw_dir, f"hospital_{vien}")
        for dot in sorted(lake.listdir(thu_muc_vien)):
            for loai, ten_file in FILE_THEO_LOAI.items():
                duong_dan = lake.join(thu_muc_vien, dot, ten_file)
                if lake.isfile(duong_dan):
                    cac_file.append(FileGui(vien, dot, loai, duong_dan, _doc_tieu_de(duong_dan),
                                            file_checksum(duong_dan)))
    return cac_file


def doc_csv_spark(spark, cac_file):
    """
    Đọc nhiều file CSV cùng loại thành một DataFrame Spark toàn cột chuỗi, thêm cột _file.
    File được gom theo dòng tiêu đề (và đổi tên đã duyệt), mỗi nhóm đọc với đúng tên cột của nó, đổi tên
    các cột đã duyệt về tên hợp đồng, rồi nối các nhóm theo TÊN cột.
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    theo_tieu_de = defaultdict(list)
    for f in cac_file:
        if f.tieu_de:
            theo_tieu_de[(f.tieu_de, f.doi_ten)].append(f.duong_dan)
    ket_qua = None
    for (tieu_de, doi_ten), cac_duong_dan in theo_tieu_de.items():
        schema = T.StructType([T.StructField(c, T.StringType()) for c in tieu_de])
        phan = (spark.read.option("header", True).schema(schema).csv([lake.spark_uri(d) for d in cac_duong_dan])
                .withColumnsRenamed({cu: moi for cu, moi, _ in doi_ten})
                .withColumn("_file", F.col("_metadata.file_path")))
        ket_qua = phan if ket_qua is None else ket_qua.unionByName(phan, allowMissingColumns=True)
    return ket_qua


def lap_ho_so(spark, cac_file, hop_dong, db_path=None):
    """
    Hồ sơ chất lượng của từng file (khóa: đường dẫn). File đã có hồ sơ (cùng checksum, cùng hợp đồng)
    thì dùng lại; các file còn lại gom theo dòng tiêu đề, mỗi nhóm là một job Spark.
    File có đổi tên đã duyệt luôn tính lại và không lưu (hồ sơ phụ thuộc cả việc đổi tên, không chỉ checksum).
    Trả về (hồ sơ theo đường dẫn, số file phải tính mới bằng Spark).
    """
    da_luu = load_cached_profiles({f.checksum for f in cac_file if not f.doi_ten}, hop_dong, db_path)
    ket_qua = {f.duong_dan: da_luu[f.checksum] for f in cac_file if not f.doi_ten and f.checksum in da_luu}
    can_tinh = [f for f in cac_file if f.doi_ten or f.checksum not in da_luu]

    theo_tieu_de = defaultdict(list)
    for f in can_tinh:
        theo_tieu_de[(f.tieu_de, f.doi_ten)].append(f)
    moi_tinh = {}
    for (tieu_de, doi_ten), nhom in theo_tieu_de.items():
        theo_duong_dan = {}
        if tieu_de:
            theo_uri = profile_spark(doc_csv_spark(spark, nhom), hop_dong, nhom="_file", suy_kieu_tu_chuoi=True)
            theo_duong_dan = {_khoa_duong_dan(u): h for u, h in theo_uri.items()}
        doi = {cu: moi for cu, moi, _ in doi_ten}
        for f in nhom:
            # File chỉ có dòng tiêu đề (0 dòng dữ liệu) không xuất hiện trong kết quả groupBy
            ket_qua[f.duong_dan] = (theo_duong_dan.get(_khoa_duong_dan(f.duong_dan))
                                    or empty_profile([doi.get(c, c) for c in tieu_de], hop_dong))
            if not doi_ten:
                moi_tinh[f.checksum] = ket_qua[f.duong_dan]
    save_profiles(moi_tinh, hop_dong, db_path)
    return ket_qua, len(can_tinh)


def bao_file_da_nhan_bi_sua(f, da_nhan, db_path=None):
    """
    File đã được NHẬN ở một lần chạy trước (nội dung đã chảy xuống standardized / AI-ready) nay có checksum khác:
    viện gửi lại đè lên đợt cũ. Lô vẫn đi qua gate1 / gate2 như lô mới (bản sửa có thể đúng), nhưng để lại dấu vết:
    WARNING RAW_BATCH_MODIFIED kèm checksum cũ / mới - phiên bản bảng dựng từ bản cũ không tái tạo lại được từ raw
    nữa. File từng bị chặn rồi được gửi lại thì không báo (nội dung cũ chưa đi đâu). Trả về vi phạm hoặc None.
    """
    cu = da_nhan.get(to_catalog_path(f.duong_dan))
    if cu is None or cu["checksum"] == f.checksum:
        return None
    return report_violation(
        "RAW_BATCH_MODIFIED", "WARNING", f.bang,
        f"File {f.nhan_lo}/{f.duong_dan.rsplit('/', 1)[-1]} đã được nhận ở lần chạy {cu['run_id']} "
        f"(SHA-256 {cu['checksum'][:12]}…) nay có nội dung khác ({f.checksum[:12]}…): lô được kiểm tra lại qua "
        "gate1 / gate2 như lô mới. Phiên bản bảng dựng từ nội dung cũ vẫn truy được checksum cũ nhưng không tái tạo "
        "lại được từ raw", blocked=False, in_ra=True, db_path=db_path)


def kiem_tra_lo(f, ho_so, db_path=None, da_nhan=None):
    """
    Một lô: báo nếu file đã nhận bị sửa, rồi gate1 và gate2 trên hồ sơ của lô, ghi provenance của lô.
    da_nhan: last_checksums(chi_lo_da_nhan=True) - không truyền thì tự đọc. Trả về (đạt?, id lô).
    """
    bao_file_da_nhan_bi_sua(f, last_checksums(True, db_path) if da_nhan is None else da_nhan, db_path)
    dat = True
    for gate in ("gate1", "gate2"):
        dat, _ = check_gate(f.bang, ho_so, gate, db_path)
        if not dat:
            break
    ma_lo = record_batch(f.bang, f"Bệnh viện {f.vien}", f.nhan_lo, f.duong_dan, ho_so["so_dong"],
                         "ACCEPTED" if dat else "BLOCKED", schema_version=get_latest_schema(f.bang, db_path)[0],
                         contract=contract_label(find_contract(f.bang)), db_path=db_path, checksum=f.checksum,
                         mapping=f.mo_ta_doi_ten)
    return dat, ma_lo


def ghi_lo_bo_qua(f, db_path=None):
    """Bảng patient của đợt bị chặn -> lab / vital cùng đợt không được xử lý, vẫn ghi lại là SKIPPED."""
    with lake.open(f.duong_dan, "rb") as tep:
        so_dong = max(sum(1 for _ in tep) - 1, 0)
    return record_batch(f.bang, f"Bệnh viện {f.vien}", f.nhan_lo, f.duong_dan, so_dong, "SKIPPED",
                        contract=contract_label(find_contract(f.bang)), db_path=db_path, checksum=f.checksum)


# ---------------------------------------------------------------------------
# Các phép chuẩn hóa (Spark)
# ---------------------------------------------------------------------------

def _lam_sach(cot_so, luat):
    """Giá trị ngoài khoảng [min, max] của hợp đồng -> để trống (gate2 đã đếm và cảnh báo)."""
    from pyspark.sql import functions as F

    ngoai = F.lit(False)
    if luat["min"] is not None:
        ngoai = ngoai | (cot_so < float(luat["min"]))
    if luat["max"] is not None:
        ngoai = ngoai | (cot_so > float(luat["max"]))
    return F.when(ngoai, F.lit(None).cast("double")).otherwise(cot_so)


def _cot(df, ten):
    """Cột `ten` của DataFrame; không file nào có cột này (cột không bắt buộc) -> cột trống kiểu chuỗi."""
    from pyspark.sql import functions as F

    return df[ten] if ten in df.columns else F.lit(None).cast("string")


def _nguon(df):
    """Cột source_hospital, source_batch lấy từ đường dẫn file gửi lên."""
    from pyspark.sql import functions as F

    vien = F.regexp_extract("_file", MAU_FILE, 1)
    return [vien.alias("source_hospital"),
            F.concat(F.lit("hospital_"), vien, F.lit("/"), F.regexp_extract("_file", MAU_FILE, 2)).alias("source_batch")]


def chuan_hoa_benh_nhan(p, hop_dong_raw, hop_dong_std=None):
    from pyspark.sql import functions as F

    luat_std = (hop_dong_std or find_contract("standardized_patients"))["columns"]
    tuoi = F.trim(p["age"])
    gioi = F.trim(p["gender"])
    can_nang = _lam_sach(p["admissionweight"].try_cast("double"), hop_dong_raw["columns"]["admissionweight"])
    if loi_pipeline() == "can_nang_pound":           # lỗi pipeline giả lập (inject_errors.LOI_PIPELINE)
        can_nang = can_nang * 2.20462
    return p.select(
        p["patientunitstayid"].try_cast("long").alias("patient_id"),
        # age: "> 89" -> 90, ép số (chấp nhận cả "40.0" khi file bị công cụ khác ghi lại), giữ trống
        F.when(tuoi == "> 89", F.lit(90)).otherwise(tuoi.try_cast("double").cast("int")).alias("age"),
        F.when(gioi == "Male", "M").when(gioi == "Female", "F").otherwise("U").alias("gender"),
        can_nang.alias("weight_kg"),
        F.trim(p["unitdischargestatus"]).alias("unitdischargestatus"),
        *_nguon(p),
        # Cột không bắt buộc của ai_ready_encounters (nguồn không gửi -> trống)
        _lam_sach(_cot(p, "admissionheight").try_cast("double"), luat_std["height_cm"]).alias("height_cm"),
        _cot(p, "unitdischargeoffset").try_cast("int").alias("icu_los_min"),
        F.trim(_cot(p, "hospitaldischargestatus")).alias("hospitaldischargestatus"),
        # Mã NGƯỜI (một người nằm ICU nhiều lượt): gate3 kiểm tra, không đưa lên tầng AI-ready
        F.trim(_cot(p, "uniquepid").cast("string")).alias("person_id"),
    )


def nhip_tim_trung_binh(v, hop_dong_raw):
    from pyspark.sql import functions as F

    nhip_tim = _lam_sach(v["heartrate"].try_cast("double"), hop_dong_raw["columns"]["heartrate"])
    return (v.select(v["patientunitstayid"].try_cast("long").alias("patient_id"), nhip_tim.alias("heartrate"))
            .groupBy("patient_id").agg(F.avg("heartrate").alias("heartrate_mean")))


def gcs_theo_benh_nhan(apache, hop_dong_std=None):
    """
    Điểm GCS mỗi bệnh nhân từ bảng APACHE: eyes + motor + verbal (thành phần -1 = không đánh giá -> trống),
    nguồn chỉ ghi tổng thì lấy cột gcs; ngoài [3, 15] -> trống. Nhiều dòng một bệnh nhân -> lấy điểm thấp nhất.
    """
    from pyspark.sql import functions as F

    luat = (hop_dong_std or find_contract("standardized_patients"))["columns"]["gcs"]
    thanh_phan = [F.when(_cot(apache, c).try_cast("int") >= 1, _cot(apache, c).try_cast("int"))
                  for c in ("eyes", "motor", "verbal")]
    tong = thanh_phan[0] + thanh_phan[1] + thanh_phan[2]
    gcs = _lam_sach(F.coalesce(tong, _cot(apache, "gcs").try_cast("int")).cast("double"), luat)
    return (apache.select(apache["patientunitstayid"].try_cast("long").alias("patient_id"), gcs.alias("gcs"))
            .groupBy("patient_id").agg(F.min("gcs").cast("int").alias("gcs")))


def nguong_do_f() -> float:
    """Nhiệt độ trên ngưỡng này coi là °F (hợp đồng standardized_vitals, transform_rules); thiếu -> 45 + cảnh báo."""
    return float(contract_rule("standardized_vitals", "transform_rules.temperature_fahrenheit_above", 45))


def chuan_hoa_sinh_hieu(v, hop_dong_raw, hop_dong_std=None):
    """
    Sinh hiệu dạng dài (mỗi lần đo một dòng). Nhịp tim làm sạch theo hợp đồng raw_vital (giống heartrate_mean);
    các cột khác theo luật làm sạch của hợp đồng standardized_vitals; nhiệt độ > transform_rules.
    temperature_fahrenheit_above (hợp đồng standardized_vitals) coi là °F, đổi sang °C trước.
    """
    from pyspark.sql import functions as F

    luat = (hop_dong_std or find_contract("standardized_vitals"))["columns"]
    so = {c: _cot(v, c).try_cast("double") for c in ("systemicmean", "sao2", "respiration", "temperature")}
    nhiet_do = F.when(so["temperature"] > nguong_do_f(), (so["temperature"] - 32) * 5 / 9).otherwise(so["temperature"])
    return v.select(
        v["patientunitstayid"].try_cast("long").alias("patient_id"),
        v["observationoffset"].try_cast("int").alias("observation_offset"),
        _lam_sach(v["heartrate"].try_cast("double"), hop_dong_raw["columns"]["heartrate"]).alias("heartrate"),
        _lam_sach(so["systemicmean"], luat["systemicmean"]).alias("systemicmean"),
        _lam_sach(so["sao2"], luat["sao2"]).alias("sao2"),
        _lam_sach(so["respiration"], luat["respiration"]).alias("respiration"),
        _lam_sach(nhiet_do, luat["temperature"]).alias("temperature"),
        *_nguon(v),
    )


def chuan_hoa_xet_nghiem(lab):
    return lab.select(
        lab["patientunitstayid"].try_cast("long").alias("patient_id"),
        lab["labname"].alias("lab_name"),
        lab["labresult"].try_cast("double").alias("lab_value"),
        lab["labresultoffset"].try_cast("int").alias("lab_offset"),
        *_nguon(lab),
    )


def dem_lam_sach_sinh_hieu(v, sinh_hieu):
    """Số ô sinh hiệu bị để trống vì phi sinh lý, và số ô nhiệt độ đã đổi °F -> °C (một job Spark)."""
    from pyspark.sql import functions as F

    goc = v.select(*[_cot(v, c).try_cast("double").alias(c)
                     for c in ("systemicmean", "sao2", "respiration", "temperature")])
    sach = sinh_hieu.select("systemicmean", "sao2", "respiration", "temperature")
    dong_goc = goc.agg(*[F.count(c).alias(c) for c in goc.columns],
                       F.count(F.when(F.col("temperature") > nguong_do_f(), 1)).alias("doi_f")).first()
    dong_sach = sach.agg(*[F.count(c).alias(c) for c in sach.columns]).first()
    ket_qua = {c: dong_goc[c] - dong_sach[c] for c in sach.columns}
    ket_qua["temperature_doi_F_sang_C"] = dong_goc["doi_f"]
    return ket_qua


def register_standardized(table_name, file_path, row_count, db_path=None):
    """Đăng ký bảng tầng standardized vào catalog (cột nhạy cảm, mô tả, hợp đồng lấy từ hợp đồng dữ liệu)."""
    register_dataset(
        table_name,
        hospital="Toàn hệ thống",
        tier="standardized",
        owner="Nhóm Kỹ thuật dữ liệu",
        registered_by=ACTOR,
        db_path=db_path,
        file_path=to_catalog_path(file_path),
        row_count=row_count,
        **catalog_metadata(table_name),
    )


def kiem_tra_dau_ra(table_name, ho_so, inputs, db_path=None, phan_cung_dau_vao=None):
    """
    Bảng standardized do code pipeline tạo ra (gate1 / gate2 đã chạy trên từng lô đầu vào): chỉ kiểm tra đầu ra có
    lệch khi code pipeline đổi không (governance/pipeline_drift.py). Trả về True nếu không lệch.
    phan_cung_dau_vao: xem _phan_cung_dau_vao (so trên các viện có đầu vào y hệt khi cùng lúc có lô mới).
    """
    dat, lech = check_pipeline_drift(table_name, ho_so, inputs, db_path, phan_cung_dau_vao)
    if not dat:
        print(f"[CHẶN] {table_name}: đầu ra lệch khi code pipeline đổi:")
        print("\n".join(lech))
    return dat


def _ghi_bang_standardized(spark, table_name, sdf, ho_so, dau_vao, std_dir, db_path, cac_vien=None, pham_vi=None):
    """
    Ghi bảng Delta phân vùng theo viện (qua write_table_spark), ghi phiên bản provenance, đăng ký catalog, rồi thu
    lineage raw -> bảng này từ sự kiện OpenLineage của chính lệnh ghi. pham_vi: chỉ thay phân vùng của các viện này
    (None = ghi lại cả bảng). `ho_so`: hồ sơ của CẢ bảng sau khi ghi. Trả về id phiên bản.
    """
    duong_dan = lake.join(std_dir, table_name)
    so_dong = ho_so["so_dong"]
    moc = openlineage_ingest.vi_tri(spark, db_path)
    write_table_spark(spark, ACTOR, table_name, sdf, path=duong_dan, db_path=db_path, phan_vung=COT_VIEN,
                      chi_thay=pham_vi)
    ma_phien_ban = record_dataset_version(table_name, "standardized", duong_dan, so_dong, dau_vao,
                                          db_path=db_path, ho_so=ho_so)
    register_standardized(table_name, duong_dan, so_dong, db_path)
    openlineage_ingest.thu_lineage(spark, table_name, duong_dan, sdf.columns, moc, db_path, cac_vien, pham_vi)
    return ma_phien_ban


def _ghi_lineage_truoc_cong(spark, cac_vien, db_path):
    """
    Lineage phải có TRƯỚC khi chạy cổng (để vi phạm chỉ ra được cột / bảng bị ảnh hưởng): tham số gốc của nguồn khác
    chuẩn -> raw (sổ đăng ký nguồn: bộ chuyển Challenge 2012 không chạy trong Spark nên OpenLineage không thấy).
    Cạnh raw -> standardized -> ai_ready do OpenLineage thu SAU khi ghi bảng (lần chạy trước đã có thì cổng dùng; viện
    chưa có cạnh thì tra theo viện cùng loại bảng - governance/lineage.py). Không có OpenLineage -> ghi danh sách viết
    tay ngay từ đầu.
    """
    ly_do = openlineage_ingest.ly_do_tat(spark)
    if ly_do is not None:
        print(f"CẢNH BÁO: OpenLineage không chạy ({ly_do[:200]}): lineage giữa các tầng dùng danh sách viết tay "
              "(governance/lineage.py), có thể lệch với code biến đổi.", file=sys.stderr)
        record_sample_lineage(db_path, cac_vien)
    record_source_lineage(cac_vien, db_path)


def _kiem_tra_nguon_va_quyen(cac_file, cac_vien, db_path):
    """Cảnh báo nguồn định nghĩa cột khác hợp đồng (SEMANTIC_MISMATCH); kiểm tra (và ghi audit) quyền đọc mỗi bảng raw."""
    check_source_semantics(cac_vien, db_path)
    for bang in sorted({f.bang for f in cac_file}):
        require_access(ACTOR, bang, "read", db_path=db_path)


def _lap_ho_so_moi_loai(spark, cac_file, hop_dong, db_path):
    """Một job Spark cho mỗi loại dữ liệu: hồ sơ chất lượng của mọi lô. Trả về (hồ sơ theo đường dẫn, số file tính mới)."""
    ho_so, so_moi = {}, 0
    for loai in FILE_THEO_LOAI:
        theo_loai, moi = lap_ho_so(spark, [f for f in cac_file if f.loai == loai], hop_dong[loai], db_path)
        ho_so.update(theo_loai)
        so_moi += moi
    print(f"Hồ sơ chất lượng: {so_moi} file tính mới bằng Spark, {len(cac_file) - so_moi} file không đổi dùng lại hồ sơ cũ")
    return ho_so, so_moi


def _kiem_tra_mot_dot(lo, vien, dot, ho_so, db_path, ket_qua, trang_thai, da_nhan):
    """
    gate1 + gate2 cho các lô của một đợt gửi. Bảng patient bị chặn -> các bảng khác cùng đợt SKIPPED.
    Trả về [(file, mã lô)] được nhận và đợt có đạt trọn vẹn không.
    """
    f_p = lo.get("patient")
    dat_p, ma = kiem_tra_lo(f_p, ho_so[f_p.duong_dan], db_path, da_nhan) if f_p is not None else (False, None)
    if f_p is not None:
        trang_thai[("patient", "ACCEPTED" if dat_p else "BLOCKED")] += 1
    if not dat_p:
        ket_qua["bi_chan"].append(f"raw_patient_hospital_{vien} / {dot}")
        for loai in ("vital", "lab", *LOAI_TUY_CHON):
            if loai in lo:
                ghi_lo_bo_qua(lo[loai], db_path)
                trang_thai[(loai, "SKIPPED")] += 1
        return [], False

    nhan, dot_dat = [(f_p, ma)], True
    for loai in ("vital", "lab", *LOAI_TUY_CHON):
        f = lo.get(loai)
        if f is None:
            if loai not in LOAI_TUY_CHON:              # bảng không bắt buộc: đợt không gửi vẫn được nhận
                dot_dat = False
                ket_qua["bi_chan"].append(f"raw_{loai}_hospital_{vien} / {dot} (thiếu file)")
            continue
        dat, ma = kiem_tra_lo(f, ho_so[f.duong_dan], db_path, da_nhan)
        trang_thai[(loai, "ACCEPTED" if dat else "BLOCKED")] += 1
        if dat:
            nhan.append((f, ma))
        else:
            dot_dat = False
            ket_qua["bi_chan"].append(f"{f.bang} / {dot}")
    return nhan, dot_dat


def _kiem_tra_cac_lo(cac_file, cac_vien, ho_so, db_path, ket_qua):
    """
    Cổng kiểm tra từng lô, theo thứ tự đợt gửi của từng viện (schema registry so với đợt trước).
    Trả về (file đã nhận theo loại, mã lô đã nhận theo loại).
    """
    theo_lo = defaultdict(dict)
    for f in cac_file:
        theo_lo[(f.vien, f.dot)][f.loai] = f
    chap_nhan = {loai: [] for loai in FILE_THEO_LOAI}
    ma_lo = {loai: [] for loai in FILE_THEO_LOAI}
    trang_thai = Counter()
    da_nhan = last_checksums(chi_lo_da_nhan=True, db_path=db_path)       # đọc trước các lô ghi ở lần chạy này
    for vien in cac_vien:
        for dot in sorted(d for v, d in theo_lo if v == vien):
            ket_qua["so_dot"] += 1
            with batch_context(f"hospital_{vien}/{dot}"):
                nhan, dot_dat = _kiem_tra_mot_dot(theo_lo[(vien, dot)], vien, dot, ho_so, db_path, ket_qua,
                                                  trang_thai, da_nhan)
            for f, ma in nhan:
                chap_nhan[f.loai].append(f)
                ma_lo[f.loai].append(ma)
            ket_qua["so_dot_dat"] += int(dot_dat)
    ket_qua["trang_thai_lo"] = {f"{loai}:{tt}": so for (loai, tt), so in sorted(trang_thai.items())}
    print("Kết quả cổng kiểm tra theo lô:", ", ".join(f"{k} {v}" for k, v in ket_qua["trang_thai_lo"].items()))
    return chap_nhan, ma_lo


# ---------------------------------------------------------------------------
# Dựng lại theo viện: bảng standardized phân vùng theo source_hospital, chỉ viện có thay đổi được đọc lại từ raw
def _dau_vao_bang(ma_lo):
    """Lô đầu vào của từng bảng standardized (id lô đã nhận theo loại dữ liệu)."""
    return {"standardized_patients": ma_lo["patient"] + ma_lo["vital"] + ma_lo["apache"],
            "standardized_labs": ma_lo["lab"], "standardized_vitals": ma_lo["vital"]}


def _dau_vao_theo_vien(cac_lo):
    """{viện: tập (bảng raw, file, checksum, đổi tên đã áp)} của các lô."""
    ket_qua = defaultdict(set)
    for b in cac_lo:
        ket_qua[b["table_name"].rsplit("_hospital_", 1)[1]].add(
            (b["table_name"], b["source_file"], b["checksum"], b["mapping"] or ""))
    return ket_qua


def vien_can_dung_lai(table_name, duong_dan, ma_lo, db_path=None):
    """
    Các viện phải dựng lại của một bảng standardized. Trả về (tập viện, "") hoặc (None, lý do) = dựng lại toàn bộ.
    Kết quả của một viện chỉ phụ thuộc lô của chính viện đó (mọi phép biến đổi theo dòng hoặc gom theo bệnh nhân),
    nên viện có cùng tập lô đầu vào (file, checksum, đổi tên đã duyệt) với phiên bản đang có thì giữ nguyên.
    Viện thay đổi: có lô mới, lô bị sửa, lô vừa bị chặn / hết bị chặn, đổi tên vừa duyệt, hoặc không còn lô nào.
    Dựng lại toàn bộ khi kết quả của MỌI viện có thể đổi: code pipeline / hợp đồng đổi; hoặc khi bảng đang có không
    dùng làm nền được: chưa có, khác nơi lưu, chưa phân vùng theo viện, bị ghi ngoài pipeline (khác phiên bản Delta).
    """
    truoc = get_latest_version(table_name, db_path)
    if truoc is None:
        return (set(), "") if not ma_lo else (None, "bảng chưa có phiên bản nào")
    if truoc["code_version"] != get_code_version():
        return None, f"code pipeline đổi ({truoc['code_version']} -> {get_code_version()})"
    if (truoc["config_version"] or "") != get_config_version():
        return None, "hợp đồng dữ liệu đổi"
    if truoc["file_path"] != to_catalog_path(duong_dan):
        return None, "bảng đổi nơi lưu"
    if partition_columns(duong_dan) != [COT_VIEN]:
        return None, f"bảng chưa phân vùng theo {COT_VIEN}"
    if delta_version(duong_dan) != truoc["table_version"]:
        return None, "bảng Delta không còn là phiên bản pipeline đã ghi"
    cu = _dau_vao_theo_vien(direct_input_batches(truoc["id"], db_path))
    moi = _dau_vao_theo_vien(get_batches_by_id(ma_lo, db_path))
    return {v for v in cu.keys() | moi.keys() if cu.get(v) != moi.get(v)}, ""


def _pham_vi_dung_lai(dau_vao, std_dir, db_path):
    """Gộp vien_can_dung_lai của 3 bảng (dựng chung một lần): (tập viện | None, lý do dựng lại toàn bộ)."""
    pham_vi = set()
    for ten, ma_lo in dau_vao.items():
        vien, ly_do = vien_can_dung_lai(ten, lake.join(std_dir, ten), ma_lo, db_path)
        if vien is None:
            return None, f"{ten}: {ly_do}"
        pham_vi |= vien
    return pham_vi, ""


def _giu_nguyen(ket_qua, dau_vao, db_path):
    """
    Không viện nào thay đổi: không đọc raw, không ghi bảng. Mỗi bảng vẫn có một phiên bản của lần chạy này (trỏ tới
    đúng phiên bản Delta đang có, đầu vào là các lô vừa qua cổng - record_unchanged_version).
    """
    for ten in BANG_STD:
        phien_ban = get_latest_version(ten, db_path)
        if phien_ban:
            ket_qua["phien_ban"][ten] = record_unchanged_version(phien_ban, [("batch", m) for m in dau_vao[ten]],
                                                                 db_path=db_path)
            if ten == "standardized_patients":
                ket_qua["so_dong"] = phien_ban["row_count"]
    return ket_qua


def _dung_bang_standardized(spark, chap_nhan, hop_dong):
    """
    Chuẩn hóa bằng Spark, chỉ trên các lô đã qua cổng. Trả về (bệnh nhân, sinh hiệu, xét nghiệm, vital raw), mỗi
    thứ có thể None (không có lô); các bảng đã cache vì mỗi bảng được dùng 2 lần (lập hồ sơ, rồi ghi Delta).
    """
    from pyspark.sql import functions as F

    if not chap_nhan["patient"]:
        return None, None, None, None
    benh_nhan = chuan_hoa_benh_nhan(doc_csv_spark(spark, chap_nhan["patient"]), hop_dong["patient"])
    vital_raw = doc_csv_spark(spark, chap_nhan["vital"]) if chap_nhan["vital"] else None
    sinh_hieu = chuan_hoa_sinh_hieu(vital_raw, hop_dong["vital"]).cache() if vital_raw is not None else None
    if sinh_hieu is not None:
        # Cùng luật làm sạch nhịp tim với nhip_tim_trung_binh (hợp đồng raw_vital), không phải đọc lại CSV
        benh_nhan = benh_nhan.join(sinh_hieu.groupBy("patient_id").agg(F.avg("heartrate").alias("heartrate_mean")),
                                   "patient_id", "left")
    else:
        benh_nhan = benh_nhan.withColumn("heartrate_mean", F.lit(None).cast("double"))
    apache = [f for f in chap_nhan["apache"] if f.tieu_de]          # GCS từ bảng APACHE (không bắt buộc)
    if apache:
        benh_nhan = benh_nhan.join(gcs_theo_benh_nhan(doc_csv_spark(spark, apache)), "patient_id", "left")
    else:
        benh_nhan = benh_nhan.withColumn("gcs", F.lit(None).cast("int"))
    xet_nghiem = chuan_hoa_xet_nghiem(doc_csv_spark(spark, chap_nhan["lab"])).cache() if chap_nhan["lab"] else None
    return benh_nhan.cache(), sinh_hieu, xet_nghiem, vital_raw


def _bang_sau_khi_ghi(spark, duong_dan, phan_moi, pham_vi):
    """
    (phần sẽ ghi, CẢ bảng sau khi ghi) - để lập hồ sơ cả bảng TRƯỚC khi ghi (kiểm tra lệch, lưu kèm phiên bản).
    Ghi một phần: phần còn lại đọc từ bảng Delta đang có (Parquet, rẻ hơn nhiều so với đọc lại CSV); viện không còn
    lô nào thì phần sẽ ghi là bảng rỗng (xóa phân vùng của viện đó).
    """
    from pyspark.sql import functions as F

    if pham_vi is None:
        return phan_moi, phan_moi
    cu = spark.read.format("delta").load(lake.spark_uri(duong_dan))
    if phan_moi is None:
        phan_moi = spark.createDataFrame([], cu.schema)
    return phan_moi, cu.filter(~F.col(COT_VIEN).isin(sorted(pham_vi))).unionByName(phan_moi)


def _phan_cung_dau_vao(spark, table_name, ca_bang, ma_lo, db_path):
    """
    Cho kiểm tra lệch khi code / hợp đồng đổi CÙNG LÚC với lô mới: hàm(phiên bản trước) -> (hồ sơ cũ, hồ sơ mới, mô
    tả) của các viện có tập lô đầu vào y hệt phiên bản trước - bản cũ đọc bằng Delta time travel đúng phiên bản đó.
    Kết quả một viện chỉ phụ thuộc lô của viện đó, nên phần này lệch thì chắc chắn do pipeline. None khi không còn
    viện nào cùng đầu vào hoặc không đọc lại được bản cũ.
    """
    from pyspark.sql import functions as F

    def tinh(truoc):
        cu = _dau_vao_theo_vien(direct_input_batches(truoc["id"], db_path))
        moi = _dau_vao_theo_vien(get_batches_by_id(ma_lo, db_path))
        giong = sorted(v for v in cu.keys() & moi.keys() if cu[v] == moi[v])
        if not giong or truoc["table_version"] is None:
            return None
        try:
            bang_cu = (spark.read.format("delta").option("versionAsOf", int(truoc["table_version"]))
                       .load(lake.spark_uri(from_catalog_path(truoc["file_path"]))))
        except Exception as loi:                                # bản cũ đã bị dọn (VACUUM), đổi nơi lưu ...
            print(f"Không đọc lại được phiên bản cũ của {table_name} ({type(loi).__name__}): so cả bảng")
            return None
        loc = F.col(COT_VIEN).isin(giong)
        hop_dong = find_contract(table_name)
        return (profile_spark(bang_cu.filter(loc), hop_dong), profile_spark(ca_bang.filter(loc), hop_dong),
                f"{len(giong)}/{len(cu.keys() | moi.keys())} viện không đổi đầu vào")
    return tinh


def _kiem_tra_va_ghi(spark, bang, dau_vao, std_dir, db_path, cac_vien=None, pham_vi=None):
    """
    Kiểm tra lệch đầu ra cho từng bảng standardized, rồi ghi Delta + provenance + catalog các bảng qua cổng.
    `bang`: {tên bảng: DataFrame | None} (chỉ các viện trong pham_vi khi ghi một phần). Bệnh nhân bị chặn ->
    vẫn kiểm nốt các bảng còn lại (người duyệt code thấy đủ chỗ lệch) rồi mới dừng, không ghi gì.
    Trả về {tên bảng: (id phiên bản, hồ sơ cả bảng)}.
    """
    qua_cong, benh_nhan_bi_chan = {}, False
    for ten, df in bang.items():
        duong_dan = lake.join(std_dir, ten)
        if df is None and (pham_vi is None or not is_delta_table(duong_dan)):
            continue
        phan_ghi, ca_bang = _bang_sau_khi_ghi(spark, duong_dan, df, pham_vi)
        ho_so = profile_spark(ca_bang, find_contract(ten))
        if kiem_tra_dau_ra(ten, ho_so, [("batch", m) for m in dau_vao[ten]], db_path,
                           _phan_cung_dau_vao(spark, ten, ca_bang, dau_vao[ten], db_path)):
            qua_cong[ten] = (phan_ghi, ho_so)
        else:
            print(f"{ten.upper()} BỊ CHẶN, không ghi bảng.")
            benh_nhan_bi_chan = benh_nhan_bi_chan or ten == "standardized_patients"
    if benh_nhan_bi_chan:
        return {}
    return {ten: (_ghi_bang_standardized(spark, ten, phan_ghi, ho_so, [("batch", m) for m in dau_vao[ten]],
                                         std_dir, db_path, cac_vien, pham_vi), ho_so)
            for ten, (phan_ghi, ho_so) in qua_cong.items()}


def _chuan_hoa(spark, db_path, raw_dir, std_dir):
    """raw -> standardized: metadata, hồ sơ chất lượng, gate1 + gate2 từng lô, chọn viện dựng lại, chuẩn hóa, lệch đầu ra, ghi Delta."""
    ket_qua = {"so_dot": 0, "so_dot_dat": 0, "bi_chan": [], "so_dong": None, "phien_ban": {},
               "trang_thai_lo": {}, "lam_sach": {}, "ho_so_moi_tinh": 0, "dung_lai": None}
    cac_file = ap_doi_ten_da_duyet(tim_file_gui(raw_dir, db_path, bao_chua_gui=True), db_path)
    if not cac_file:
        print("Không có file nào trong tầng raw!")
        return ket_qua
    cac_vien = danh_sach_vien(raw_dir)
    print(f"Tầng raw: {len(cac_vien)} bệnh viện, {len(cac_file)} file gửi lên"
          + "".join(f"; {f.nhan_lo} {f.loai}: {f.mo_ta_doi_ten}" for f in cac_file if f.doi_ten))

    # 1. Chuẩn bị: lineage cần có trước cổng, kiểm tra nguồn và quyền đọc
    _ghi_lineage_truoc_cong(spark, cac_vien, db_path)
    _kiem_tra_nguon_va_quyen(cac_file, cac_vien, db_path)
    # 2. Hồ sơ chất lượng của mọi lô (Spark, tăng dần theo checksum)
    hop_dong = {loai: find_contract(f"raw_{loai}_hospital_x") for loai in FILE_THEO_LOAI}
    ho_so, ket_qua["ho_so_moi_tinh"] = _lap_ho_so_moi_loai(spark, cac_file, hop_dong, db_path)
    # 3. gate1 (cấu trúc) + gate2 (giá trị) trên từng lô
    chap_nhan, ma_lo = _kiem_tra_cac_lo(cac_file, cac_vien, ho_so, db_path, ket_qua)
    if not chap_nhan["patient"]:
        print("Không có lô patient nào qua cổng!")
        return ket_qua

    # 4. Chỉ dựng lại các viện có thay đổi về lô đầu vào (code / hợp đồng đổi -> dựng lại toàn bộ)
    dau_vao = _dau_vao_bang(ma_lo)
    pham_vi, ly_do = _pham_vi_dung_lai(dau_vao, std_dir, db_path)
    if pham_vi is None:
        print(f"Dựng lại TOÀN BỘ bảng standardized: {ly_do}")
        ket_qua["dung_lai"] = "toàn bộ"
    elif not pham_vi:
        print("Không viện nào có thay đổi về lô đầu vào: giữ nguyên các bảng standardized")
        ket_qua["dung_lai"] = []
        return _giu_nguyen(ket_qua, dau_vao, db_path)
    else:
        ket_qua["dung_lai"] = sorted(pham_vi)
        print(f"Dựng lại {len(pham_vi)}/{len(cac_vien)} viện có thay đổi: {', '.join(sorted(pham_vi)[:10])}"
              + (" ..." if len(pham_vi) > 10 else "") + "; các viện khác giữ nguyên")
        chap_nhan = {loai: [f for f in ds if f.vien in pham_vi] for loai, ds in chap_nhan.items()}

    # Giá trị ngoài khoảng hợp lý sẽ bị để trống khi chuẩn hóa (trong phần dựng lại): lấy từ hồ sơ của các lô
    for loai, cot_raw, cot_std in (("patient", "admissionweight", "weight_kg"), ("vital", "heartrate", "heartrate_mean")):
        ket_qua["lam_sach"][cot_std] = sum(
            ho_so[f.duong_dan]["cot"].get(cot_raw, {}).get("vi_pham", {}).get("plausibility.range", [0])[0]
            for f in chap_nhan[loai])

    # 5. Chuẩn hóa (Spark), chỉ trên các lô đã qua cổng của các viện dựng lại
    benh_nhan, sinh_hieu, xet_nghiem, vital_raw = _dung_bang_standardized(spark, chap_nhan, hop_dong)
    # 6. Kiểm tra lệch đầu ra khi code đổi (trên cả bảng), ghi Delta (chỉ phân vùng của các viện dựng lại) +
    #    provenance + catalog, thu lineage (OpenLineage)
    try:
        da_ghi = _kiem_tra_va_ghi(spark, {"standardized_patients": benh_nhan, "standardized_labs": xet_nghiem,
                                          "standardized_vitals": sinh_hieu}, dau_vao, std_dir, db_path, cac_vien,
                                  pham_vi)
        if "standardized_vitals" in da_ghi and sinh_hieu is not None:
            ket_qua["lam_sach"].update(dem_lam_sach_sinh_hieu(vital_raw, sinh_hieu))
    finally:
        for bang in (benh_nhan, xet_nghiem, sinh_hieu):
            if bang is not None:
                bang.unpersist()
    if not da_ghi:
        return ket_qua

    ket_qua["phien_ban"] = {ten: ma for ten, (ma, _) in da_ghi.items()}
    so_dong = {ten: ho_so["so_dong"] for ten, (_, ho_so) in da_ghi.items()}
    ket_qua["so_dong"] = so_dong["standardized_patients"]
    print(f"Đã lưu standardized (Delta Lake): {ket_qua['so_dong']} bệnh nhân"
          + (f", {so_dong['standardized_labs']} dòng xét nghiệm" if "standardized_labs" in so_dong else "")
          + (f", {so_dong['standardized_vitals']} dòng sinh hiệu" if "standardized_vitals" in so_dong else "")
          + f"; làm sạch giá trị ngoài khoảng hợp lý: {ket_qua['lam_sach']}")
    return ket_qua


def main(db_path=None, raw_dir=RAW_DIR, std_dir=STD_DIR, spark=None):
    """
    Chuẩn hóa mọi đợt raw đã qua cổng. Trả về dict tóm tắt:
    so_dot, so_dot_dat, bi_chan (danh sách 'bảng / đợt'), so_dong (số dòng standardized_patients
    đã lưu, None nếu bị chặn), phien_ban ({bảng: id phiên bản đã ghi}), trang_thai_lo (đếm lô theo
    loại:kết quả), lam_sach (số ô bị để trống vì ngoài khoảng hợp lý), ho_so_moi_tinh (số file phải
    tính hồ sơ bằng Spark, các file còn lại không đổi so với lần trước), run_id.
    """
    lake.makedirs(std_dir)
    spark = spark or get_spark()
    with pipeline_run(ACTOR, "chuẩn hóa raw -> standardized", db_path) as run_id:
        ket_qua = _chuan_hoa(spark, db_path, raw_dir, std_dir)
        ket_qua["run_id"] = run_id
    return ket_qua


if __name__ == "__main__":
    # Chạy riêng bước này (gỡ lỗi). Một lần chạy đầy đủ: python -m pipeline.run_pipeline
    main()
