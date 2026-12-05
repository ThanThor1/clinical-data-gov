"""
Chuẩn hóa: tầng RAW -> tầng STANDARDIZED, chạy bằng Apache Spark.

Dữ liệu thật (eICU demo): 186 bệnh viện x 3 đợt x 3 loại = 1.674 file CSV gửi lên, khoảng 2 triệu dòng.

  1. Tìm mọi file gửi lên, đọc dòng tiêu đề, gắn đổi tên cột đã được kỹ sư dữ liệu duyệt (schema_approvals);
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
     của lô (file, SHA-256, số dòng, ACCEPTED / BLOCKED / SKIPPED).
  4. Spark đọc lại CHỈ các lô đã qua cổng và chuẩn hóa: đổi tên cột, '> 89' -> 90, Male/Female -> M/F/U,
     giá trị ngoài khoảng hợp lý của hợp đồng -> để trống (đã cảnh báo ở gate2), nhịp tim trung bình
     mỗi bệnh nhân, GCS từ bảng APACHE (không bắt buộc), sinh hiệu dạng dài (nhiệt độ °F -> °C, giá trị phi
     sinh lý -> trống theo luật làm sạch của hợp đồng standardized_vitals).
  5. Kiểm tra đầu ra có lệch khi code pipeline đổi không (governance/pipeline_drift.py; bảng do code tạo ra nên
     không chạy lại gate1 / gate2), ghi 3 bảng Delta Lake (patients, labs, vitals) qua write_table_spark, ghi
     phiên bản (dataset_versions, kèm số phiên bản Delta, phiên bản code, hồ sơ đầu ra) cùng danh sách lô đầu vào.
  6. Lineage raw -> standardized thu TỰ ĐỘNG từ kế hoạch thực thi của lệnh ghi (OpenLineage,
     governance/openlineage_ingest.py): sửa phép chuẩn hóa ở file này thì bản đồ lineage đổi theo.

Chạy: python -m pipeline.standardize   (từ gốc repo)
"""

import csv
import dataclasses
import math
import os
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from catalog_access import register_dataset, require_access
import lake
from catalog_access.data_access import to_catalog_path, write_table_spark
from governance.contracts import catalog_metadata, contract_label, contract_rule, find_contract
from governance.gates import check_gate
from governance import openlineage_ingest
from governance.lineage import record_rename_lineage, record_sample_lineage
from governance.pipeline_drift import check_pipeline_drift
from governance.profiling import empty_profile, load_cached_profiles, profile_spark, save_profiles
from governance.provenance import batch_context, file_checksum, pipeline_run, record_batch, record_dataset_version
from governance.schema_registry import get_latest_schema, get_schema_approvals
from governance.sources import check_source_semantics, record_source_lineage
from pipeline.ingest_raw import FILE_THEO_LOAI, LOAI_TUY_CHON
from pipeline.inject_errors import loi_pipeline
from pipeline.spark_session import get_spark
from pipeline.split_snapshots import danh_sach_vien

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, "data")
RAW_DIR = lake.tier_dir("raw")                  # tầng RAW và STANDARDIZED nằm trên MinIO khi có LAKE_URI,
STD_DIR = lake.tier_dir("standardized")         # không thì trong data/

# Tài khoản dịch vụ của pipeline (vai trò data_engineer trong catalog_access/policies.yaml)
ACTOR = "pipeline_service"

# Đường dẫn file gửi lên -> mã viện (nhóm 1) và đợt gửi (nhóm 2)
MAU_FILE = r"hospital_([^/]+)/([^/]+)/[^/]+$"

# Mỗi file Parquet của bảng standardized chứa khoảng chừng này dòng (tránh nhiều file nhỏ)
SO_DONG_MOI_FILE = 1_000_000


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


def tim_file_gui(raw_dir=RAW_DIR):
    """Mọi file gửi lên trong tầng raw: <raw>/hospital_<mã>/<đợt>/<loại>.csv (raw nằm trên MinIO hoặc đĩa local)"""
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


def kiem_tra_lo(f, ho_so, db_path=None):
    """gate1 rồi gate2 trên hồ sơ của một lô, ghi provenance của lô. Trả về (đạt?, id lô)."""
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
        # Cột không bắt buộc cho bảng ai_ready_mortality_24h (nguồn không gửi -> trống)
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


def kiem_tra_dau_ra(table_name, ho_so, inputs, db_path=None):
    """
    Bảng standardized do code pipeline tạo ra (gate1 / gate2 đã chạy trên từng lô đầu vào): chỉ kiểm tra đầu ra có
    lệch khi code pipeline đổi không (governance/pipeline_drift.py). Trả về True nếu không lệch.
    """
    dat, lech = check_pipeline_drift(table_name, ho_so, inputs, db_path)
    if not dat:
        print(f"[CHẶN] {table_name}: đầu ra lệch khi code pipeline đổi:")
        print("\n".join(lech))
    return dat


def _ghi_bang_standardized(spark, table_name, sdf, ho_so, dau_vao, std_dir, db_path, cac_vien=None):
    """
    Ghi bảng Delta (qua write_table_spark), ghi phiên bản provenance, đăng ký catalog, rồi thu lineage raw -> bảng này
    từ sự kiện OpenLineage của chính lệnh ghi. Trả về id phiên bản.
    """
    duong_dan = lake.join(std_dir, table_name)
    so_dong = ho_so["so_dong"]
    moc = openlineage_ingest.vi_tri(spark)
    write_table_spark(spark, ACTOR, table_name, sdf, path=duong_dan, db_path=db_path,
                      so_file=max(1, math.ceil(so_dong / SO_DONG_MOI_FILE)))
    ma_phien_ban = record_dataset_version(table_name, "standardized", duong_dan, so_dong, dau_vao,
                                          db_path=db_path, ho_so=ho_so)
    register_standardized(table_name, duong_dan, so_dong, db_path)
    openlineage_ingest.thu_lineage(spark, table_name, duong_dan, sdf.columns, moc, db_path, cac_vien)
    return ma_phien_ban


def _ghi_lineage_truoc_cong(spark, cac_vien, db_path):
    """
    Lineage phải có TRƯỚC khi chạy cổng (để vi phạm chỉ ra được cột / bảng bị ảnh hưởng):
      - tham số gốc của nguồn khác chuẩn -> raw (sổ đăng ký nguồn: bộ chuyển Challenge 2012 không chạy trong Spark
        nên OpenLineage không thấy);
      - cạnh đổi tên cột đã được kỹ sư duyệt.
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
    for a in get_schema_approvals(db_path=db_path):
        record_rename_lineage(a["table_name"], a["source_column"], a["target_column"], f"đổi tên đã duyệt #{a['id']}",
                              db_path)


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


def _kiem_tra_mot_dot(lo, vien, dot, ho_so, db_path, ket_qua, trang_thai):
    """
    gate1 + gate2 cho các lô của một đợt gửi. Bảng patient bị chặn -> các bảng khác cùng đợt SKIPPED.
    Trả về [(file, mã lô)] được nhận và đợt có đạt trọn vẹn không.
    """
    f_p = lo.get("patient")
    dat_p, ma = kiem_tra_lo(f_p, ho_so[f_p.duong_dan], db_path) if f_p is not None else (False, None)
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
        dat, ma = kiem_tra_lo(f, ho_so[f.duong_dan], db_path)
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
    for vien in cac_vien:
        for dot in sorted(d for v, d in theo_lo if v == vien):
            ket_qua["so_dot"] += 1
            with batch_context(f"hospital_{vien}/{dot}"):
                nhan, dot_dat = _kiem_tra_mot_dot(theo_lo[(vien, dot)], vien, dot, ho_so, db_path, ket_qua, trang_thai)
            for f, ma in nhan:
                chap_nhan[f.loai].append(f)
                ma_lo[f.loai].append(ma)
            ket_qua["so_dot_dat"] += int(dot_dat)
    ket_qua["trang_thai_lo"] = {f"{loai}:{tt}": so for (loai, tt), so in sorted(trang_thai.items())}
    print("Kết quả cổng kiểm tra theo lô:", ", ".join(f"{k} {v}" for k, v in ket_qua["trang_thai_lo"].items()))
    return chap_nhan, ma_lo


def _dung_bang_standardized(spark, chap_nhan, hop_dong):
    """
    Chuẩn hóa bằng Spark, chỉ trên các lô đã qua cổng. Trả về (bệnh nhân, sinh hiệu | None, xét nghiệm | None,
    vital raw | None); các bảng đã cache vì mỗi bảng được dùng 2 lần (lập hồ sơ cho cổng, rồi ghi Delta).
    """
    from pyspark.sql import functions as F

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


def _kiem_tra_va_ghi(spark, bang, ma_lo, std_dir, db_path, cac_vien=None):
    """
    Kiểm tra lệch đầu ra cho từng bảng standardized, rồi ghi Delta + provenance + catalog các bảng qua cổng.
    `bang`: {tên bảng: DataFrame | None}. Bệnh nhân bị chặn -> không ghi gì. Trả về {tên bảng: (id phiên bản, hồ sơ)}.
    """
    dau_vao = {"standardized_patients": ma_lo["patient"] + ma_lo["vital"] + ma_lo["apache"],
               "standardized_labs": ma_lo["lab"], "standardized_vitals": ma_lo["vital"]}
    qua_cong = {}
    for ten, df in bang.items():
        if df is None:
            continue
        ho_so = profile_spark(df, find_contract(ten))
        if kiem_tra_dau_ra(ten, ho_so, [("batch", m) for m in dau_vao[ten]], db_path):
            qua_cong[ten] = ho_so
        else:
            print(f"{ten.upper()} BỊ CHẶN, không ghi bảng.")
            if ten == "standardized_patients":
                return {}
    return {ten: (_ghi_bang_standardized(spark, ten, bang[ten], ho_so, [("batch", m) for m in dau_vao[ten]],
                                         std_dir, db_path, cac_vien), ho_so)
            for ten, ho_so in qua_cong.items()}


def _chuan_hoa(spark, db_path, raw_dir, std_dir):
    """raw -> standardized: metadata, hồ sơ chất lượng, gate1 + gate2 từng lô, chuẩn hóa, lệch đầu ra, ghi Delta."""
    ket_qua = {"so_dot": 0, "so_dot_dat": 0, "bi_chan": [], "so_dong": None, "phien_ban": {},
               "trang_thai_lo": {}, "lam_sach": {}, "ho_so_moi_tinh": 0}
    cac_file = ap_doi_ten_da_duyet(tim_file_gui(raw_dir), db_path)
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

    # Giá trị ngoài khoảng hợp lý sẽ bị để trống khi chuẩn hóa: số lượng lấy luôn từ hồ sơ của các lô đã nhận
    for loai, cot_raw, cot_std in (("patient", "admissionweight", "weight_kg"), ("vital", "heartrate", "heartrate_mean")):
        ket_qua["lam_sach"][cot_std] = sum(
            ho_so[f.duong_dan]["cot"].get(cot_raw, {}).get("vi_pham", {}).get("plausibility.range", [0])[0]
            for f in chap_nhan[loai])

    # 4. Chuẩn hóa (Spark), chỉ trên các lô đã qua cổng
    benh_nhan, sinh_hieu, xet_nghiem, vital_raw = _dung_bang_standardized(spark, chap_nhan, hop_dong)
    # 5. Kiểm tra lệch đầu ra khi code đổi, ghi Delta + provenance + catalog, thu lineage (OpenLineage)
    try:
        da_ghi = _kiem_tra_va_ghi(spark, {"standardized_patients": benh_nhan, "standardized_labs": xet_nghiem,
                                          "standardized_vitals": sinh_hieu}, ma_lo, std_dir, db_path, cac_vien)
        if "standardized_vitals" in da_ghi:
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
