"""
E3 - Lineage (so với đồ thị chuẩn soạn tay), provenance (ghi ngoài pipeline, sửa tệp raw), đối chiếu catalog.

Đơn vị: nen -> lineage -> lineage_bmi -> truy_vet -> std_doi_chung_dau -> std_<kiểu>_<seed> (20) -> std_doi_chung_cuoi -> raw ->
catalog -> khoi_phuc_cuoi -> phu_provenance.

Khôi phục bảng standardized sau mỗi lần ghi lậu: Delta RESTORE về phiên bản trước khi ghi. path_checksum băm (tên tệp, nội dung) của
các tệp Parquet thuộc phiên bản hiện tại; RESTORE trỏ lại đúng các tệp cũ nên checksum trở lại như pipeline đã ghi. Checksum được
tính lại để kiểm; không khớp thì chạy lại pipeline. Tiến trình bị kill lúc bảng đang hỏng: tệp cờ e3_dang_hong.json còn đó, lần khởi
động sau chạy lại pipeline trước (pipeline thấy số phiên bản Delta khác phiên bản nó ghi nên dựng lại toàn bộ).
"""

import os
import random
import time

from experiments.chung import danh_gia as dg
from experiments.chung.khung import doc_json, ghi_json
from experiments.chung.moi_truong import DOT_3, MoiTruong
from experiments.e34 import bang_lau, so_canh

SEEDS = (42, 43, 44, 45, 46)
KIEU_GHI = ("sua_1_o", "xoa_1_dong", "them_1_dong", "ghi_de_ca_bang")
BANG_STD = ("standardized_patients", "standardized_labs", "standardized_vitals")
BANG_AI = tuple(dg.BANG_AI[t] for t in ("patient", "vital", "lab"))
COT_SO = {"standardized_patients": "weight_kg", "standardized_labs": "lab_value", "standardized_vitals": "heartrate"}
LOAI_CUA_BANG_AI = {"ai_ready_encounters": {"patient", "vital", "apache"}, "ai_ready_vitals": {"patient", "vital", "apache"},
                    "ai_ready_labs": {"patient", "vital", "apache", "lab"}}
TEP = {"patient": "patient.csv", "vital": "vitalPeriodic.csv", "lab": "lab.csv", "apache": "apacheApsVar.csv"}
COT_SUA_RAW = {"patient": ("admissionweight", "admissionheight"), "vital": ("heartrate",), "lab": ("labresult",),
               "apache": ("verbal", "gcs")}


def _tang(mt: MoiTruong) -> dict:
    return {"raw": mt.raw, "standardized": mt.std, "ai_ready": mt.ai}


# ---------------------------------------------------------------------------
# Trạng thái hỏng / khôi phục
# ---------------------------------------------------------------------------

class CoHong:
    """Cờ bền trên đĩa: bảng / code đang bị làm hỏng có chủ ý, phải khôi phục trước khi làm việc khác."""

    def __init__(self, mt: MoiTruong):
        self.mt, self.tep = mt, os.path.join(mt.thu_muc, "e3_dang_hong.json")

    def dat(self, viec: str) -> None:
        ghi_json(self.tep, {"viec": viec})

    def bo(self) -> None:
        if os.path.exists(self.tep):
            os.remove(self.tep)

    def khoi_phuc(self) -> list[str]:
        """Khôi phục raw đợt 3, dọn bảng lậu, chạy lại pipeline nếu còn cờ. Trả về các việc đã làm."""
        viec = [f"viện {v}" for v in self.mt.khoi_phuc(tat_ca=True)] + bang_lau.don(_tang(self.mt))
        co = doc_json(self.tep)
        if co:
            self.mt.chay(f"E3: khôi phục sau '{co['viec']}'")
            self.bo()
            viec.append(f"chạy lại pipeline (đang dở: {co['viec']})")
        return viec


def _dong_lan(mt, kq: dict, viec: str) -> dict:
    g = kq.get("ai_gold") or {}
    so = {k: (None if g.get(k) is None else len(g[k]) if hasattr(g[k], "columns") else int(g[k]))
          for k in ("encounters", "vitals", "labs")}
    return {"viec": viec, "run_id": kq["run_id"], "trang_thai_run": mt.trang_thai_run(kq["run_id"]),
            "thoi_gian_s": round(kq["giay"], 1), **so}


def chay_sach(mt: MoiTruong, viec: str) -> dict:
    """Một lần chạy pipeline phải ghi đủ 3 bảng AI-ready."""
    dong = _dong_lan(mt, mt.chay(f"E3: {viec}"), viec)
    if None in (dong["encounters"], dong["vitals"], dong["labs"]):
        raise RuntimeError(f"{viec}: không ghi đủ 3 bảng AI-ready: {dong}")
    return dong


# ---------------------------------------------------------------------------
# Lineage
# ---------------------------------------------------------------------------

def canh_he_thong() -> list[dict]:
    from governance_client.lineage import get_lineage_edges

    return so_canh.gop_canh_he_thong(get_lineage_edges())


def do_lineage() -> dict:
    """Chỉ ghi cạnh thu được và số vi phạm; phép so với lineage_chuan.csv nằm ở phan_tich_e3 (sửa chuẩn không phải chạy lại)."""
    from governance_client.vi_pham import get_violations

    vp = get_violations()
    return {"E3_canh_he_thong.csv": canh_he_thong(),
            "E3_lineage_vi_pham.csv": [{"error_type": t, "so_vi_pham": sum(v["error_type"] == t for v in vp),
                                        "bang": "; ".join(sorted({v["affected_table"] for v in vp if v["error_type"] == t}))}
                                       for t in ("LINEAGE_FALLBACK", "LINEAGE_INCOMPLETE", "LINEAGE_STALE", "LINEAGE_CHANGED")]}


def do_bmi(mt: MoiTruong, co: CoHong) -> dict:
    """Bật công thức BMI không dùng chiều cao, chạy; rồi chạy lại code đúng."""
    from governance_client.provenance import get_latest_version
    from governance_client.vi_pham import get_violations
    from pipeline import inject_errors

    bang = "ai_ready_encounters"
    canh_bmi = ("standardized_patients", "height_cm", bang, "bmi")

    def canh():
        return {k: loai for k, loai in so_canh.canh_cua(canh_he_thong()).items() if k[2] == bang}

    def dong(ma, kq, truoc, sau):
        vp = get_violations(run_id=kq["run_id"], table=bang)
        doi = [v for v in vp if v["error_type"] == "LINEAGE_CHANGED"]
        pb = get_latest_version(bang)

        def ke(tap):
            return "; ".join(f"{k[0]}.{k[1]} -> {k[3]} ({loai})" for k, loai in sorted(tap))
        return {"luot": ma, "run_id": kq["run_id"], "bang_duoc_ghi": bool(pb and pb["run_id"] == kq["run_id"]),
                "co_lineage_changed": bool(doi), "muc": "|".join(sorted({v["severity"] for v in doi})),
                "canh_height_bmi_truoc": canh_bmi in truoc, "canh_height_bmi_sau": canh_bmi in sau,
                "canh_bot": ke(truoc.items() - sau.items()), "canh_them": ke(sau.items() - truoc.items()),
                "drift": "|".join(sorted({v["severity"] for v in vp if v["error_type"] == "PIPELINE_OUTPUT_DRIFT"})),
                "chi_tiet": " || ".join(" ".join(v["details"].split()) for v in doi)[:600], "thoi_gian_s": round(kq["giay"], 1)}

    c0 = canh()
    co.dat("lineage_bmi")
    with inject_errors.gay_loi_pipeline("bmi_bo_chieu_cao"):
        kq1 = mt.chay("E3 lineage_bmi: BMI không dùng chiều cao")
    c1 = canh()
    d1 = dong("code_sai", kq1, c0, c1)
    kq2 = mt.chay("E3 lineage_bmi: code đúng trở lại")
    c2 = canh()
    d2 = dong("code_da_sua", kq2, c1, c2)
    co.bo()
    return {"E3_bmi.csv": [{**d1, "do_thi_tro_ve": ""}, {**d2, "do_thi_tro_ve": c2 == c0}]}


# ---------------------------------------------------------------------------
# Provenance: truy vết
# ---------------------------------------------------------------------------

def do_truy_vet(so_lan: int) -> dict:
    from governance_client import provenance

    dong = []
    for bang in BANG_AI:
        ma = provenance.get_latest_version(bang)["id"]
        for ten, ham in (("trace_version", provenance.trace_version), ("source_batches", provenance.source_batches)):
            for lan in range(so_lan):
                dau = time.perf_counter()
                kq = ham(ma)
                ms = (time.perf_counter() - dau) * 1000
                dong.append({"bang": bang, "ham": ten, "lan": lan, "ms": round(ms, 3),
                             "so_lo": len(kq) if ten == "source_batches" else ""})
    return {"E3_truy_vet.csv": dong}


def do_phu_provenance() -> dict:
    """Mọi phiên bản AI-ready đã ghi trong thực nghiệm: truy được về lô raw nào, có đủ các lô được nhận của lần chạy không."""
    from governance_client import provenance

    theo_run, dong = {}, []
    for v in provenance.get_dataset_versions():
        if v["tier"] != "ai_ready":
            continue
        lo = provenance.source_batches(v["id"])
        if v["run_id"] not in theo_run:
            theo_run[v["run_id"]] = provenance.get_batches(v["run_id"])
        can = {b["id"] for b in theo_run[v["run_id"]] if b["status"] == "ACCEPTED"
               and dg.loai_cua(b["table_name"]) in LOAI_CUA_BANG_AI[v["table_name"]]}
        dong.append({"version_id": v["id"], "bang": v["table_name"], "run_id": v["run_id"], "so_lo_raw": len(lo),
                     "truy_duoc": bool(lo) and all(b["checksum"] and b["source_file"] for b in lo),
                     "co_lo_khong_duoc_nhan": sum(b["status"] != "ACCEPTED" for b in lo),
                     # lần chỉ chạy bước AI-ready không có lô riêng -> không so được với danh sách lô của lần chạy
                     "so_lo_mong_doi": len(can) if can else "", "du_lo": ({b["id"] for b in lo} == can) if can else ""})
    return {"E3_phu_provenance.csv": dong}


# ---------------------------------------------------------------------------
# Provenance: ghi bảng standardized ngoài pipeline
# ---------------------------------------------------------------------------

def chon_can_thiep(kieu: str, seed: int, cac_vien: dict[str, list[str]]) -> dict:
    """Bảng, viện, vị trí dòng (tỷ lệ 0..1) và biến thể, tất định theo (kiểu, seed). cac_vien: {bảng: [viện có dòng]}."""
    rng = random.Random(f"{kieu}/{seed}")
    bang = rng.choice(BANG_STD)
    return {"bang": bang, "vien": rng.choice(cac_vien[bang]), "vi_tri": rng.random(),
            "bien_the": ("" if kieu != "ghi_de_ca_bang" else "noi_dung_y_het" if seed % 2 == 0 else "doi_gia_tri")}


def ghi_ngoai_pipeline(spark, duong_dan: str, kieu: str, c: dict, seed: int) -> str:
    """Ghi thẳng vào bảng Delta bằng Spark, không qua governance. Trả về mô tả."""
    import lake
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    uri, cot = lake.spark_uri(duong_dan), COT_SO[c["bang"]]
    goc = spark.read.format("delta").load(uri)

    def cong(x):
        return (F.coalesce(F.col(cot), F.lit(0.0)) + F.lit(x)).cast("double")

    if kieu == "ghi_de_ca_bang":
        moi = goc if c["bien_the"] == "noi_dung_y_het" else goc.withColumn(cot, (F.col(cot) * 1.01).cast("double"))
        moi.write.format("delta").mode("overwrite").partitionBy("source_hospital").save(uri)
        return f"ghi đè cả bảng ({c['bien_the']})"
    phan = goc.where(F.col("source_hospital") == c["vien"])
    so_dong = phan.count()
    k = int(c["vi_tri"] * so_dong)
    dem = phan.withColumn("_stt", F.row_number().over(Window.orderBy(F.monotonically_increasing_id())) - 1)
    if kieu == "sua_1_o":
        moi, mo_ta = dem.withColumn(cot, F.when(F.col("_stt") == k, cong(1)).otherwise(F.col(cot))), f"cộng 1 vào một ô {cot}"
    elif kieu == "xoa_1_dong":
        moi, mo_ta = dem.where(F.col("_stt") != k), "xóa một dòng"
    elif kieu == "them_1_dong":
        them = dem.where(F.col("_stt") == k).withColumn(cot, cong(1))
        if c["bang"] == "standardized_patients":
            them = them.withColumn("patient_id", F.lit(999_000_000 + seed).cast(goc.schema["patient_id"].dataType))
        moi, mo_ta = dem.unionByName(them), "thêm một dòng chép từ dòng có sẵn, đổi giá trị"
    else:
        raise ValueError(kieu)
    (moi.drop("_stt").select(goc.columns).coalesce(1).write.format("delta").mode("overwrite")
     .option("replaceWhere", f"source_hospital = '{c['vien']}'").save(uri))
    return f"{mo_ta}, viện {c['vien']} ({so_dong} dòng)"


def chay_buoc_ai(mt: MoiTruong, ghi_chu: str) -> dict:
    """Chỉ bước build_ai_ready, trong một lần chạy riêng. Trả về run_id, các bảng std bị PROVENANCE_UNVERIFIED, các bảng AI đã ghi."""
    from governance_client import provenance
    from governance_client.vi_pham import get_violations
    from pipeline import build_ai_ready

    spark = mt.spark()
    with mt.im_lang():
        print(f"\n######## {ghi_chu}", flush=True)
        dau = time.perf_counter()
        with provenance.pipeline_run("pipeline_service", ghi_chu) as run_id:
            build_ai_ready.main(None, mt.std, mt.ai, spark)
        giay = time.perf_counter() - dau
    da_ghi = [b for b in BANG_AI if (provenance.get_latest_version(b) or {}).get("run_id") == run_id]
    vp = get_violations(run_id=run_id)
    return {"run_id": run_id, "giay": round(giay, 2), "da_ghi": da_ghi,
            "khong_ro_nguon": sorted({v["affected_table"] for v in vp if v["error_type"] == "PROVENANCE_UNVERIFIED"})}


def _khop_phien_ban(mt: MoiTruong, bang: str) -> bool:
    """Bảng trên kho có đúng checksum của phiên bản pipeline ghi gần nhất không."""
    import lake
    from governance_client import provenance

    return provenance.path_checksum(lake.join(mt.std, bang)) == provenance.get_latest_version(bang)["checksum"]


def dong_std(kieu, seed, c, mo_ta, kq, khoi_phuc) -> dict:
    return {"kieu": kieu, "seed": seed, "bang": c.get("bang", ""), "vien": c.get("vien", ""), "bien_the": c.get("bien_the", ""),
            "mo_ta": mo_ta, "run_id": kq["run_id"], "bi_chan": bool(kq["khong_ro_nguon"]) and not kq["da_ghi"],
            "bang_bi_bao": "|".join(kq["khong_ro_nguon"]), "bao_dung_bang": kq["khong_ro_nguon"] == [c["bang"]] if c else "",
            "bang_ai_da_ghi": "|".join(kq["da_ghi"]), "thoi_gian_s": kq["giay"], "khoi_phuc": khoi_phuc}


def thu_ghi_ngoai(mt: MoiTruong, co: CoHong, kieu: str, seed: int) -> dict:
    import lake
    from governance_client.kho import delta_version

    # Checksum đang lệch thì "bị chặn" không còn do lần ghi này
    lech = [b for b in BANG_STD if not _khop_phien_ban(mt, b)]
    if lech:
        co.dat(f"bảng lệch trước khi thử: {lech}")
        co.khoi_phuc()
    cac_vien = {b: sorted({p["source_hospital"] for p in lake.delta_table(lake.join(mt.std, b)).partitions()}) for b in BANG_STD}
    c = chon_can_thiep(kieu, seed, cac_vien)
    duong = lake.join(mt.std, c["bang"])
    spark, truoc = mt.spark(), delta_version(duong)
    co.dat(f"std_{kieu}_{seed}")
    mo_ta = ghi_ngoai_pipeline(spark, duong, kieu, c, seed)
    if delta_version(duong) == truoc:
        raise RuntimeError("lệnh ghi ngoài pipeline không tạo phiên bản Delta mới")
    kq = chay_buoc_ai(mt, f"E3 std_{kieu}_{seed}: bảng {c['bang']} bị ghi ngoài pipeline")

    from delta.tables import DeltaTable

    DeltaTable.forPath(spark, lake.spark_uri(duong)).restoreToVersion(truoc)
    if _khop_phien_ban(mt, c["bang"]) and not kq["da_ghi"]:
        cach = "RESTORE, checksum khớp lại"
        co.bo()
    else:                                                        # checksum không khớp, hoặc AI-ready đã dựng từ bảng bị sửa
        cach = "chạy lại pipeline"
        co.khoi_phuc()
    return {"E3_ghi_ngoai.csv": [dong_std(kieu, seed, c, mo_ta, kq, cach)]}


def doi_chung(mt: MoiTruong, luc: str) -> dict:
    """Không ai ghi ngoài pipeline (hoặc đã RESTORE đủ): bước AI-ready phải chạy được. Bị chặn ở đây là báo oan."""
    kq = chay_buoc_ai(mt, f"E3 đối chứng ({luc}): không có ghi ngoài pipeline")
    return {"E3_ghi_ngoai.csv": [dong_std("doi_chung", "", {}, luc, kq, "")]}


# ---------------------------------------------------------------------------
# Provenance: sửa tệp raw đã báo gửi mà không báo lại
# ---------------------------------------------------------------------------

def chon_tep_raw(cac_vien_co: dict[str, set], so: int) -> list[tuple[str, str]]:
    """[(viện, loại bảng)], mỗi viện một tệp, xoay vòng 4 loại bảng. cac_vien_co: {viện: loại bảng có ở đợt 3}."""
    rng, chon = random.Random(SEEDS[0]), []
    vien = sorted(cac_vien_co)
    rng.shuffle(vien)
    cac_loai = list(TEP)
    for v in vien:
        if len(chon) == so:
            break
        thu_tu = cac_loai[len(chon) % 4:] + cac_loai[:len(chon) % 4]
        chon.append((v, next(loai for loai in thu_tu if loai in cac_vien_co[v])))
    return chon


def do_sua_raw(mt: MoiTruong, co: CoHong) -> dict:
    """Sửa một ô số ở mỗi tệp được chọn (đợt 3, mỗi viện một tệp) rồi KHÔNG báo gửi lại; cả nhóm đi trong một lần chạy."""
    import lake
    import pandas as pd
    from governance_client import provenance
    from governance_client.kho import to_catalog_path
    from governance_client.vi_pham import get_violations
    from pipeline import inject_errors

    # Chỉ sửa tệp đã thật sự đi vào bảng AI-ready đang dùng
    lo_cuoi = [b for bang in BANG_AI for b in provenance.source_batches(provenance.get_latest_version(bang)["id"])
               if b["batch"].endswith(DOT_3) and int(b["row_count"]) > 0]
    co_loai: dict = {}
    for b in lo_cuoi:
        co_loai.setdefault(b["table_name"].split("_hospital_")[1], set()).add(dg.loai_cua(b["table_name"]))
    if not co_loai:
        raise RuntimeError("Các bảng AI-ready đang dùng không có lô đợt 3 nào")
    co.dat("raw")
    dong, bang_ai = [], {}
    for v, loai in chon_tep_raw(co_loai, len(SEEDS)):
        thu_muc = inject_errors.get_batch_3_dir(v)
        duong = lake.join(thu_muc, TEP[loai])
        mt.danh_dau_hong(v)
        with mt.im_lang():
            inject_errors.backup_batch_3(v, thu_muc)
        df = inject_errors.doc_csv(duong)
        cot = next(c for c in COT_SUA_RAW[loai] if c in df.columns)
        df[cot] = pd.to_numeric(df[cot], errors="coerce").astype("float64")
        df.loc[df.index[0], cot] = (df[cot].iloc[0] if pd.notna(df[cot].iloc[0]) else 0) + 1
        inject_errors.ghi_csv(df, duong)
        dong.append({"vien": v, "loai_bang": loai, "tep": to_catalog_path(duong), "cot_bi_sua": cot})
        bang_ai[loai] = dg.BANG_AI.get(loai, BANG_AI[0])                       # apache đi vào encounters
    kiem, giay = {}, {}
    for b in sorted(set(bang_ai.values())):                      # trước khi chạy lại: phiên bản đang dùng có bị phát hiện lệch raw?
        dau = time.perf_counter()
        kiem[b] = provenance.verify_version(provenance.get_latest_version(b)["id"])
        giay[b] = time.perf_counter() - dau
    kq = mt.chay("E3 raw: tệp raw bị sửa mà không báo gửi lại")
    bao = [v for v in get_violations(run_id=kq["run_id"]) if v["error_type"] == "UNSUBMITTED_RAW_FILE"]
    lo_nay = {(b["source_file"], b["status"]) for b in provenance.get_batches(kq["run_id"])}
    for d in dong:
        k, bang = kiem[bang_ai[d["loai_bang"]]], f"raw_{d['loai_bang']}_hospital_{d['vien']}"
        cua = [v for v in bao if v["affected_table"] == bang and v["batch"].endswith(DOT_3)]
        d.update(run_id=kq["run_id"], bao_unsubmitted=bool(cua), muc="|".join(sorted({v["severity"] for v in cua})),
                 bi_loai_khoi_lan_chay=not any(t == d["tep"] for t, _ in lo_nay),
                 verify_version_chi_ra_tep=any(d["tep"] in x for x in k["van_de"]), verify_so_van_de=len(k["van_de"]),
                 verify_so_tep_kiem=k["da_kiem"], verify_giay=round(giay[bang_ai[d["loai_bang"]]], 2),
                 so_bao_oan=len({(v["affected_table"], v["batch"]) for v in bao}
                                - {(f"raw_{x['loai_bang']}_hospital_{x['vien']}", f"hospital_{x['vien']}/{DOT_3}") for x in dong}))
    mt.khoi_phuc()
    lan = chay_sach(mt, "sau khi khôi phục tệp raw")
    co.bo()
    con = sum(v["error_type"] == "UNSUBMITTED_RAW_FILE" for v in get_violations(run_id=lan["run_id"]))
    return {"E3_sua_raw.csv": [{**d, "con_bao_sau_khoi_phuc": con} for d in dong], "E3_lan_chay.csv": [lan]}


# ---------------------------------------------------------------------------
# Đối chiếu catalog
# ---------------------------------------------------------------------------

def do_catalog(mt: MoiTruong) -> dict:
    from governance_client.catalog import reconcile_catalog
    from governance_client.vi_pham import get_violations

    tang = _tang(mt)

    def quet():
        with mt.im_lang():
            return reconcile_catalog(raw_dir=mt.raw, std_dir=mt.std, ai_dir=mt.ai)

    bang_lau.don(tang)
    truoc = quet()
    moc = max((v["id"] for v in get_violations()), default=0)
    try:
        bang_lau.tao(tang)
        dau = time.perf_counter()
        thay = quet()
        giay = time.perf_counter() - dau
    finally:
        bang_lau.don(tang)
    dong, oan = bang_lau.ket_qua(thay)
    vp = {v["affected_table"] for v in get_violations(since_id=moc) if v["error_type"] == "UNREGISTERED_DATASET"}
    sau = quet()
    return {"E3_catalog.csv": [{**d, "co_vi_pham": bool(d["bang_bi_bao"]) and set(d["bang_bi_bao"].split("; ")) <= vp}
                               for d in dong],
            "E3_catalog_doi_chung.csv": [{"bao_truoc_khi_tao": len(truoc), "bao_oan_luc_co_bang_lau": "; ".join(oan),
                                          "bao_sau_khi_don": len(sau), "giay_quet": round(giay, 2)}]}


# ---------------------------------------------------------------------------

def chay(khung, thu_nhanh: bool, **_) -> None:
    mt = MoiTruong("nhanh_e3" if thu_nhanh else "e3", "sqlite", tep_log=khung.duong("chay.log"))
    co = CoHong(mt)
    khung.khoi_phuc = co.khoi_phuc
    seeds = SEEDS[:1] if thu_nhanh else SEEDS
    don_vi_std = [(f"std_{k}_{s}", k, s) for k in KIEU_GHI for s in seeds]
    khung.bo_that_bai("nen")
    khung.dat_ke_hoach(["nen", "lineage", "lineage_bmi", "truy_vet", "std_doi_chung_dau", *(m for m, _, _ in don_vi_std),
                        "std_doi_chung_cuoi", "raw", "catalog", "khoi_phuc_cuoi", "phu_provenance"])

    def lan_sach(viec):
        return lambda: {"E3_lan_chay.csv": [chay_sach(mt, viec)]}

    try:
        # Có Challenge 2012 ngay cả khi thử nhanh: cạnh nguồn gốc -> raw chỉ có ở nguồn này
        moi = mt.chuan_bi(mt.vien_thu_nhanh(("c2012",)) if thu_nhanh else None)
        if moi:
            co.bo()
        khung.nhat_ky(f"Khởi động: khôi phục {', '.join(co.khoi_phuc()) or 'không có gì'}")
        if moi and khung.da_xong("nen"):
            khung.nhat_ky("Kho / DB của lần trước không còn: chạy lại một lần sạch làm nền")
            chay_sach(mt, "dựng lại nền")
        if not khung.chay_don_vi("nen", lan_sach("nền sạch")):
            raise SystemExit("Không dựng được nền sạch, xem nhat_ky.md / chay.log")
        khung.chay_don_vi("lineage", do_lineage)
        khung.chay_don_vi("lineage_bmi", lambda: do_bmi(mt, co))
        khung.chay_don_vi("truy_vet", lambda: do_truy_vet(5 if thu_nhanh else 20))
        khung.chay_don_vi("std_doi_chung_dau", lambda: doi_chung(mt, "trước khi ghi ngoài"))
        for ma, kieu, seed in don_vi_std:
            khung.chay_don_vi(ma, lambda k=kieu, s=seed: thu_ghi_ngoai(mt, co, k, s))
        khung.chay_don_vi("std_doi_chung_cuoi", lambda: doi_chung(mt, "sau khi RESTORE"))
        khung.chay_don_vi("raw", lambda: do_sua_raw(mt, co))
        khung.chay_don_vi("catalog", lambda: do_catalog(mt))
        khung.chay_don_vi("khoi_phuc_cuoi", lan_sach("khôi phục cuối thực nghiệm"))
        khung.chay_don_vi("phu_provenance", do_phu_provenance)
        khung.nhat_ky(f"Kết thúc: khôi phục {', '.join(co.khoi_phuc()) or 'không có gì'}")
    finally:
        mt.ket_thuc()
