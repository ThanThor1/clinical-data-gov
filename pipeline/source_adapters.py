"""
Bộ chuyển nguồn: đưa dữ liệu của các nguồn KHÔNG theo schema chuẩn về schema chuẩn của tầng raw, theo đúng
khai báo trong sổ đăng ký nguồn (sources/*.yaml, đọc bằng governance/sources.py).

bang_tu_tep_goc() là hàm chuyển đổi duy nhất, tính trên bộ nhớ. Hai nơi dùng:
  - vận hành: pipeline/chuyen_doi_nguon.py chuyển từng đợt TỆP GỐC bệnh viện gửi vào vùng landing, ghi thẳng raw;
  - đo đánh giá (run_eval.py, experiments/): main() dưới đây chuyển cả bộ dữ liệu tải về một lần, ghi ra staging.

main() ghi vào data/02_staging/hospital_<mã>/{patient,lab,vitalPeriodic}.csv (+ apacheApsVar.csv khi nguồn
có khai báo `apache`) giống phần của eICU
(pipeline/split_hospitals.py), nên các bước sau (chia 3 đợt, nạp raw, cổng kiểm tra, chuẩn hóa, AI-ready)
dùng chung cho mọi nguồn. Phải chạy SAU split_hospitals (bước đó xóa mọi thư mục hospital_* trong staging).

Định dạng nguồn:
    csv_wide : đã đúng schema chuẩn (eICU) -> không cần chuyển
    eav_long : dạng dài, mỗi lượt nằm ICU một file "Time,Parameter,Value" nằm trong một file .tar.gz
               (đọc thẳng, không giải nén ra đĩa) + một file kết quả điều trị (PhysioNet/CinC Challenge 2012)

Chạy: python -m pipeline.source_adapters
"""

import os
import sys
import tarfile
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from governance_client.hop_dong import load_sources

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STAGING_DIR = os.path.join(ROOT, "data", "02_staging")


def doc_eav(tep_tar, ma_id: str) -> pd.DataFrame:
    """
    Mọi file <id>.txt trong file .tar.gz (đường dẫn, hoặc đối tượng file đang mở) thành MỘT bảng dài: _id, Time,
    Parameter, Value. File không đúng định dạng (thiếu mã, trùng mã, giá trị không phải số) -> ValueError.
    Thông báo lỗi được lưu vào metadata nên chỉ nêu thứ tự file trong gói và tên tham số, không nêu mã bệnh nhân
    (tên file) hay giá trị đo.
    """
    cac_phan, da_co = [], set()
    with (tarfile.open(tep_tar, "r:gz") if isinstance(tep_tar, (str, os.PathLike))
          else tarfile.open(fileobj=tep_tar, mode="r:gz")) as tar:
        for muc in tar:
            if not (muc.isfile() and muc.name.endswith(".txt")):
                continue
            df = pd.read_csv(tar.extractfile(muc))
            nhan = f"file thứ {len(cac_phan) + 1} trong gói"
            thieu = {"Time", "Parameter", "Value"} - set(df.columns)
            if thieu:
                raise ValueError(f"{nhan}: thiếu cột {', '.join(sorted(thieu))}")
            so = pd.to_numeric(df["Value"], errors="coerce")
            sai = df[so.isna() & df["Value"].notna()]
            if len(sai):
                raise ValueError(f"{nhan}: giá trị không phải số ở tham số "
                                 f"{', '.join(sorted(sai['Parameter'].astype(str).unique()))}")
            ma = df.loc[df["Parameter"] == ma_id, "Value"]
            if ma.empty or int(ma.iloc[0]) in da_co:
                raise ValueError(f"{nhan}: " + (f"không có tham số {ma_id}" if ma.empty else f"{ma_id} bị trùng"))
            da_co.add(int(ma.iloc[0]))
            df.insert(0, "_id", int(ma.iloc[0]))
            cac_phan.append(df)
    if not cac_phan:
        raise ValueError("Tệp gốc không có lượt nằm ICU nào")
    return pd.concat(cac_phan, ignore_index=True)


def _phut(cot: pd.Series) -> pd.Series:
    """'hh:mm' -> số phút."""
    phan = cot.str.split(":", expand=True).astype(int)
    return phan[0] * 60 + phan[1]


def _doi_ma(cot: pd.Series, bang_ma: dict) -> pd.Series:
    """Đổi mã theo bảng `values` của file ánh xạ (khóa YAML có thể là số hoặc chuỗi); mã lạ -> trống."""
    theo_chuoi = {str(k): v for k, v in bang_ma.items()}
    return cot.map(lambda x: None if pd.isna(x) else theo_chuoi.get(str(int(x)) if float(x).is_integer() else str(x)))


def _so_nguyen_neu_duoc(cot: pd.Series) -> pd.Series:
    """Cột số mà mọi giá trị đều nguyên -> kiểu Int64 (ghi CSV là '54' chứ không phải '54.0')."""
    if pd.api.types.is_float_dtype(cot) and (cot.dropna() % 1 == 0).all():
        return cot.astype("Int64")
    return cot


# Luật gộp nhiều lần đo thành MỘT giá trị mỗi lượt nằm ICU (trường `rule` trong file ánh xạ)
#   first  : giá trị hợp lệ đầu tiên theo thời gian (mặc định)
#   min_24h: giá trị thấp nhất trong 24 giờ đầu (0 <= phút <= 1440), ví dụ GCS tệ nhất ngày đầu như bảng APACHE
CUA_SO_24H = 24 * 60


def _mot_gia_tri(su_kien: pd.DataFrame, tham_so: str, luat: str) -> pd.Series:
    """Một giá trị mỗi lượt nằm ICU (index _id) của tham số `tham_so` theo luật gộp."""
    phan = su_kien[su_kien["Parameter"] == tham_so]
    if luat == "min_24h":
        return phan[phan["_phut"].between(0, CUA_SO_24H)].groupby("_id")["Value"].min()
    if luat == "first":
        return phan.groupby("_id")["Value"].first()
    raise ValueError(f"Luật gộp '{luat}' không hỗ trợ (chỉ có first, min_24h)")


def _bang_mot_dong(su_kien: pd.DataFrame, cac_id, anh_xa: dict, ma_id: str, ket_qua_dieu_tri) -> pd.DataFrame:
    """Bảng mỗi lượt nằm ICU một dòng (patient, apache) theo ánh xạ {cột chuẩn: {from, rule, values, file}}."""
    bang = pd.DataFrame(index=pd.Index(cac_id, name="_id"))
    for cot, luat in anh_xa.items():
        if luat["from"] == ma_id:
            gia_tri = pd.Series(bang.index, index=bang.index)
        elif luat.get("file") == "outcomes":
            gia_tri = ket_qua_dieu_tri[luat["from"]].reindex(bang.index)
        else:
            gia_tri = _mot_gia_tri(su_kien, luat["from"], luat.get("rule", "first")).reindex(bang.index)
        if "values" in luat:
            gia_tri = _doi_ma(gia_tri, luat["values"])
        bang[cot] = _so_nguyen_neu_duoc(gia_tri)
    return bang


def bang_eav_long(nguon: dict, tep: dict) -> dict[str, pd.DataFrame]:
    """
    Tệp gốc eav_long -> các bảng theo schema chuẩn, tính trên bộ nhớ. tep: {"records": tar.gz, "outcomes": csv} (đường
    dẫn hoặc đối tượng file). Trả về {tên tệp raw: DataFrame}; tệp hỏng / sai định dạng -> ném lỗi, không trả về gì.
    """
    ma_id = nguon["id_parameter"]
    su_kien = doc_eav(tep["records"], ma_id)
    if "missing_value" in nguon:                       # giá trị "không có" của nguồn -> bỏ sự kiện (= ô trống)
        su_kien = su_kien[su_kien["Value"] != nguon["missing_value"]]
    su_kien = su_kien.assign(_phut=_phut(su_kien[nguon["time_column"]])).sort_values(["_id", "_phut"], kind="stable")
    ket_qua_dieu_tri = None
    if "outcomes" in nguon.get("files", {}):
        ket_qua_dieu_tri = pd.read_csv(tep["outcomes"]).set_index(ma_id)

    # Bảng patient: mỗi lượt nằm ICU một dòng; mặc định là giá trị hợp lệ ĐẦU TIÊN theo thời gian
    cac_id = sorted(su_kien["_id"].unique())
    benh_nhan = _bang_mot_dong(su_kien, cac_id, nguon["patient"], ma_id, ket_qua_dieu_tri)

    # Sinh hiệu: mỗi thời điểm đo một dòng, mỗi tham số một cột (như vitalPeriodic của eICU). Hai lần đo cùng
    # tham số trong cùng một phút -> lấy lần ghi đầu tiên.
    tham_so_vital = {luat["from"]: cot for cot, luat in nguon["vital"].items()}
    phan = su_kien[su_kien["Parameter"].isin(tham_so_vital)]
    rong = phan.groupby(["_id", "_phut", "Parameter"], sort=True)["Value"].first().unstack("Parameter")
    sinh_hieu = pd.DataFrame({"patientunitstayid": rong.index.get_level_values("_id"),
                              "observationoffset": rong.index.get_level_values("_phut")})
    for cot, luat in nguon["vital"].items():
        gia_tri = rong[luat["from"]] if luat["from"] in rong.columns else pd.Series(index=rong.index, dtype=float)
        sinh_hieu[cot] = _so_nguyen_neu_duoc(gia_tri.reset_index(drop=True))

    phan = su_kien[su_kien["Parameter"].isin(nguon["lab"])]
    luat_lab = phan["Parameter"].map(nguon["lab"])
    xet_nghiem = pd.DataFrame({"patientunitstayid": phan["_id"], "labresultoffset": phan["_phut"],
                               "labname": luat_lab.map(lambda l: l["to"]),
                               "labresult": phan["Value"] * luat_lab.map(lambda l: l.get("scale", 1))})

    bang = {"patient.csv": benh_nhan, "vitalPeriodic.csv": sinh_hieu, "lab.csv": xet_nghiem}
    if nguon.get("apache"):
        # Bảng APACHE: chỉ giữ lượt nằm ICU có ít nhất một giá trị (như eICU: không đánh giá thì không có dòng)
        apache = _bang_mot_dong(su_kien, cac_id, {"patientunitstayid": {"from": ma_id}, **nguon["apache"]}, ma_id,
                                ket_qua_dieu_tri).dropna(subset=list(nguon["apache"]), how="all")
        bang["apacheApsVar.csv"] = apache
    return bang


# Định dạng nguồn -> hàm chuyển (nguồn, tệp gốc) thành các bảng chuẩn
BO_CHUYEN = {"eav_long": bang_eav_long}


def bang_tu_tep_goc(nguon: dict, tep: dict) -> dict[str, pd.DataFrame]:
    """Chuyển tệp gốc của một nguồn về các bảng chuẩn {tên tệp raw: DataFrame} theo khai báo trong sổ nguồn."""
    if nguon["format"] not in BO_CHUYEN:
        raise ValueError(f"Chưa có bộ chuyển cho định dạng '{nguon['format']}' của nguồn '{nguon['name']}'")
    return BO_CHUYEN[nguon["format"]](nguon, tep)


LOAI_THEO_TEP = {"patient.csv": "patient", "vitalPeriodic.csv": "vital", "lab.csv": "lab", "apacheApsVar.csv": "apache"}


def tep_goc_cua_bang(nguon: dict) -> dict[str, list[str]]:
    """{tên tệp raw: [các tệp gốc nó lấy dữ liệu]} theo ánh xạ: mọi bảng từ `records`, cột có `file` thì thêm tệp đó."""
    return {ten: ["records", *sorted({luat["file"] for luat in (nguon.get(loai) or {}).values() if luat.get("file")})]
            for ten, loai in LOAI_THEO_TEP.items()}


def chuyen_ra_staging(nguon: dict, landing_dir: str, staging_dir: str) -> dict:
    """Chuyển cả bộ dữ liệu tải về của một nguồn, ghi staging/hospital_<mã>/. Trả về số dòng từng bảng."""
    if len(nguon["hospitals"]) != 1:
        raise ValueError(f"Nguồn '{nguon['name']}' phải gán cho đúng một mã viện")
    bang = bang_tu_tep_goc(nguon, {loai: os.path.join(landing_dir, ten) for loai, ten in nguon["files"].items()})
    thu_muc = os.path.join(staging_dir, f"hospital_{nguon['hospitals'][0]}")
    os.makedirs(thu_muc, exist_ok=True)
    for ten, df in bang.items():
        df.to_csv(os.path.join(thu_muc, ten), index=False)
    return {LOAI_THEO_TEP[ten]: len(df) for ten, df in bang.items()}


def _doc_nguon_tu_thu_muc(thu_muc: str) -> list[dict]:
    """Sổ nguồn đọc thẳng từ một thư mục YAML (thử nghiệm cục bộ); bình thường lấy từ nền tảng qua API."""
    import glob

    import yaml

    cac_nguon = []
    for duong_dan in sorted(glob.glob(os.path.join(thu_muc, "*.yaml"))):
        with open(duong_dan, encoding="utf-8") as f:
            nguon = yaml.safe_load(f)
        if nguon["hospitals"] != "default":
            nguon["hospitals"] = [str(m) for m in nguon["hospitals"]]
        cac_nguon.append(nguon)
    return cac_nguon


def main(staging_dir=None, sources_dir=None):
    """Chuyển mọi nguồn có bộ chuyển (bỏ qua nguồn chưa tải dữ liệu). Trả về mã các viện đã chuyển."""
    staging_dir = staging_dir or STAGING_DIR
    da_chuyen = []
    for nguon in (_doc_nguon_tu_thu_muc(sources_dir) if sources_dir else load_sources()):
        if nguon["format"] == "csv_wide":
            continue
        landing = os.path.join(ROOT, nguon["landing"])
        if not all(os.path.isfile(os.path.join(landing, f)) for f in nguon["files"].values()):
            print(f"  Bỏ qua nguồn {nguon['name']}: chưa có dữ liệu ở {landing} (xem docs/HUONG_DAN_CHI_TIET.md mục 3)")
            continue
        so_dong = chuyen_ra_staging(nguon, landing, staging_dir)
        print(f"  ✅ {nguon['name']} ({nguon['format']}) -> hospital_{nguon['hospitals'][0]}: "
              f"{so_dong['patient']} lượt nằm ICU, {so_dong['vital']} dòng sinh hiệu, {so_dong['lab']} dòng xét nghiệm")
        da_chuyen += nguon["hospitals"]
    return da_chuyen


if __name__ == "__main__":
    main()
