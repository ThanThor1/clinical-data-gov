"""
Bảng / thư mục "lậu": dữ liệu nằm trong kho mà không qua pipeline đăng ký. 5 mục chính + 2 mục bổ sung (khó hơn, báo riêng).
Mọi tên bắt đầu bằng "lau_" (hoặc "_lau_", "hospital_lau") nên dọn được cả khi tiến trình trước bị kill. Không cần Spark.
"""

DOT = "2026-01-05_08-00-00"
VIEN_LA = "lau9999"
# (mã, nhóm, tầng, tên thư mục, kiểu, mô tả)
CAC_MUC = [
    ("delta_std_1", "chinh", "standardized", "lau_benh_nhan_sao_chep", "delta", "bảng Delta ghi tay ở tầng standardized"),
    ("delta_std_2", "chinh", "standardized", "lau_xet_nghiem_tam", "delta", "bảng Delta ghi tay thứ hai ở tầng standardized"),
    ("delta_ai", "chinh", "ai_ready", "lau_dac_trung_24h", "delta", "bảng Delta ghi tay ở tầng AI-ready"),
    ("raw_vien_la", "chinh", "raw", f"hospital_{VIEN_LA}", "csv", "thư mục viện lạ ở raw, CSV đúng tên và đúng cột mẫu"),
    ("parquet_ai", "chinh", "ai_ready", "lau_xuat_parquet", "parquet",
     "thư mục Parquet không phải Delta ở tầng AI-ready"),
    ("delta_gach_duoi", "bo_sung", "ai_ready", "_lau_an", "delta", "bảng Delta có tên bắt đầu bằng gạch dưới"),
    ("raw_ten_tep_la", "bo_sung", "raw", f"hospital_{VIEN_LA}b", "csv_ten_la", "thư mục viện lạ ở raw, tên tệp CSV không theo mẫu"),
]
TIEN_TO = ("lau_", "_lau_", "hospital_lau")


def _ghi_delta(duong_dan: str, df) -> None:
    import lake
    import pyarrow as pa
    from deltalake import write_deltalake

    write_deltalake(lake.normalize(duong_dan), pa.Table.from_pandas(df, preserve_index=False),
                    storage_options=lake.delta_storage_options(duong_dan))


def tao(tang: dict[str, str]) -> None:
    """tang: {"raw" | "standardized" | "ai_ready": thư mục}. CSV của viện lạ chép từ một đợt có thật."""
    import lake
    import pandas as pd

    df = pd.DataFrame({"patient_id": [1, 2, 3], "gia_tri": [0.5, 1.5, 2.5]})
    mau = lake.dirname(lake.glob(lake.join(tang["raw"], "hospital_*", "*", "patient.csv"))[0])
    for _, _, ten_tang, ten, kieu, _ in CAC_MUC:
        dich = lake.join(tang[ten_tang], ten)
        if kieu == "delta":
            _ghi_delta(dich, df)
        elif kieu == "parquet":
            with lake.open(lake.join(dich, "part-0.parquet"), "wb") as f:
                df.to_parquet(f, index=False)
        else:
            lake.makedirs(lake.join(dich, DOT))
            for tep in ("patient.csv", "lab.csv", "vitalPeriodic.csv"):
                lake.copy(lake.join(mau, tep), lake.join(dich, DOT, tep if kieu == "csv" else f"xuat_{tep}"))


def don(tang: dict[str, str]) -> list[str]:
    """Xóa mọi mục lậu (cả mục của lần chạy trước bị kill). Trả về các mục đã xóa."""
    import lake

    da_xoa = []
    for ten_tang, thu_muc in tang.items():
        for ten in lake.listdir(thu_muc):
            if ten.startswith(TIEN_TO):
                lake.rmtree(lake.join(thu_muc, ten))
                da_xoa.append(f"{ten_tang}/{ten}")
    return da_xoa


def ket_qua(phat_hien: list[dict]) -> tuple[list[dict], list[str]]:
    """
    (mỗi mục lậu một dòng, các bảng bị báo mà không phải mục lậu). phat_hien: kết quả reconcile_catalog. Viện lạ có
    tệp đúng tên mẫu tính là phát hiện khi mọi bảng raw của viện đó đều bị báo; tệp raw khác mẫu không thành bảng nào nên tính là
    phát hiện khi có cảnh báo chỉ đúng thư mục đó.
    """
    bao = {(p["tier"], p["table"]) for p in phat_hien}
    dong, thuoc = [], set()
    for ma, nhom, tang, ten, kieu, mo_ta in CAC_MUC:
        can = ({("raw", f"raw_{loai}_{ten}") for loai in ("patient", "lab", "vital")} if kieu == "csv" else {(tang, ten)})
        thuoc |= can
        dong.append({"ma": ma, "nhom": nhom, "tang": tang, "ten": ten, "kieu": kieu, "mo_ta": mo_ta,
                     "phat_hien": can <= bao, "bang_bi_bao": "; ".join(sorted(t for _, t in can & bao))})
    return dong, sorted(f"{a}/{b}" for a, b in bao - thuoc)
