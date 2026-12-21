"""
Nhân bản dữ liệu staging cho E6. Tất định (seed 42); bản gốc giữ nguyên từng ký tự.

    che_do "x": mỗi viện có k lần số bệnh nhân (bản gốc + k-1 bản sao TRONG viện đó)
    che_do "v": số viện eICU gấp k lần (bản sao i của viện h mang mã h + 1000*i, hospitalid đổi theo). Viện của nguồn khác
                (c2012) giữ một bản: mã viện của nó gắn với sổ nguồn sources/challenge2012.yaml, mã mới sẽ bị coi là eICU.
Khóa của bản sao:
    patientunitstayid           10^9 + số thứ tự toàn cục (hoán vị ngẫu nhiên trong viện): duy nhất trên mọi viện
    labid, vitalperiodicid, apacheapsvarid        mã gốc + i*10^10 (mã gốc < 10^10, duy nhất trong eICU -> mã mới duy nhất)
    patienthealthsystemstayid   mã gốc + i*10^10; uniquepid: mã gốc + "-i" (một người nhiều lượt vẫn là một người)
Mọi cột đọc và ghi dạng CHUỖI, chỉ sửa cột khóa: int không thành 1.0, ô trống vẫn trống. Các bản sao của một bệnh nhân đứng
liền nhau trong patient.csv để split_snapshots (chia 3 đợt theo thứ tự dòng) cho mỗi đợt gần đúng thành phần
như dữ liệu gốc (lệch nhiều nhất vài bệnh nhân ở ranh giới đợt).
"""

import json
import os
import re
import shutil

SEED = 42
LUOT = "patientunitstayid"
GOC_LUOT = 10 ** 9
BUOC_KHOA = 10 ** 10
BUOC_VIEN = 1000
KHOA_DONG = {"lab.csv": "labid", "vitalPeriodic.csv": "vitalperiodicid", "apacheApsVar.csv": "apacheapsvarid"}
TEP = ("patient.csv", *KHOA_DONG)


def _doc(tep: str):
    import pandas as pd

    return pd.read_csv(tep, dtype=str, keep_default_na=False)


def cac_vien_trong(thu_muc: str) -> list[str]:
    """Mã viện, thứ tự cố định: số tăng dần rồi tới chữ."""
    ma = [t[len("hospital_"):] for t in os.listdir(thu_muc) if t.startswith("hospital_")]
    return sorted(ma, key=lambda m: (0, int(m), "") if m.isdigit() else (1, 0, m))


def bang_ma(nguon: str, cac_vien: list[str], k: int, seed: int = SEED) -> dict:
    """{viện: {mã lượt gốc: [mã của bản sao 1, ..., k-1]}}; viện đánh số nối tiếp nên mã không bao giờ trùng."""
    import numpy as np

    ket_qua, dau = {}, GOC_LUOT
    for vt, vien in enumerate(cac_vien):
        goc = list(_doc(os.path.join(nguon, f"hospital_{vien}", "patient.csv"))[LUOT])
        if len(set(goc)) != len(goc):
            raise ValueError(f"viện {vien}: mã lượt nằm ICU lặp trong patient.csv")
        if any(int(m) >= GOC_LUOT for m in goc):
            raise ValueError(f"viện {vien}: mã lượt gốc >= {GOC_LUOT}, trùng dải mã mới")
        so = len(goc) * (k - 1)
        moi = dau + np.random.default_rng([seed, vt]).permutation(so).reshape(k - 1, len(goc))
        ket_qua[vien] = {m: [str(x) for x in moi[:, i]] for i, m in enumerate(goc)}
        dau += so
    return ket_qua


def _cong_khoa(cot, i: int):
    def cong(x: str) -> str:
        if x == "":
            return x
        so = int(x)                                  # "1.0" hay chữ -> ValueError: không đoán định dạng
        if not 0 <= so < BUOC_KHOA:
            raise ValueError(f"khóa {x} ngoài [0, {BUOC_KHOA})")
        return str(so + i * BUOC_KHOA)
    return cot.map(cong)


def sao(df, ten_tep: str, ma: dict, i: int, vien_moi: str | None = None):
    """Bản sao thứ i (>= 1) của một bảng."""
    ra = df.copy()
    ra[LUOT] = [ma[m][i - 1] for m in df[LUOT]]      # dòng mồ côi (mã không có trong patient.csv) -> KeyError
    if ten_tep in KHOA_DONG and KHOA_DONG[ten_tep] in ra:
        ra[KHOA_DONG[ten_tep]] = _cong_khoa(ra[KHOA_DONG[ten_tep]], i)
    if ten_tep == "patient.csv":
        if "uniquepid" in ra:
            ra["uniquepid"] = ra["uniquepid"].map(lambda x: f"{x}-{i}" if x else x)
        if "patienthealthsystemstayid" in ra:
            ra["patienthealthsystemstayid"] = _cong_khoa(ra["patienthealthsystemstayid"], i)
        if vien_moi is not None and "hospitalid" in ra:
            ra["hospitalid"] = vien_moi
    return ra


def _ghi_vien(dich: str, vien: str, ghi) -> None:
    """Ghi cả thư mục viện vào chỗ tạm rồi đổi tên: có hospital_<mã> nghĩa là đủ tệp."""
    cuoi, tam = os.path.join(dich, f"hospital_{vien}"), os.path.join(dich, f".tam_{vien}")
    if os.path.isdir(cuoi):
        return
    shutil.rmtree(tam, ignore_errors=True)
    os.makedirs(tam)
    ghi(tam)
    os.rename(tam, cuoi)


def _nhan_trong_vien(nguon_vien: str, tam: str, ma: dict, k: int) -> None:
    import pandas as pd

    for ten in TEP:
        tep = os.path.join(nguon_vien, ten)
        if not os.path.exists(tep):
            continue
        df = _doc(tep)
        ra = os.path.join(tam, ten)
        if ten == "patient.csv":
            tat_ca = pd.concat([df] + [sao(df, ten, ma, i) for i in range(1, k)], ignore_index=True)
            thu_tu = [b * len(df) + d for d in range(len(df)) for b in range(k)]
            tat_ca.iloc[thu_tu].to_csv(ra, index=False, lineterminator="\n")
            continue
        df.to_csv(ra, index=False, lineterminator="\n")
        for i in range(1, k):                        # từng bản sao một: RAM không tăng theo k
            sao(df, ten, ma, i).to_csv(ra, index=False, header=False, mode="a", lineterminator="\n")


def nhan_ban(nguon: str, dich: str, k: int, che_do: str = "x", cac_vien: list[str] | None = None, seed: int = SEED) -> bool:
    """Tạo staging nhân bản ở `dich`; đã xong với cùng tham số -> False. Bị ngắt giữa chừng thì làm tiếp viện còn thiếu."""
    if che_do not in ("x", "v") or k < 1:
        raise ValueError((che_do, k))
    if not re.fullmatch(r"staging_(nhanh_)?[xv]\d+", os.path.basename(os.path.abspath(dich))):
        raise ValueError(f"{dich}: chỉ ghi vào thư mục staging_x<k> / staging_v<n> của E6")
    cac_vien = sorted(cac_vien, key=cac_vien_trong(nguon).index) if cac_vien else cac_vien_trong(nguon)
    tham_so = {"k": k, "che_do": che_do, "seed": seed, "cac_vien": cac_vien}
    xong, tep_ts = os.path.join(dich, "_xong"), os.path.join(dich, "_tham_so.json")
    cu = None
    if os.path.exists(tep_ts):
        with open(tep_ts, encoding="utf-8") as f:
            cu = json.load(f)
    if cu != tham_so:
        shutil.rmtree(dich, ignore_errors=True)
        os.makedirs(dich)
        with open(tep_ts + ".tam", "w", encoding="utf-8") as f:
            json.dump(tham_so, f)
        os.rename(tep_ts + ".tam", tep_ts)
    elif os.path.exists(xong):
        return False
    ma = bang_ma(nguon, cac_vien, k, seed)
    for vien in cac_vien:
        goc = os.path.join(nguon, f"hospital_{vien}")
        if che_do == "x":
            _ghi_vien(dich, vien, lambda tam: _nhan_trong_vien(goc, tam, ma[vien], k))
            continue
        cac_tep = [t for t in TEP if os.path.exists(os.path.join(goc, t))]
        _ghi_vien(dich, vien, lambda tam: [shutil.copy(os.path.join(goc, t), tam) for t in cac_tep])
        if not vien.isdigit():
            continue
        if int(vien) >= BUOC_VIEN:
            raise ValueError(f"mã viện {vien} >= {BUOC_VIEN}: mã viện mới có thể trùng")
        for i in range(1, k):
            moi = str(int(vien) + i * BUOC_VIEN)
            _ghi_vien(dich, moi, lambda tam: [
                sao(_doc(os.path.join(goc, t)), t, ma[vien], i, moi).to_csv(os.path.join(tam, t), index=False,
                                                                           lineterminator="\n") for t in cac_tep])
    open(xong, "w").close()
    return True


def kiem_tra(nguon: str, dich: str, k: int, che_do: str = "x", cac_vien: list[str] | None = None) -> dict:
    """
    Đối chiếu bản nhân với bản gốc, AssertionError nếu sai: số dòng x k, khóa duy nhất toàn cục, bản gốc còn nguyên, phân phối
    MỌI cột không phải khóa đúng bằng k lần bản gốc. Đọc hết dữ liệu: chỉ gọi khi kiểm thử.
    """
    from collections import Counter

    cac_vien = cac_vien or cac_vien_trong(nguon)
    cot_khoa = {LUOT, "uniquepid", "patienthealthsystemstayid", "hospitalid", *KHOA_DONG.values()}
    thay, so_dong = {c: set() for c in (LUOT, *KHOA_DONG.values())}, Counter()
    for vien in cac_vien:
        he_so = k if che_do == "x" or vien.isdigit() else 1
        ra = [vien] if che_do == "x" else [vien] + [str(int(vien) + i * BUOC_VIEN) for i in range(1, he_so)]
        luot_moi = set()
        for ten in TEP:
            tep = os.path.join(nguon, f"hospital_{vien}", ten)
            if not os.path.exists(tep):
                continue
            goc, moi = _doc(tep), [_doc(os.path.join(dich, f"hospital_{v}", ten)) for v in ra]
            assert sum(map(len, moi)) == he_so * len(goc), (vien, ten)
            assert all(list(m.columns) == list(goc.columns) for m in moi), (vien, ten)
            so_dong[ten] += sum(map(len, moi))
            for c in goc.columns:
                if c not in cot_khoa:
                    dem = sum((Counter(m[c]) for m in moi), Counter())
                    assert dem == Counter({g: n * he_so for g, n in Counter(goc[c]).items()}), (vien, ten, c)
            khoa = LUOT if ten == "patient.csv" else KHOA_DONG[ten]
            if khoa in goc:
                cac = [x for m in moi for x in m[khoa] if x]
                assert len(set(cac)) == len(cac) and not thay[khoa] & set(cac), (vien, ten, khoa)
                assert all(0 <= int(x) < 2 ** 63 for x in cac)
                thay[khoa] |= set(cac)
            if ten == "patient.csv":
                luot_moi = {x for m in moi for x in m[LUOT]}
                if "uniquepid" in goc:
                    assert len({x for m in moi for x in m["uniquepid"] if x}) == he_so * len({x for x in goc["uniquepid"] if x})
                if che_do == "v" and "hospitalid" in goc:
                    assert all(set(m["hospitalid"]) == {v} for v, m in zip(ra, moi))
            else:
                assert all(set(m[LUOT]) <= luot_moi for m in moi), (vien, ten)
                so_goc = sorted(Counter(goc[LUOT]).values())
                assert sorted(n for m in moi for n in Counter(m[LUOT]).values()) == sorted(so_goc * he_so)
            con = moi[0][moi[0][LUOT].isin(set(goc[LUOT]))].reset_index(drop=True)
            assert con.equals(goc), (vien, ten, "bản gốc bị đổi")
    return {"so_vien": len(cac_vien), "so_luot": len(thay[LUOT]), "so_dong": dict(so_dong)}
