# Khung chung: cách viết một thực nghiệm

CLI gọi `chay(khung, thu_nhanh, so_vien=None, seeds=None, muc=None, **_)` (bảng `MO_DUN` trong `experiments/chay.py`) và
`phan_tich(thu_muc, thu_nhanh) -> dict` (bảng `MO_DUN` trong `experiments/phan_tich.py`; dict trả về được ghi thành
`ket_qua_chinh.json`). Mẫu đầy đủ đã chạy được: `experiments/e1/chay.py`.

## chay
```python
def chay(khung, thu_nhanh, **_):
    mt = MoiTruong("nhanh_x" if thu_nhanh else "x", "sqlite" | "pg", tep_log=khung.duong("chay.log"))
    khung.khoi_phuc = lambda: mt.khoi_phuc(tat_ca=True)
    khung.dat_ke_hoach([...])                        # danh sách mã đơn vị, để --tien-do tính được phần còn lại
    try:
        moi = mt.chuan_bi(mt.vien_thu_nhanh() if thu_nhanh else None)   # True = vừa dựng mới; False = dùng tiếp
        khung.nhat_ky(f"Khởi động: khôi phục {mt.khoi_phuc(tat_ca=True)}")
        khung.chay_don_vi("ma", ham)                 # ham() -> {"ten.csv": [dict, ...]}; khung thêm cột don_vi
        khung.nhat_ky(f"Kết thúc: khôi phục {mt.khoi_phuc(tat_ca=True)}")
    finally:
        mt.ket_thuc()
```
- `MoiTruong` phải tạo TRƯỚC khi import `pipeline`, `catalog_access`, `governance*`: mọi import các gói đó nằm trong hàm.
- Một tiến trình = một môi trường. Cần nhiều môi trường / nhiều `SPARK_MASTER` (E6) thì mỗi mức một tiến trình con.
- `moi` là True mà đơn vị làm nền đã xong (kho bị xóa giữa chừng) -> phải `mt.chay(...)` một lần sạch để có nền.
- `ham()` chỉ trả dòng; khung ghi CSV (append, fsync) rồi mới đánh dấu xong, thử lại 1 lần, ghi THAT_BAI.
- Tiêu đề của một CSV cố định: mọi dòng cùng khóa, cùng thứ tự.

`MoiTruong`: `.raw .std .ai .kho .db .thu_muc`, `.chay(ghi_chu)` -> dict của `run_pipeline.chay_mot_lan` + `giay`,
`.spark()`, `.dung_spark()`, `.khoi_phuc(tat_ca)`, `.ghi_de_dot3(vien, sua)` (sao lưu + ghi đè + báo gửi lại),
`.gui_lai_hop_le(vien, seed)` (cùng nội dung, khác checksum), `.lam_moi_dau_ra()` (giữ raw, xóa std / AI / DB),
`.khoi_dong_api()` (API HTTP trên DB của môi trường; chế độ pg tự gọi), `.dong_api()`, `.xoa_het()`, `.trang_thai_run(run_id)`,
`.im_lang()` (chữ in của pipeline chỉ vào chay.log). `STAGING_GOC`, `DOT_3` (tên đợt 3 cố định `2026-01-05_20-00-00`).

Gọi nền tảng qua `governance_client.*` với `db_path=None` (DB mặc định đã là DB của môi trường). Ở chế độ `sqlite` có thể đọc
thẳng DB (`mt.db`) hoặc dùng `governance.*`; ở chế độ `pg` chỉ dùng `governance_client.*`, hoặc psycopg nối `mt.db`.

`GET <GOVERNANCE_API_URL>/_tn/kiem_toan` (chỉ API do harness mở) -> `{"so_lan", "giay"}` cộng dồn thời gian ghi sổ kiểm toán.

## Khác
- `chung/danh_gia.py`: vi phạm -> lô raw (`vi_pham_theo_lo`), lô bất thường (`lo_bat_thuong`), mẫu âm (`dem_lo_sach`),
  số dòng lọt AI-ready qua provenance (`DemDongLot`).
- `chung/thong_ke.py`: `wilson`, `chi_so`, `phan_vi`, `pt`, `wilson_chu`.
- `chung/bao_cao.py`: `bang_md(df)`, `hinh(thu_muc, ten, ve)`, `doc_bang(thu_muc, ten)`, `ghi_bao_cao(thu_muc, tn, doan)`.
- `chung/khung.py`: `doc_csv`, `ghi_csv`, `doc_json`, `ghi_json`.
- Kết quả cần giữ chỉ ở CSV / JSON / MD / PNG. Pytest không cần Spark đặt ở `experiments/<phần>/tests/`.
