# Kết quả thực nghiệm E3_sau_sua

Máy: AMD Ryzen 5 6600H with Radeon Graphics, 12 luồng, RAM 14.3 GB, Ubuntu 26.04 LTS (7.0.0-48-generic). Spark 4.2.0, Delta 4.4.1, Python 3.13.13. Metadata DB SQLite, governance-api trong tiến trình (TestClient). Code 1677936-dirty (167793622c).

Phần bị loại vì THAT_BAI: 0.

## 7 mục cũ: phát hiện 7/7

| Mục | Tầng | Mô tả | Trước sửa (E3) | Sau sửa | Cảnh báo ở | Có ghi vi phạm |
|---|---|---|---|---|---|---|
| delta_std_1 | standardized | bảng Delta ghi tay ở tầng standardized | phát hiện | phát hiện | lau_benh_nhan_sao_chep | True |
| delta_std_2 | standardized | bảng Delta ghi tay thứ hai ở tầng standardized | phát hiện | phát hiện | lau_xet_nghiem_tam | True |
| delta_ai | ai_ready | bảng Delta ghi tay ở tầng AI-ready | phát hiện | phát hiện | lau_dac_trung_24h | True |
| raw_vien_la | raw | thư mục viện lạ ở raw, CSV đúng tên và đúng cột mẫu | phát hiện | phát hiện | raw_lab_hospital_lau9999; raw_patient_hospital_lau9999; raw_vital_hospital_lau9999 | True |
| parquet_ai | ai_ready | thư mục Parquet không phải Delta ở tầng AI-ready | SÓT | phát hiện | lau_xuat_parquet | True |
| delta_gach_duoi | ai_ready | bảng Delta có tên bắt đầu bằng gạch dưới | SÓT | phát hiện | _lau_an | True |
| raw_ten_tep_la | raw | thư mục viện lạ ở raw, tên tệp CSV không theo mẫu | SÓT | phát hiện | hospital_lau9999b | True |

Báo nhầm và thời gian quét (lúc có mục lạ, gồm cả ghi vi phạm):

| bao_truoc_khi_tao | bao_oan_luc_co_bang_lau | bao_sau_khi_don | giay_quet |
|---|---|---|---|
| 0 |  | 0 | 0.32 |

## Nhóm "moi": 4 mục mới: phát hiện 3/4

| Mục | Tầng | Mô tả | Sau sửa | Cảnh báo ở | Có ghi vi phạm |
|---|---|---|---|---|---|
| csv_nam_thang | ai_ready | một tệp CSV nằm thẳng ở tầng AI-ready, không trong thư mục nào | phát hiện | lau_xuat.csv | True |
| raw_ngoai_mau | raw | thư mục ở raw không theo mẫu hospital_*, tệp bên trong đúng tên mẫu | phát hiện | lau_tai_len | True |
| raw_vien_da_dang_ky | raw | tệp CSV sai tên mẫu trong một đợt gửi của viện ĐÃ đăng ký | phát hiện | hospital_146 | True |
| tep_trong_bang | ai_ready | tệp Parquet chép vào bên trong thư mục của bảng AI-ready ĐÃ đăng ký | SÓT |  | False |

Báo nhầm và thời gian quét (lúc có mục lạ, gồm cả ghi vi phạm):

| bao_truoc_khi_tao | bao_oan_luc_co_bang_lau | bao_sau_khi_don | giay_quet |
|---|---|---|---|
| 0 |  | 0 | 0.23 |

## Thời gian quét, cùng máy, cùng kho sạch (giây)

| code | count | median | min | max |
|---|---|---|---|---|
| cu | 5 | 1.323 | 1.293 | 1.337 |
| moi | 5 | 0.183 | 0.183 | 0.188 |

Mục `raw_ten_tep_la` chấm theo cách mới: đạt khi có cảnh báo chỉ đúng thư mục viện đó. Các mục khác chấm như E3.
