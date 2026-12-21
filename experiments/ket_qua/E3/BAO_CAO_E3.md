# Kết quả thực nghiệm E3

Máy: 12th Gen Intel(R) Core(TM) i5-12500H, 16 luồng, RAM 14.8 GB, Ubuntu 26.04 LTS (7.0.0-48-generic). Spark 4.2.0, Delta 4.4.1, Python 3.14.4. Metadata DB SQLite, governance-api trong tiến trình (TestClient). Code 1359143 (13591435c1).

Phần bị loại vì THAT_BAI: 0.

## Lineage: so với đồ thị chuẩn soạn tay (lineage_chuan.csv)

Bốn phép đo tách riêng, không gộp thành một con số.

| Phép đo | Cạnh chuẩn | Cạnh hệ thống | Đúng | Thừa | Thiếu | Precision | Recall |
|---|---|---|---|---|---|---|---|
| L1: cạnh trực tiếp trong pipeline Spark (không gồm _file) | 47 | 86 | 47 | 39 | 0 | 47/86 = 54.7% [44.2%, 64.7%] | 47/47 = 100.0% [92.4%, 100.0%] |
| L2: cạnh gián tiếp trong pipeline Spark | 26 | 21 | 21 | 0 | 5 | 21/21 = 100.0% [84.5%, 100.0%] | 21/26 = 80.8% [62.1%, 91.5%] |
| L3: _file → source_hospital / source_batch (siêu dữ liệu) | 6 | 6 | 6 | 0 | 0 | - | 6/6 |
| L4: Challenge 2012 → raw, cạnh trực tiếp (so với sổ nguồn) | 36 | 36 | 36 | 0 | 0 | 36/36 = 100.0% [90.4%, 100.0%] | 36/36 = 100.0% [90.4%, 100.0%] |

39 cạnh thừa của L1 theo cột nguồn: `patientunitstayid` 38, `gender` 1. Trong đó 5 cạnh chuẩn có nhưng là gián tiếp, 34 cạnh chuẩn không có. Loại trực tiếp / gián tiếp lấy nguyên từ sự kiện OpenLineage; một cạnh gộp nhiều viện là trực tiếp nếu có ít nhất một viện ghi trực tiếp.

### Cạnh thừa, thiếu (44)

| phep_do | lech | bang_nguon | cot_nguon | bang_dich | cot_dich | loai_he_thong | ghi_chu |
|---|---|---|---|---|---|---|---|
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | age | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | gcs | truc_tiep | có ở cả hai bên, khác loại |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | gender | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | heartrate_mean | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | height_cm | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | hospitaldischargestatus | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | icu_los_min | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | patient_id | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | person_id | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | source_batch | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | source_hospital | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | unitdischargestatus | truc_tiep |  |
| L1 | thua | raw_apache_hospital_* | patientunitstayid | standardized_patients | weight_kg | truc_tiep |  |
| L1 | thua | raw_patient_hospital_* | gender | standardized_patients | gender | truc_tiep | có ở cả hai bên, khác loại |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | age | truc_tiep |  |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | gcs | truc_tiep | có ở cả hai bên, khác loại |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | gender | truc_tiep |  |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | heartrate_mean | truc_tiep | có ở cả hai bên, khác loại |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | height_cm | truc_tiep |  |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | hospitaldischargestatus | truc_tiep |  |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | icu_los_min | truc_tiep |  |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | person_id | truc_tiep |  |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | source_batch | truc_tiep |  |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | source_hospital | truc_tiep |  |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | unitdischargestatus | truc_tiep |  |
| L1 | thua | raw_patient_hospital_* | patientunitstayid | standardized_patients | weight_kg | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | age | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | gcs | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | gender | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | heartrate_mean | truc_tiep | có ở cả hai bên, khác loại |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | height_cm | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | hospitaldischargestatus | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | icu_los_min | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | patient_id | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | person_id | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | source_batch | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | source_hospital | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | unitdischargestatus | truc_tiep |  |
| L1 | thua | raw_vital_hospital_* | patientunitstayid | standardized_patients | weight_kg | truc_tiep |  |
| L2 | thieu | raw_apache_hospital_* | patientunitstayid | standardized_patients | gcs | truc_tiep | có ở cả hai bên, khác loại |
| L2 | thieu | raw_patient_hospital_* | gender | standardized_patients | gender | truc_tiep | có ở cả hai bên, khác loại |
| L2 | thieu | raw_patient_hospital_* | patientunitstayid | standardized_patients | gcs | truc_tiep | có ở cả hai bên, khác loại |
| L2 | thieu | raw_patient_hospital_* | patientunitstayid | standardized_patients | heartrate_mean | truc_tiep | có ở cả hai bên, khác loại |
| L2 | thieu | raw_vital_hospital_* | patientunitstayid | standardized_patients | heartrate_mean | truc_tiep | có ở cả hai bên, khác loại |

Cạnh khác loại hiện hai lần: thiếu ở phép đo này, thừa ở phép đo kia.

### L4: 48 cạnh gián tiếp của bộ chuyển (chỉ liệt kê, KHÔNG tính vào tỷ lệ)

**Ngoài phạm vi quan sát của OpenLineage theo thiết kế**: bộ chuyển Challenge 2012 chạy bằng pandas, ngoài Spark, hệ thống chỉ biết qua sổ đăng ký nguồn. 3 cạnh trong số này có mặt trong sổ nguồn (đổi mã theo bảng tra): Gender → gender, In-hospital_death → unitdischargestatus, In-hospital_death → hospitaldischargestatus; không tính đúng, cũng không tính thừa.

| Đích | Cột nguồn chỉ chọn nhánh / gom / lọc |
|---|---|
| raw_apache_hospital_*.gcs | RecordID, Time |
| raw_apache_hospital_*.patientunitstayid | GCS, Time |
| raw_lab_hospital_*.labname | ALP, ALT, AST, Albumin, BUN, Bilirubin, Creatinine, Glucose, HCO3, HCT, K, Lactate, Mg, Na, PaCO2, PaO2, Platelets, TroponinI, TroponinT, WBC, pH |
| raw_patient_hospital_*.admissionheight | RecordID, Time |
| raw_patient_hospital_*.admissionweight | RecordID, Time |
| raw_patient_hospital_*.age | RecordID, Time |
| raw_patient_hospital_*.gender | Gender, RecordID, Time |
| raw_patient_hospital_*.hospitaldischargestatus | In-hospital_death, RecordID |
| raw_patient_hospital_*.unitdischargestatus | In-hospital_death, RecordID |
| raw_vital_hospital_*.heartrate | RecordID, Time |
| raw_vital_hospital_*.respiration | RecordID, Time |
| raw_vital_hospital_*.sao2 | RecordID, Time |
| raw_vital_hospital_*.systemicmean | RecordID, Time |
| raw_vital_hospital_*.temperature | RecordID, Time |

### L5: cột AI-ready truy được về ít nhất một cột nguồn, chỉ đi qua cạnh trực tiếp

22/23 = 95.7% [79.0%, 99.2%] cột. Chính đồ thị chuẩn đạt 21/23: ai_ready_encounters.source_system, ai_ready_encounters.gender chỉ nối về nguồn bằng cạnh gián tiếp (giá trị do điều kiện chọn ra). Hệ thống không truy được: ai_ready_encounters.source_system.

### Cảnh báo lineage sau lần chạy sạch (LINEAGE_FALLBACK > 0: có bảng phải dùng danh sách viết tay)

| error_type | so_vi_pham | bang |
|---|---|---|
| LINEAGE_FALLBACK | 0 |  |
| LINEAGE_INCOMPLETE | 0 |  |
| LINEAGE_STALE | 0 |  |
| LINEAGE_CHANGED | 0 |  |

## Lineage khi đổi công thức (BMI không còn dùng chiều cao)

| luot | bang_duoc_ghi | co_lineage_changed | muc | canh_height_bmi_truoc | canh_height_bmi_sau | canh_bot | canh_them | drift | do_thi_tro_ve |
|---|---|---|---|---|---|---|---|---|---|
| code_sai | True | True | INFO | True | False | standardized_patients.height_cm -> bmi (truc_tiep) |  |  |  |
| code_da_sua | True | True | INFO | False | True |  | standardized_patients.height_cm -> bmi (truc_tiep) |  | True |

## Provenance: phiên bản AI-ready truy được về lô raw

| Bảng | Truy được về lô raw | Đủ đúng các lô được nhận của lần chạy | Có lô không được nhận |
|---|---|---|---|
| ai_ready_labs | 8/8 = 100.0% [67.6%, 100.0%] | 6/6 = 100.0% [61.0%, 100.0%] | 0 |
| ai_ready_vitals | 8/8 = 100.0% [67.6%, 100.0%] | 6/6 = 100.0% [61.0%, 100.0%] | 0 |
| ai_ready_encounters | 8/8 = 100.0% [67.6%, 100.0%] | 6/6 = 100.0% [61.0%, 100.0%] | 0 |
| tổng | 24/24 = 100.0% [86.2%, 100.0%] | 18/18 = 100.0% [82.4%, 100.0%] | 0 |

### Thời gian truy vết

| Bảng | Hàm | Số lần | Trung bình (ms) | p50 (ms) | p95 (ms) | Số lô |
|---|---|---|---|---|---|---|
| ai_ready_encounters | trace_version | 20 | 439.6 | 437.5 | 457.3 |  |
| ai_ready_encounters | source_batches | 20 | 426.9 | 425.5 | 435.3 | 1677 |
| ai_ready_vitals | trace_version | 20 | 578.6 | 579.4 | 609.3 |  |
| ai_ready_vitals | source_batches | 20 | 557.9 | 554.3 | 574.8 | 1677 |
| ai_ready_labs | trace_version | 20 | 579.4 | 580.2 | 609.3 |  |
| ai_ready_labs | source_batches | 20 | 576.2 | 575.6 | 595.3 | 2238 |

## Provenance: bảng standardized bị ghi ngoài pipeline

| Kiểu ghi | Bị chặn | Báo đúng bảng | Phải chạy lại pipeline để khôi phục |
|---|---|---|---|
| sửa 1 ô | 5/5 = 100.0% [56.6%, 100.0%] | 5/5 = 100.0% [56.6%, 100.0%] | 0 |
| xóa 1 dòng | 5/5 = 100.0% [56.6%, 100.0%] | 5/5 = 100.0% [56.6%, 100.0%] | 0 |
| thêm 1 dòng | 5/5 = 100.0% [56.6%, 100.0%] | 5/5 = 100.0% [56.6%, 100.0%] | 0 |
| ghi đè cả bảng (noi dung y het) | 3/3 = 100.0% [43.9%, 100.0%] | 3/3 = 100.0% [43.9%, 100.0%] | 0 |
| ghi đè cả bảng (doi gia tri) | 2/2 = 100.0% [34.2%, 100.0%] | 2/2 = 100.0% [34.2%, 100.0%] | 0 |

Đối chứng (không ghi ngoài, hoặc đã RESTORE đủ các tệp cũ): bị chặn oan 0/2 lần.

Phép kiểm so tập tệp Parquet của bảng với MỌI phiên bản pipeline từng ghi. Hệ quả: ghi lại nội dung y hệt vẫn bị chặn vì tệp là tệp mới; ngược lại, đưa bảng về đúng một phiên bản cũ của pipeline (Delta RESTORE) thì được nhận, nên thực nghiệm này không chứng minh hệ thống phát hiện được việc lùi bảng về phiên bản cũ.

## Provenance: sửa tệp raw đã báo gửi mà không báo lại

| Tệp bị sửa | UNSUBMITTED_RAW_FILE | Tệp bị loại khỏi lần chạy | verify_version chỉ ra đúng tệp | Tệp khác bị báo oan | Còn báo sau khi khôi phục |
|---|---|---|---|---|---|
| 5 | 5/5 = 100.0% [56.6%, 100.0%] | 5/5 = 100.0% [56.6%, 100.0%] | 5/5 = 100.0% [56.6%, 100.0%] | 0 | 0 |

| vien | loai_bang | cot_bi_sua | bao_unsubmitted | muc | bi_loai_khoi_lan_chay | verify_version_chi_ra_tep |
|---|---|---|---|---|---|---|
| 112 | patient | admissionweight | True | WARNING | True | True |
| 250 | vital | heartrate | True | WARNING | True | True |
| 141 | lab | labresult | True | WARNING | True | True |
| 244 | apache | verbal | True | WARNING | True | True |
| 331 | patient | admissionweight | True | WARNING | True | True |

## Đối chiếu catalog: dữ liệu trong kho mà không đăng ký

Phát hiện 5 mục chính: 4/5; mục bổ sung: 0/2.

| nhom | tang | ten | mo_ta | phat_hien | bang_bi_bao | co_vi_pham |
|---|---|---|---|---|---|---|
| chinh | standardized | lau_benh_nhan_sao_chep | bảng Delta ghi tay ở tầng standardized | True | lau_benh_nhan_sao_chep | True |
| chinh | standardized | lau_xet_nghiem_tam | bảng Delta ghi tay thứ hai ở tầng standardized | True | lau_xet_nghiem_tam | True |
| chinh | ai_ready | lau_dac_trung_24h | bảng Delta ghi tay ở tầng AI-ready | True | lau_dac_trung_24h | True |
| chinh | raw | hospital_lau9999 | thư mục viện lạ ở raw, CSV đúng tên và đúng cột mẫu | True | raw_lab_hospital_lau9999; raw_patient_hospital_lau9999; raw_vital_hospital_lau9999 | True |
| chinh | ai_ready | lau_xuat_parquet | thư mục Parquet không phải Delta ở tầng AI-ready | False |  | False |
| bo_sung | ai_ready | _lau_an | bảng Delta có tên bắt đầu bằng gạch dưới | False |  | False |
| bo_sung | raw | hospital_lau9999b | thư mục viện lạ ở raw, tên tệp CSV không theo mẫu | False |  | False |

| bao_truoc_khi_tao | bao_oan_luc_co_bang_lau | bao_sau_khi_don | giay_quet |
|---|---|---|---|
| 0 |  | 0 | 1.83 |

![E3_lineage](E3_lineage.png)

![E3_ghi_ngoai](E3_ghi_ngoai.png)


## Sửa harness

- `experiments/docker-compose.yml` (commit `1359143`): đổi image dịch vụ `minio` từ `minio/minio:RELEASE.2024-06-13T22-53-53Z` sang `ghcr.io/coollabsio/minio:latest` do Docker Hub trả lỗi `pull access denied for minio/minio, repository does not exist` và máy đã có sẵn `ghcr.io/coollabsio/minio:latest`.
