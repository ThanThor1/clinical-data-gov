# Kết quả thực nghiệm D

Máy: AMD Ryzen 5 6600H with Radeon Graphics, 12 luồng, RAM 14.3 GB, Ubuntu 26.04 LTS (7.0.0-48-generic). Spark 4.2.0, Delta 4.4.1, Python 3.13.13. Metadata DB SQLite, governance-api trong tiến trình (TestClient). Code ade3e98 (ade3e98e29).

Phần bị loại vì THAT_BAI: 0.

## Quy mô theo nguồn

| Nguồn | Viện | Người bệnh | Lượt ICU | Đợt gửi | Lô (tệp) | Lượt ICU mỗi viện (min / trung vị / max) | Tử vong trong viện | Tử vong lúc ra ICU |
|---|---|---|---|---|---|---|---|---|
| eicu_demo | 186 | 1841 | 2520 | 558 | 2232 | 10 / 12 / 40 | 212/2492 = 8.5% | 126/2518 = 5.0% |
| challenge2012 | 1 | không có mã người | 4000 | 3 | 12 | 4000 / 4000 / 4000 | 554/4000 = 13.9% | 554/4000 = 13.9% |

Tỷ lệ tử vong tính trên các lượt có nhãn. Challenge 2012 chỉ có một nhãn (tử vong trong bệnh viện) được đưa vào cả hai cột, nên cột "lúc ra ICU" của nguồn này không phải tử vong tại ICU.

## Bảng raw

| Nguồn | Bảng | Số lô | Số dòng | Dung lượng (MB) |
|---|---|---|---|---|
| eicu_demo | raw_patient | 558 | 2520 | 0.87 |
| eicu_demo | raw_lab | 558 | 434660 | 24.98 |
| eicu_demo | raw_vital | 558 | 1634960 | 98.88 |
| eicu_demo | raw_apache | 558 | 2205 | 0.36 |
| challenge2012 | raw_patient | 3 | 4000 | 0.15 |
| challenge2012 | raw_lab | 3 | 237917 | 5.82 |
| challenge2012 | raw_vital | 3 | 238033 | 6.1 |
| challenge2012 | raw_apache | 3 | 3924 | 0.04 |

![D_luot_icu_moi_vien](D_luot_icu_moi_vien.png)

## Tỷ lệ ô trống ở các cột của hợp đồng raw

| Bảng | Cột | Bắt buộc | eicu_demo | challenge2012 |
|---|---|---|---|---|
| raw_patient | patientunitstayid | có | 0.0% | 0.0% |
| raw_patient | uniquepid | không | 0.0% | không có cột |
| raw_patient | hospitalid | không | 0.0% | không có cột |
| raw_patient | age | có | 0.2% | 0.0% |
| raw_patient | gender | có | 0.2% | 0.1% |
| raw_patient | admissionweight | có | 7.9% | 7.4% |
| raw_patient | unitdischargestatus | có | 0.1% | 0.0% |
| raw_patient | admissionheight | không | 2.7% | 47.3% |
| raw_patient | unitdischargeoffset | không | 0.0% | không có cột |
| raw_patient | hospitaldischargestatus | không | 1.1% | 0.0% |
| raw_lab | labid | không | 0.0% | không có cột |
| raw_lab | patientunitstayid | có | 0.0% | 0.0% |
| raw_lab | labresultoffset | có | 0.0% | 0.0% |
| raw_lab | labname | có | 0.0% | 0.0% |
| raw_lab | labresult | có | 0.6% | 0.0% |
| raw_vital | vitalperiodicid | không | 0.0% | không có cột |
| raw_vital | patientunitstayid | có | 0.0% | 0.0% |
| raw_vital | observationoffset | có | 0.0% | 0.0% |
| raw_vital | heartrate | có | 0.4% | 4.0% |
| raw_vital | sao2 | không | 11.8% | 96.6% |
| raw_vital | systemicmean | không | 86.0% | 39.5% |
| raw_vital | respiration | không | 15.5% | 76.9% |
| raw_vital | temperature | không | 93.1% | 63.8% |
| raw_apache | apacheapsvarid | không | 0.0% | không có cột |
| raw_apache | patientunitstayid | có | 0.0% | 0.0% |
| raw_apache | eyes | không | 0.0% | không có cột |
| raw_apache | motor | không | 0.0% | không có cột |
| raw_apache | verbal | không | 0.0% | không có cột |
| raw_apache | gcs | không | không có cột | 0.0% |

Ở bảng APACHE của eICU, thành phần GCS không đánh giá được ghi là -1, không tính là ô trống.

![D_o_trong](D_o_trong.png)

## Trạng thái lô sau một lần chạy sạch

| nguon | loai_bang | ACCEPTED | BLOCKED |
|---|---|---|---|
| eicu_demo | patient | 558 | 0 |
| eicu_demo | vital | 552 | 6 |
| eicu_demo | lab | 558 | 0 |
| eicu_demo | apache | 558 | 0 |
| challenge2012 | patient | 3 | 0 |
| challenge2012 | vital | 3 | 0 |
| challenge2012 | lab | 3 | 0 |
| challenge2012 | apache | 3 | 0 |

### Lô bị chặn / bỏ qua / cảnh báo tự nhiên (không có lỗi tiêm vào)

| Nguồn | Bảng | Kết quả | Vi phạm / mức (cột) | Số lô |
|---|---|---|---|---|
| eicu_demo | patient | CANH_BAO | COMPLETENESS/WARNING(admissionweight) | 17 |
| eicu_demo | vital | CANH_BAO | PLAUSIBILITY/WARNING(heartrate) | 118 |
| eicu_demo | lab | CANH_BAO | SCHEMA_TYPE_CHANGED/WARNING(labresulttext) | 68 |
| eicu_demo | patient | CANH_BAO | COMPLETENESS/WARNING(age) | 1 |
| eicu_demo | patient | CANH_BAO | PLAUSIBILITY/WARNING(admissionweight) | 2 |
| eicu_demo | patient | CANH_BAO | DISTRIBUTION_INCONSISTENCY/WARNING(age) | 3 |
| eicu_demo | vital | CHAN | PLAUSIBILITY/BREAKING(heartrate) | 3 |
| eicu_demo | vital | CHAN | COMPLETENESS/BREAKING(heartrate) | 3 |
| challenge2012 | vital | CANH_BAO | PLAUSIBILITY/WARNING(heartrate) | 3 |

## Số dòng AI-ready sau một lần chạy sạch

| bang | challenge2012 | eicu_demo | tổng |
|---|---|---|---|
| ai_ready_encounters | 4000 | 2520 | 6520 |
| ai_ready_vitals | 238033 | 1629921 | 1867954 |
| ai_ready_labs | 237917 | 434660 | 672577 |
