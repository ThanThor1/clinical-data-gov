# Giải thích pipeline – từ bệnh viện gửi dữ liệu đến bảng AI-ready

Tài liệu này kể lại toàn bộ đường đi của dữ liệu bằng ví dụ cụ thể, theo cách dễ hiểu. Cuối mỗi phần có bảng
đối chiếu sang thuật ngữ và tên code trong project.

---

## 0. Dự án này làm gì

### 0.1. Mục đích

Nhóm AI cần dữ liệu ICU của nhiều bệnh viện để huấn luyện mô hình **dự đoán tử vong trong bệnh viện** (XGBoost).
Dự án xây một **pipeline xử lý dữ liệu có lớp quản trị** đặt giữa dữ liệu bệnh viện gửi lên và mô hình: mọi dữ liệu
phải đi qua pipeline này trước khi tới mô hình.

### 0.2. Dự án làm gì: đầu vào → xử lý → đầu ra

#### Đầu vào: dữ liệu gì, có thể lỗi gì

Đầu vào là **file CSV bệnh viện gửi lên theo từng đợt**: mỗi viện, mỗi đợt gửi 3–4 file – bệnh nhân (`patient`),
xét nghiệm (`lab`), sinh hiệu (`vitalPeriodic`), điểm APACHE (`apacheApsVar`, không bắt buộc). Dữ liệu đến từ hai
hệ thống nguồn: eICU (186 viện) và Challenge 2012 (định dạng khác hẳn). Số liệu cụ thể ở mục 0.3.

Dữ liệu này có thể có các lỗi sau:

| Loại lỗi | Ví dụ |
|---|---|
| **Đổi tên cột** | Viện đổi phần mềm, cột `admissionweight` thành `weight` |
| **Mất cột / thiếu cột bắt buộc** | File không còn cột `gender` |
| **Đổi kiểu dữ liệu** | Cột tuổi từ số thành chữ |
| **Ô trống quá nhiều** | 90% bệnh nhân trống cân nặng |
| **Giá trị vô lý** | Nhịp tim 500, cân nặng 9999 |
| **Sai định dạng / sai mã** | Giới tính ghi `X`, tuổi ghi `abc` |
| **Khác đơn vị** | Nhiệt độ ghi độ F thay vì độ C |
| **Khác cách ghi giữa các nguồn** | Challenge 2012 ghi giới tính 0/1, giá trị thiếu là -1, giờ dạng hh:mm |
| **Khác định nghĩa** | Challenge 2012 chỉ có "tử vong trong bệnh viện", không có "tử vong lúc ra ICU" |
| **File bị sửa sau khi gửi**, hoặc **bảng bị ghi đè ngoài pipeline** | Ai đó sửa tay cân nặng trong bảng đã xử lý |
| **Lỗi do chính code pipeline** | Code lỡ đổi cân nặng sang pound: 70 → 154, vẫn nằm trong khoảng hợp lý |

#### Xử lý: 5 việc

| Việc | Làm gì | Ví dụ |
|---|---|---|
| **Kiểm tra chất lượng** | So từng đợt với hợp đồng dữ liệu của bảng và với lần gửi trước; sai nặng thì chặn đợt đó | Viện gửi nhịp tim 500 ở nhiều dòng → đợt đó bị chặn |
| **Chuẩn hóa** | Đưa dữ liệu mọi viện về cùng tên cột, kiểu, đơn vị, mã; giá trị vô lý → để trống | `admissionweight` → `weight_kg`; độ F → độ C; `Male` → `M` |
| **Kiểm tra cả bộ dữ liệu (gate3)** | Trước khi lên AI-ready: danh tính đã che chưa, nhãn có đáng tin không, có viện nào gửi sai đơn vị không | Viện gửi glucose theo mmol/L: từng giá trị vẫn hợp lệ nhưng lệch 18 lần so với các viện khác → chặn |
| **Ghi nguồn gốc** | Lưu mỗi bảng được tạo từ những file nào (kèm checksum), lần chạy nào, code phiên bản nào | Từ bảng cho AI lần ngược được về file của viện 108, đợt 08:00 ngày 25/11 |
| **Kiểm soát truy cập** | Mỗi tài khoản chỉ đọc được các tầng được phép, cột nhạy cảm bị ẩn; mọi lần đọc / ghi được ghi log | Nhà nghiên cứu đọc dữ liệu gốc → bị từ chối, lần từ chối được ghi log |

#### Đầu ra: được gì, đảm bảo gì

**Kết quả:** bảng **`ai_ready_mortality_24h`** – mỗi lượt nằm ICU một dòng, 23 đặc trưng của 24 giờ đầu nằm ICU và
nhãn tử vong trong bệnh viện, mã bệnh nhân và mã người đã thay bằng mã băm. Kèm theo mỗi bảng AI-ready là một
**datasheet** (mục đích, định nghĩa nhãn, nguồn, giấy phép, hạn chế) và metadata DB của nền tảng ghi catalog, lỗi đã phát
hiện, nguồn gốc và log truy cập.

**Pipeline đảm bảo:**

| Đảm bảo | Nhờ đâu |
|---|---|
| Đợt dữ liệu vi phạm nặng hợp đồng **không bao giờ** lên tầng standardized và AI-ready; các đợt khác vẫn được xử lý | Hai cổng kiểm tra từng đợt; đợt BLOCKED bị loại trước khi chuẩn hóa |
| Mọi viện, mọi nguồn có **cùng tên cột, kiểu, đơn vị, mã**; cân nặng, chiều cao, sinh hiệu, GCS ngoài khoảng hợp lý bị để trống | Chuẩn hóa theo hợp đồng `standardized_*` và kiểm tra lại bảng sau chuẩn hóa |
| Đổi tên / xóa / đổi kiểu cột được **phát hiện và ghi lại**, kèm bảng AI-ready bị ảnh hưởng | Schema registry so với lần gửi trước; lineage để tìm bảng bị ảnh hưởng |
| Bảng AI-ready **không chứa mã bệnh nhân / mã người thật** hay cột định danh; tổ hợp tuổi + giới quá hiếm được cảnh báo | Giả danh HMAC-SHA256 (`patient_hash`, `person_hash`); luật quyền riêng tư chặn nếu còn sót cột định danh; k-anonymity (gate3) |
| Bảng AI-ready **dùng được cho học máy**: không lô nào sai đơn vị, nhãn không bị đảo, không trùng bản ghi, biết người nào nằm nhiều lượt | gate3 kiểm tra cả bộ dữ liệu (`governance/readiness.py`) |
| Mỗi phiên bản bảng AI-ready **truy ngược được** về từng file nguồn (viện, đợt, checksum) | Provenance ghi từng lô và từng phiên bản bảng |
| Bảng bị sửa ngoài pipeline thì **không được dùng** để tạo AI-ready | Kiểm checksum đầu vào với các phiên bản pipeline đã ghi |
| Code pipeline đổi mà cùng đầu vào cho đầu ra lệch → **bị chặn** (có hồ sơ mới cùng lúc thì so trên các viện không đổi) | So hồ sơ đầu ra với phiên bản trước (pipeline drift) |
| Mọi lần đọc / ghi **đều được kiểm quyền và ghi log**; sửa, xóa hay chèn dòng log **bị phát hiện** | RBAC thực thi trong `read_table`; log có chuỗi băm HMAC |

**Không đảm bảo** (giới hạn đã biết):

- Giá trị **sai nhưng vẫn hợp lý** do bệnh viện ghi nhầm (cân nặng thật 70 ghi thành 75) – không có gì để so.
- Ở **lần gửi đầu tiên** của một bảng, chưa có lịch sử nên chưa phát hiện được đổi tên cột, chỉ bắt được thiếu cột
  bắt buộc.
- Lỗi vài dòng (dưới 5 dòng) chỉ bị cảnh báo, không bị chặn; các giá trị vô lý đó được để trống khi chuẩn hóa.
- Cảnh báo của gate3 **không chặn** dữ liệu (ví dụ một người nằm nhiều lượt): người dùng phải tự xử lý khi chia
  train / test. Challenge 2012 không có mã người nên không kiểm tra được điều này cho nguồn đó.
- Ngưỡng của gate3 (lệch 3 lần, khoảng tỷ lệ nhãn) là quy tắc kinh nghiệm, đã kiểm trên dữ liệu thật để không chặn oan.

### 0.3. Đầu vào và đầu ra cụ thể

Số liệu dưới đây lấy từ lần chạy gần nhất trên máy (ngày 25/11/2026).

#### Đầu vào

**Nguồn 1 – eICU-CRD Demo 2.0.1** (`data/01_landing/`), 186 bệnh viện:

| File | Số dòng | Mỗi dòng là | Cột chính được dùng |
|---|---|---|---|
| `patient.csv` | 2.520 | Một lượt nằm ICU | `patientunitstayid`, `age`, `gender`, `admissionweight`, `admissionheight`, `unitdischargeoffset`, `unitdischargestatus`, `hospitaldischargestatus`, `hospitalid` (file có 29 cột) |
| `lab.csv` | 434.660 | Một kết quả xét nghiệm | `patientunitstayid`, `labname`, `labresult`, `labresultoffset` |
| `vitalPeriodic.csv` | 1.634.960 | Một lần đo sinh hiệu (5 phút / lần) | `patientunitstayid`, `observationoffset`, `heartrate`, `systemicmean`, `sao2`, `respiration`, `temperature` |
| `apacheApsVar.csv` | 2.205 | Điểm APACHE của một lượt nằm ICU | `patientunitstayid`, `eyes`, `motor`, `verbal` (3 thành phần của điểm GCS) |

**Nguồn 2 – PhysioNet Challenge 2012, set A** (`data/01_landing/challenge2012/`):

| File | Nội dung |
|---|---|
| `set-a.tar.gz` | 4.000 file, mỗi file một lượt nằm ICU, dạng dài `Time,Parameter,Value` |
| `Outcomes-a.txt` | 4.000 dòng: `RecordID`, `SAPS-I`, `SOFA`, `Length_of_stay`, `Survival`, `In-hospital_death` |

Một file của Challenge 2012 trông như sau – khác hẳn eICU:
```
Time,Parameter,Value
00:00,RecordID,141834
00:00,Age,52
00:00,Gender,1          ← 1 = nam, 0 = nữ (eICU ghi "Male"/"Female")
00:00,Weight,73
01:52,HR,101            ← nhịp tim, giờ ghi dạng hh:mm (eICU ghi số phút)
01:52,Temp,36.3
```

#### Sau khi vào raw

`s3://lakehouse/raw/` (hoặc `data/raw/` khi chạy không có MinIO): **187 thư mục bệnh viện** (186 viện eICU +
`hospital_c2012`), mỗi viện 3 đợt, tổng **2.245 file CSV**. Nội dung file giữ nguyên, chỉ chia theo viện và đợt.
Catalog có **748 bảng raw** (mỗi viện 3–4 loại dữ liệu).

#### Sau khi chuẩn hóa (tầng standardized, bảng Delta Lake)

Ở lần chạy này, **2.238 lô được nhận, 6 lô bị chặn** (các lô bị gây lỗi giả lập trong kịch bản demo).

| Bảng | Số dòng | Mỗi dòng là | Cột |
|---|---|---|---|
| `standardized_patients` | 6.520 (2.520 eICU + 4.000 Challenge 2012) | Một lượt nằm ICU | `patient_id`, `age`, `gender`, `weight_kg`, `height_cm`, `icu_los_min`, `unitdischargestatus`, `hospitaldischargestatus`, `heartrate_mean`, `gcs`, `source_hospital`, `source_batch` |
| `standardized_labs` | 672.577 | Một kết quả xét nghiệm | `patient_id`, `lab_name`, `lab_value`, `lab_offset`, `source_hospital`, `source_batch` |
| `standardized_vitals` | 1.867.954 | Một lần đo sinh hiệu | `patient_id`, `observation_offset`, `heartrate`, `systemicmean`, `sao2`, `respiration`, `temperature`, `source_hospital`, `source_batch` |

Ví dụ một dòng `standardized_patients`:
```
patient_id=544159  age=29  gender=M  weight_kg=57.0  height_cm=170.0  icu_los_min=639
hospitaldischargestatus=Alive  heartrate_mean=100.87  gcs=15
source_hospital=146  source_batch=hospital_146/2026-11-25_08-00-00
```

Thay đổi so với đầu vào:
- tên cột thống nhất (`patientunitstayid` → `patient_id`, `admissionweight` → `weight_kg`...);
- tuổi `"> 89"` → 90, giới tính → M / F / U, độ F → độ C;
- giá trị ngoài khoảng hợp lý (cân nặng ngoài 20–400 kg, nhịp tim 500...) → để trống;
- chỉ giữ các cột dùng tới (patient từ 29 cột còn 12);
- thêm `source_hospital`, `source_batch`: dòng này đến từ viện nào, đợt nào.

#### Đầu ra cuối cùng (tầng AI-ready, bảng Delta Lake)

**`ai_ready_mortality_24h`** – đầu vào của mô hình XGBoost:

- **6.320 dòng**, mỗi dòng **một lượt nằm ICU** (2.326 eICU + 3.994 Challenge 2012), sau khi lọc tuổi ≥ 18, nằm
  ICU ≥ 4 giờ, có nhãn. Một người có thể nằm nhiều lượt: 416 người eICU chiếm 1.095 lượt.
- **745 ca tử vong** (`mortality = 1`), 5.575 ca sống (`mortality = 0`).
- **27 cột**:

| Nhóm | Cột |
|---|---|
| Định danh (đã băm) | `patient_hash` – HMAC-SHA256 của mã lượt nằm ICU; `person_hash` – HMAC-SHA256 của mã người (để chia train / test theo người; trống với Challenge 2012) |
| Nguồn | `source_system` (`eicu_demo` / `challenge2012`) |
| Thông tin chung (4) | `age`, `male_sex`, `bmi`, `gcs` |
| Sinh hiệu 24 giờ đầu (9) | `heartrate_mean`, `heartrate_min`, `heartrate_max`, `systemicmean_max`, `sao2_mean`, `sao2_min`, `respiration_mean`, `respiration_max`, `temperature_mean` |
| Xét nghiệm 24 giờ đầu (10) | `creatinine_max`, `bun_mean`, `lactate_mean`, `lactate_max`, `wbc_mean`, `hemoglobin_mean`, `platelets_mean`, `bilirubin_mean`, `glucose_mean`, `glucose_max` |
| Nhãn | `mortality` – tử vong trong bệnh viện (1 / 0) |

Tổng cộng **23 đặc trưng** (4 + 9 + 10) + nhãn, đúng các đặc trưng mà notebook XGBoost của nhóm AI dùng. Phần eICU
khớp cohort của bài báo gốc (2.326 bệnh nhân).

**`ai_ready_icu_mortality`** – bảng mẫu nhỏ hơn: 6.520 dòng, 9 cột (`patient_hash`, `person_hash`, `age`, `gender`,
`weight_kg`, `heartrate_mean`, `creatinine_max`, `glucose_mean`, nhãn `icu_mortality`).

#### Đầu ra phụ (metadata, trong metadata DB của nền tảng quản trị)

Metadata nằm ở PostgreSQL (`metadata-db`, docker-compose) hoặc SQLite `metadata.db` khi chạy một máy, và **chỉ
governance-api đọc / ghi**. Pipeline báo số liệu lên API; dashboard đọc qua API.

| Bảng | Chứa gì |
|---|---|
| `datasets` | Catalog: 753 bảng (748 raw + 3 standardized + 2 AI-ready) |
| `batch_ingestions` | Mỗi lô của mỗi lần chạy: file, checksum, số dòng, ACCEPTED / BLOCKED / SKIPPED |
| `dataset_versions` | Mỗi phiên bản bảng standardized / AI-ready: checksum, phiên bản Delta, phiên bản code, tạo từ những lô nào |
| `violations` | Các lỗi phát hiện được, mức độ, lô gây lỗi, bảng AI-ready bị ảnh hưởng, trạng thái |
| `lineage_edges` | Cột nào sinh ra cột nào |
| `schema_versions` | Lịch sử schema của từng bảng |
| `audit_log` | Mọi lần đọc / ghi / bị từ chối, có chuỗi băm chống sửa |
| `readiness_reports` | Kết quả gate3 và datasheet của mỗi lần tạo bảng AI-ready |
| `violation_acknowledgements` | Cảnh báo kỹ sư đã xem xét và chấp nhận rủi ro (lần chạy sau gặp lại thì tự đóng) |
| `config_documents` | Hợp đồng, sổ nguồn, phân quyền – mỗi lần sửa một phiên bản (ai sửa, khi nào) |
| `openlineage_events` | Sự kiện OpenLineage Spark đã gửi lên, đánh dấu dùng cho bảng nào, lần chạy nào |

### 0.4. Ba tầng dữ liệu

Dữ liệu được lưu thành 3 tầng, mỗi tầng là một mức xử lý:

| Tầng | Chứa gì | Ai được đọc |
|---|---|---|
| **Raw** | File CSV đúng như bệnh viện gửi, không sửa. Mỗi viện, mỗi đợt một thư mục | Kỹ sư dữ liệu |
| **Standardized** | Dữ liệu của các đợt đã qua kiểm tra, gộp mọi viện, cùng một schema. Mỗi lần đo một dòng, còn mã bệnh nhân thật | Kỹ sư dữ liệu, chuyên viên phân tích (bị ẩn cột mã bệnh nhân) |
| **AI-ready** | Bảng đầu vào cho mô hình: mỗi bệnh nhân một dòng, đã thay mã bệnh nhân bằng mã băm | Thêm nhà nghiên cứu |

Luồng xử lý:

```
Bệnh viện gửi file CSV
        │
        ▼
RAW            lưu nguyên bản, đăng ký vào catalog
        │      Spark: kiểm tra từng đợt (2 cổng) → đợt lỗi bị chặn
        │             chuẩn hóa các đợt đạt
        ▼
STANDARDIZED   bảng chung, sạch, cùng schema
        │      Spark: kiểm tra nguồn gốc đầu vào → thay mã bệnh nhân bằng mã băm
        │             chọn bệnh nhân, tính 23 chỉ số 24 giờ đầu → kiểm tra lại
        ▼
AI-READY       bảng đầu vào cho mô hình
        │
        ▼
Mô hình XGBoost

Mọi bước đều báo lên governance-api, nền tảng ghi vào metadata DB: catalog, lineage, provenance, vi phạm, audit log.
```

### 0.5. Công nghệ dùng

| Công nghệ | Dùng để làm gì trong dự án |
|---|---|
| **Apache Spark** | Xử lý dữ liệu ở hai bước raw → standardized và standardized → AI-ready (đọc CSV, tính hồ sơ chất lượng, chuẩn hóa, tính đặc trưng). Chạy một máy (`local[*]`) hoặc cụm 1 master + 2 worker |
| **MinIO** | Kho lưu trữ đối tượng tương thích S3, chứa cả 3 tầng trong bucket `lakehouse` |
| **Delta Lake** | Định dạng bảng của tầng standardized và AI-ready. Ghi có giao dịch (lỗi giữa chừng không để lại bảng hỏng) và lưu các phiên bản cũ |
| **FastAPI** (`governance-api`) | Cửa duy nhất vào nền tảng quản trị: cổng kiểm tra, lineage, provenance, vi phạm, phân quyền, audit, cấu hình |
| **PostgreSQL** (`metadata-db`) | Lưu metadata: catalog, lịch sử schema, lineage, provenance, vi phạm, audit log, cấu hình có phiên bản (SQLite khi chạy một máy) |
| **OpenLineage** | Spark tự sinh lineage mức cột, gửi http tới governance-api |
| **YAML** | Bản nạp lần đầu của hợp đồng (`contracts/`), sổ nguồn (`sources/`), phân quyền (`policies.yaml`) |
| **Streamlit** | Dashboard quản trị có đăng nhập (client của governance-api) |
| **Docker Compose** | Chạy MinIO, PostgreSQL, governance-api, cụm Spark, pipeline và dashboard |

### 0.6. Sơ đồ kỹ thuật

Sơ đồ dưới đây là cùng luồng ở mục 0.4, nhưng ghi bằng tên thật trong project:

```
 GIẢ LẬP NGUỒN (pandas, chỉ để demo)
 data/01_landing ─▶ tách 186 viện + chuyển Challenge 2012 về chuẩn ─▶ chia 3 đợt
                                                                       │ ghi qua giao thức S3
═══════════════════════════════════════════════════════════════════════▼════════════
 NỀN TẢNG                                              MinIO  s3://lakehouse

 RAW            raw/hospital_<mã>/<đợt>/{patient, lab, vitalPeriodic, apacheApsVar}.csv
                + đăng ký catalog
      │  Spark: "dữ liệu viện gửi có dùng được không?"
      ▼
 STANDARDIZED   standardized/{patients, labs, vitals}                 (bảng Delta Lake)
      │  Spark: "đưa cho AI ở dạng an toàn và đáng tin"
      ▼
 AI-READY       ai_ready/{ai_ready_icu_mortality, ai_ready_mortality_24h}   (bảng Delta Lake)
      │
      ▼
 Nhóm AI đọc qua lớp phân quyền → huấn luyện XGBoost + SHAP
═════════════════════════════════════════════════════════════════════════════════════
 NỀN TẢNG QUẢN TRỊ (tách riêng, chỉ nói chuyện qua HTTP):
   governance-api (FastAPI) ── metadata-db (PostgreSQL)      dashboard = client của API
   catalog, hợp đồng / nguồn / phân quyền có phiên bản, schema registry, cổng kiểm tra,
   lineage, provenance, vi phạm, audit
   Ba điểm nối với pipeline:
     cổng kiểm tra  : Spark tính hồ sơ / số liệu tổng hợp → API quyết định qua / chặn (không gửi dữ liệu bệnh nhân)
     lineage        : listener OpenLineage của Spark → POST /api/v1/lineage
     đọc dữ liệu    : read_table hỏi API được phép không, cột nào ẩn → API ghi audit
```

---

## 1. Dữ liệu và việc "bệnh viện gửi file"

### 1.1. Hai bộ dữ liệu

| Nguồn | Nội dung | Quy mô |
|---|---|---|
| **eICU-CRD Demo 2.0.1** (PhysioNet) | CSV dạng bảng: `patient`, `lab`, `vitalPeriodic`, `apacheApsVar` | 186 bệnh viện, khoảng 2,07 triệu dòng |
| **PhysioNet/CinC Challenge 2012** | Dạng dài `Time,Parameter,Value`, mã hóa khác (giới tính 0/1, thiếu = -1, giờ dạng hh:mm) | 4.000 lượt nằm ICU |

Challenge 2012 có mặt để chứng minh nền tảng xử lý được **nguồn không đồng nhất**.

### 1.2. Phần giả lập – không thuộc nền tảng

Bộ eICU là **một file gộp chung 186 viện**. Để có cảnh "nhiều bệnh viện gửi dữ liệu theo đợt", nhóm giả lập:

1. `split_hospitals`: cắt file gộp thành từng viện.
2. `source_adapters`: chuyển Challenge 2012 về schema chuẩn, theo khai báo trong `sources/challenge2012.yaml`.
3. `split_snapshots`: chia bệnh nhân của mỗi viện thành 3 đợt (08:00, 14:00, 20:00), rồi ghi lên MinIO.

Đặc tả gọi đây là bước "Tiếp nhận". Ngoài đời, **không ai chạy bước này**: mỗi bệnh viện tự upload file lên
kho S3. **Nền tảng thật sự bắt đầu từ tầng raw.**

### 1.3. Mỗi viện gửi gì, gửi thế nào

```
s3://lakehouse/raw/hospital_108/
   ├─ 2026-11-25_08-00-00/      ← đợt 1 (1/3 số bệnh nhân của viện)
   │    ├─ patient.csv           tuổi, giới, cân nặng, chiều cao, nhãn tử vong...
   │    ├─ lab.csv               kết quả xét nghiệm
   │    ├─ vitalPeriodic.csv     sinh hiệu theo thời gian
   │    └─ apacheApsVar.csv      (không bắt buộc) thành phần điểm GCS
   ├─ 2026-11-25_14-00-00/      ← đợt 2
   └─ 2026-11-25_20-00-00/      ← đợt 3 (đợt bị gây lỗi giả lập khi demo)
```

- 186 viện eICU cộng `hospital_c2012` là **187 nơi gửi**, tổng khoảng 2.200 lô.
- **Hình thức gửi:** ghi file qua giao thức S3 (lệnh PUT object). Đây là kênh "gửi file theo đợt lên kho đối
  tượng", phổ biến trong các mạng nghiên cứu đa trung tâm.
- **Đơn giản hóa trong demo:** mọi viện dùng chung một tài khoản MinIO và ghi thẳng vào raw. Khi triển khai
  thật, mỗi viện sẽ có tài khoản riêng chỉ được ghi vào thư mục của mình, kèm vùng nhận (inbox) và manifest.

**Quy ước đường dẫn** là "hợp đồng giao nhận" giữa bệnh viện và nền tảng:

| Phần đường dẫn | Cho biết |
|---|---|
| `hospital_108` | **Ai gửi** |
| `2026-11-25_14-00-00` | **Đợt nào** |
| `patient.csv` | **Loại dữ liệu gì** |

---

## 2. Đăng ký catalog – việc đầu tiên khi có dữ liệu ở raw

### 2.1. Một bản ghi catalog là gì

**Một bản ghi = một bảng logic = (một loại dữ liệu) × (một bệnh viện), gộp mọi đợt gửi.**

```
raw_patient_hospital_108  =  dữ liệu BỆNH NHÂN của BỆNH VIỆN 108, mọi đợt cộng lại

   raw/hospital_108/2026-11-25_08-00-00/patient.csv  ┐
   raw/hospital_108/2026-11-25_14-00-00/patient.csv  ├─ 1 bản ghi catalog
   raw/hospital_108/2026-11-25_20-00-00/patient.csv  ┘
```

Từng đợt (từng file) **không** nằm trong catalog. Chúng được ghi riêng ở bảng `batch_ingestions` (provenance).

### 2.2. Các trường được điền tự động, lấy từ đâu

```
name              raw_patient_hospital_108
tier              raw
hospital / owner  Bệnh viện 108 / Đội IT Bệnh viện 108
source_system     eicu_demo  (csv_wide)
sensitive_columns patientunitstayid,uniquepid,...
contract          raw_patient v1.2
file_path         s3://lakehouse/raw/hospital_108/*/patient.csv
row_count         1234
updated_at        2026-11-25 10:30:00
```

| Trường | Lấy từ | Cơ chế |
|---|---|---|
| `hospital` | Tên thư mục `hospital_108` | Cắt tiền tố `hospital_` |
| `name` | Tên file + mã viện | `patient.csv` → loại `patient` → `raw_patient_hospital_108` |
| `tier` | Code | Bước đăng ký raw luôn ghi `raw` |
| `owner` | Luật trong code | patient → "Đội IT", lab → "Khoa xét nghiệm", vital → "Đơn vị ICU", apache → "Khoa hồi sức" |
| `source_system`, `source_format` | `sources/*.yaml` | Viện thuộc nguồn nào (không khai riêng thì là eICU) |
| `sensitive_columns`, `contract`, `description` | `contracts/*.yaml` | Hợp đồng có `applies_to` khớp tên bảng; lấy các cột `sensitive: true` |
| `file_path` | Quy ước đường dẫn | `<raw>/hospital_<mã>/*/<tên file>` |
| `row_count` | Đếm trực tiếp | Đọc mọi file trên MinIO, đếm dòng trừ dòng tiêu đề |

### 2.3. Hai loại file YAML do người viết

| File | Là gì | Số lượng | Khi nào viết |
|---|---|---|---|
| `contracts/*.yaml` | **Hợp đồng dữ liệu**: bảng phải có cột gì, kiểu gì, khoảng giá trị nào, được trống bao nhiêu, cột nào nhạy cảm | 9 file, **mỗi loại bảng một file** (dùng ký tự đại diện `raw_patient_hospital_*`) | Khi đổi quy tắc chất lượng (tăng `version`) |
| `sources/*.yaml` | **Sổ đăng ký nguồn**: định dạng gốc, giấy phép, viện nào thuộc nguồn, cách ánh xạ về schema chuẩn | 2 file, **mỗi hệ thống nguồn một file** | Khi kết nối thêm một hệ thống nguồn mới |

Viện mới **cùng hệ thống** (eICU) gửi dữ liệu thì không ai phải viết gì: pipeline tự đăng ký và tự áp hợp đồng.

### 2.4. Vì sao phải đăng ký

Catalog **được dùng thật**, không chỉ để xem:

- **Ẩn cột nhạy cảm:** khi đọc bảng, hệ thống lấy `sensitive_columns` từ catalog để ẩn với người không đủ quyền.
- **Phân quyền:** xác định bảng thuộc tầng nào để biết vai trò nào được đọc.
- **Tìm dữ liệu:** `read_table("researcher_bob", "ai_ready_mortality_24h")` tra `file_path` để biết bảng nằm đâu.
- **Trách nhiệm:** `owner` cho biết ai phải xử lý khi có vi phạm.

Mỗi lần chạy, pipeline **đăng ký lại** (upsert): lần đầu thì thêm, các lần sau cập nhật số dòng và thời gian.

| Đối chiếu | Trong project |
|---|---|
| Bảng catalog | Bảng `datasets` trong metadata DB (qua governance-api) |
| Hàm đăng ký | `register_dataset` – `catalog_access/catalog.py` |
| Đăng ký bảng raw | `register_raw_tables` – `pipeline/ingest_raw.py` |
| Lấy thông tin từ hợp đồng | `catalog_metadata` – `governance/contracts.py` |

---

## 3. Từ raw lên standardized – "văn phòng nhận hồ sơ"

### 3.1. Bối cảnh ví dụ

Ba viện gửi **danh sách bệnh nhân** (`patient.csv`) của đợt sáng. Văn phòng phải gộp thành **một sổ chung, sạch,
cùng một mẫu** – bảng `standardized_patients`.

**🏥 Viện A** – gửi đúng mẫu, có một chỗ ghi nhầm
```
mã_BN   tuổi   giới     cân_nặng
1001    65     Male     70
1002    > 89   Female   55
1003    40     Male     9999     ← ghi nhầm
```

**🏥 Viện B** – đổi tên một cột (phần mềm mới xuất ra "weight")
```
mã_BN   tuổi   giới     weight
2001    50     Female   60
2002    70     Male     80
```

**🏥 Viện C** – rất nhiều ô cân nặng bị bỏ trống
```
mã_BN   tuổi   giới     cân_nặng
3001    30     Male     (trống)
3002    45     Female   (trống)
3003    60     Male     (trống)
... 20 bệnh nhân, 18 người trống cân nặng
```

### 3.2. Bước 1 – Nhận hồ sơ, đánh số (kiểm kê)

Văn phòng ghi vào **sổ nhận**:

| STT | Viện | Đợt | Mẫu đơn có những mục | Mã niêm phong |
|---|---|---|---|---|
| 1 | A | sáng 25/11 | mã_BN, tuổi, giới, cân_nặng | `a1b2…` |
| 2 | B | sáng 25/11 | mã_BN, tuổi, giới, **weight** | `c3d4…` |
| 3 | C | sáng 25/11 | mã_BN, tuổi, giới, cân_nặng | `e5f6…` |

**Mã niêm phong (checksum)** là "dấu vân tay" của nội dung file, tính bằng SHA-256:

- Cùng nội dung thì luôn cùng mã → nhận ra file **đã xử lý rồi**, lần sau khỏi kiểm lại.
- Sửa dù chỉ một ký tự thì mã khác hẳn → **phát hiện file bị sửa** sau khi gửi.
- Chỉ cần lưu 64 ký tự → **chứng minh** dữ liệu cuối cùng được tạo từ đúng file nào.

**Mục đích của bước này:** lập danh sách đầy đủ những gì đang có trong raw, để mọi bước sau làm việc trên đó.
Dòng tiêu đề (danh sách mục) còn dùng để **gom nhóm** các file cùng mẫu, vì Spark đọc nhiều CSV một lần sẽ
khớp cột theo vị trí – file khác thứ tự cột phải đọc riêng, nếu không dữ liệu bị lệch cột.

**Đầu ra:** một danh sách trong bộ nhớ, mỗi file một mục (code gọi là `FileGui`):

```python
FileGui(vien="A", dot="sáng 25/11", loai="patient",
        duong_dan="s3://lakehouse/raw/hospital_A/.../patient.csv",
        tieu_de=("mã_BN", "tuổi", "giới", "cân_nặng"), checksum="a1b2…")
# tính ra thêm: .bang = "raw_patient_hospital_A", .nhan_lo = "hospital_A/sáng 25/11"
```

### 3.3. Bước 2 – Áp các đổi tên đã được duyệt

Nếu trước đây kỹ sư dữ liệu đã ký xác nhận *"`weight` của viện B chính là cân nặng"*, thì văn phòng ghi chú vào
hồ sơ viện B: **khi đọc, hiểu `weight` là cân nặng**.

- Chỉ áp cho **đúng bảng đã duyệt** (duyệt cho viện B không áp sang viện khác).
- Chỉ áp khi file **vẫn dùng tên mới** và **chưa có** tên theo hợp đồng.
- **File gốc trên MinIO không bị sửa** – chỉ đổi tên lúc đọc.

Lần đầu chưa có lần duyệt nào, nên bước này không làm gì. (Viện B sẽ được duyệt ở mục 3.8.)

### 3.4. Bước 3 – Đọc lướt, ghi nhận xét (khám sức khỏe)

Một nhân viên – **Spark** – đọc **cả 3 file cùng lúc** và ghi **phiếu nhận xét** cho từng hồ sơ. Lúc này
**chưa duyệt, chưa sửa gì**, chỉ đếm:

| | Viện A | Viện B | Viện C |
|---|---|---|---|
| Số người | 3 | 2 | 20 |
| Có mục cân nặng? | Có | **Không** (có mục lạ "weight") | Có |
| Cân nặng bỏ trống | 0 | – | **18 / 20 (90%)** |
| Cân nặng vô lý (ngoài 20–400 kg) | **1 người (9999)** | – | 0 |

Phiếu nhận xét thật của viện A trông như sau:

```python
{
  "so_dong": 3,
  "hop_dong": "raw_patient v1.2",
  "cot": {
    "admissionweight": {
      "type": "int", "null_pct": 0.0, "so_rong": 0, "mean": 3374.7,
      "vi_pham": {
        "conformance.type":   [0, []],
        "plausibility.range": [1, ["9999"]]      # 1 dòng ngoài [20, 400], ví dụ: 9999
      }
    },
    ...
  }
}
```

Vì sao làm vậy:

- Các bước kiểm sau **chỉ đọc phiếu**, không đọc lại dữ liệu → nhanh.
- Spark làm **một lần quét** (`groupBy` theo file) cho hàng trăm hồ sơ cùng lúc.
- Phiếu được **lưu theo mã niêm phong**: lần sau, file không đổi thì lấy phiếu cũ, khỏi chạy Spark (xử lý tăng
  dần). Riêng hồ sơ có đổi tên đã duyệt thì luôn khám lại, vì phiếu cũ được lập khi chưa đổi tên.

### 3.5. Bước 4 – Cán bộ duyệt hồ sơ: hai lần kiểm (hai cổng)

Cán bộ chỉ nhìn **phiếu nhận xét** và **bản quy định** (hợp đồng dữ liệu). Bản quy định ghi:

> Bắt buộc có mục cân nặng. Cân nặng từ 20 đến 400 kg. Được bỏ trống tối đa 30%.
> Chỉ coi là lỗi nghiêm trọng khi có từ 5 người sai trở lên.

#### Kiểm lần 1 (cổng 1): "Điền đúng mẫu đơn chưa?"

Chỉ xem **các mục (cột)**, chưa xem nội dung:

- Có đủ các mục **bắt buộc** không? Kiểu dữ liệu có đúng không?
- So với **lần gửi trước** của chính viện đó: có mục nào bị **đổi tên, xóa, đổi kiểu** không?
  (Lần gửi đầu tiên chưa có gì để so – chỉ ghi lại làm phiên bản 1.)

| Viện | Kết quả |
|---|---|
| A | Đủ mục ✅ |
| B | **Thiếu mục "cân nặng"**, có mục lạ "weight" ❌ → **TRẢ LẠI** |
| C | Đủ mục ✅ |

#### Kiểm lần 2 (cổng 2): "Nội dung điền có ổn không?"

Chỉ kiểm các viện đã qua lần 1. Theo khung chất lượng của Kahn, gồm 3 nhóm:

| Nhóm | Kiểm | Ví dụ lỗi |
|---|---|---|
| **Đầy đủ** | Ô trống có vượt mức cho phép không | Cân nặng trống 90% |
| **Đúng định dạng** | Đúng kiểu, đúng mẫu, đúng tập giá trị cho phép | Tuổi = "abc", giới = "X" |
| **Hợp lý** | Nằm trong khoảng hợp lý | Cân nặng 9999, nhịp tim 500 |

| Viện | Kết quả |
|---|---|
| A | 1 người cân nặng 9999. Đó là 33%, nhưng **chỉ 1 người, chưa tới 5** → **nhắc nhở**, vẫn nhận ⚠️ ✅ |
| C | **90% bỏ trống**, vượt mức 30%, và **18 người ≥ 5** ❌ → **TRẢ LẠI** |

**Luật quyết định:** lỗi chỉ đủ để chặn khi **vừa vượt ngưỡng phần trăm, vừa có ít nhất 5 dòng lỗi**
(`BREAKING ⟺ b/n > τ ∧ b ≥ k`). Nhờ vậy viện nhỏ không bị chặn oan chỉ vì một con số sai.
Riêng cột ghi `nullable: false` (ví dụ mã bệnh nhân) thì một ô trống thôi cũng chặn.

#### Kết quả duyệt

| Viện | Kết luận | Ghi vào sổ vi phạm |
|---|---|---|
| A | **NHẬN** | Nhắc nhở: 1 cân nặng vô lý |
| B | **TRẢ LẠI** | Đổi tên mục cân nặng → ảnh hưởng tới bảng AI-ready (sẽ thiếu BMI) |
| C | **TRẢ LẠI** | Thiếu cân nặng 90% |

- **Hồ sơ bị trả lại không làm dừng cả văn phòng.** Viện A vẫn được xử lý tiếp.
- Mỗi vi phạm ghi kèm **bảng AI-ready bị ảnh hưởng**: hệ thống lần theo lineage
  (`cân nặng → weight_kg → bmi`).
- Hồ sơ **bệnh nhân** của một đợt bị trả lại thì hồ sơ **xét nghiệm và sinh hiệu cùng đợt** cũng bị bỏ qua
  (`SKIPPED`), vì không có bệnh nhân hợp lệ để gắn vào.
- Mọi kết luận đều ghi vào **sổ nguồn gốc**: hồ sơ nào, mã niêm phong gì, nhận hay trả, theo hợp đồng phiên bản
  nào.

**Vì sao tách hai lần kiểm, lần 1 trước:** thiếu mục cân nặng thì không thể kiểm "cân nặng có hợp lý không".
Hai loại lỗi cũng có hai cách sửa: lỗi mẫu đơn thường chỉ cần **kỹ sư duyệt đổi tên**, lỗi nội dung thì phải
**bệnh viện gửi lại**.

### 3.6. Bước 5 – Nhập vào sổ chung theo mẫu thống nhất (chuẩn hóa)

Chỉ **hồ sơ được nhận** mới được nhập. Spark đọc lại các hồ sơ đó và **chép theo mẫu chung**:

| Viện A ghi | Sổ chung ghi | Vì sao |
|---|---|---|
| mã_BN 1001 | `patient_id` 1001 | Tên mục thống nhất cho mọi viện |
| tuổi "> 89" | `age` **90** | Đổi chữ thành số |
| Male / Female | `gender` **M / F** | Mã thống nhất |
| cân nặng 9999 | `weight_kg` **(để trống)** | Số vô lý thì xóa **ô đó**, giữ lại **người đó** |
| *(không có)* | `source_hospital` A, `source_batch` A/sáng | Ghi chú **dòng này từ đâu tới** |

**Sổ chung** (`standardized_patients`):
```
patient_id  age  gender  weight_kg  source_hospital  source_batch
1001        65   M       70         A                A/sáng
1002        90   F       55         A                A/sáng
1003        40   M       (trống)    A                A/sáng
```

Viện B và C không có mặt vì hồ sơ bị trả lại. Sinh hiệu và xét nghiệm được làm tương tự (riêng sinh hiệu còn đổi
nhiệt độ °F sang °C và để trống nhịp tim 500).

### 3.7. Bước 6 – Kiểm lần cuối rồi cất sổ

Trước khi cất, văn phòng kiểm thêm:

- **Sổ chung vừa lập** có đúng hợp đồng của tầng standardized không? (Bắt lỗi do chính việc chép sai.)
- **Cách chép có vừa bị sửa không?** Nếu cùng hồ sơ đầu vào mà kết quả lại khác lần trước (ví dụ cân nặng trung
  bình tăng gấp đôi vì code lỡ đổi sang pound) → **không cất**. Nếu đúng lúc đó có hồ sơ mới của vài viện, văn phòng
  chỉ so ngăn của **các viện không gửi gì mới** (ngăn cũ lấy lại từ phiên bản trước): ngăn của họ mà khác thì chắc
  chắn do cách chép → vẫn **không cất**. Chỉ khi mọi viện đều có hồ sơ mới thì mới không phân biệt được, đành ghi
  cảnh báo.

Qua hết thì:

- **Cất sổ** lên MinIO thành bảng Delta. Mỗi lần cất là **một phiên bản mới**; phiên bản cũ vẫn xem lại được.
- Ghi **sổ nguồn gốc**: *"Sổ chung phiên bản 0 được lập từ hồ sơ số 1 (viện A, mã niêm phong `a1b2…`)."*
- Cập nhật **catalog**: sổ chung hiện có bao nhiêu dòng.

### 3.8. Sau đó viện B và C được xử lý thế nào

**Viện B (chỉ đổi tên):** kỹ sư mở dashboard, trang Vi phạm, thấy *"viện B đổi cân_nặng → weight"*. Nội dung
đúng, chỉ khác tên → bấm **Duyệt**. Lần xử lý sau:

1. Bước 2 ghi chú "hiểu `weight` là cân nặng" vào hồ sơ viện B.
2. Spark đổi tên ngay khi đọc, khám lại theo tên mới.
3. Hồ sơ B qua cả hai lần kiểm → **được nhận**.
4. Vi phạm cũ tự chuyển **RESOLVED**. **Viện B không phải gửi lại.**

**Viện C (thiếu dữ liệu thật):** không thể duyệt cho qua. Phải **báo viện C gửi lại**.

### 3.9. Tóm tắt raw → standardized

```
① Nhận hồ sơ, đánh số      danh sách file: viện nào, đợt nào, mục gì, mã niêm phong
② Áp đổi tên đã duyệt      hồ sơ nào dùng tên đã được ký xác nhận → đổi khi đọc
③ Đọc lướt, ghi nhận xét    Spark đếm: bao nhiêu người, ô trống, số vô lý (chưa sửa gì)
④ Duyệt 2 lần               lần 1: đúng mẫu chưa?   lần 2: nội dung ổn không?
                            → NHẬN / TRẢ LẠI, ghi sổ vi phạm và sổ nguồn gốc
⑤ Nhập sổ chung             chỉ hồ sơ được nhận, chép theo mẫu chung, số vô lý → để trống
⑥ Kiểm lần cuối, cất sổ     bảng Delta trên MinIO, ghi "lập từ hồ sơ nào", cập nhật catalog
```

**Ba điều quan trọng nhất:**
1. Hồ sơ hỏng bị trả lại **riêng**, không ảnh hưởng hồ sơ khác.
2. Sổ chung **chỉ có dữ liệu đã duyệt**, cùng một mẫu cho mọi viện.
3. Mọi dòng trong sổ chung đều **biết mình đến từ viện nào, đợt nào**, và chứng minh được nhờ mã niêm phong.

| Câu chuyện | Trong project |
|---|---|
| Hồ sơ của một viện một đợt | **Lô** (batch) ở tầng raw |
| Mã niêm phong | **Checksum** SHA-256 – `file_checksum`, `governance/provenance.py` |
| Sổ nhận | Danh sách `FileGui` – `tim_file_gui`, `pipeline/standardize.py` |
| Ký "weight = cân nặng" | **Duyệt đổi tên cột** – bảng `schema_approvals`, hàm `ap_doi_ten_da_duyet` |
| Phiếu nhận xét | **Hồ sơ dữ liệu** (profile) – `profile_spark`, `governance/profiling.py`; lưu ở `batch_profiles` |
| Bản quy định | **Hợp đồng dữ liệu** `contracts/*.yaml` |
| Kiểm lần 1 / lần 2 | **Gate 1** (schema + hợp đồng) / **Gate 2** (Kahn) – `governance/gates.py` |
| So với lần gửi trước | **Schema registry** – `governance/schema_registry.py` |
| Nhận / trả lại / nhắc nhở | **ACCEPTED / BLOCKED / WARNING** |
| Sổ vi phạm | Bảng `violations` – `governance/violation_engine.py` |
| Sổ nguồn gốc | **Provenance** – bảng `batch_ingestions`, `dataset_versions` |
| Phát hiện cách chép bị lỗi | **Pipeline drift** – `governance/pipeline_drift.py` |
| Sổ chung | Bảng Delta **standardized_patients / labs / vitals** trên MinIO |

---

## 4. Từ standardized lên AI-ready – "văn phòng soạn tài liệu cho nhóm nghiên cứu"

### 4.1. Bối cảnh

Văn phòng đã có **sổ chung sạch**. **Nhóm nghiên cứu AI** đến xin dữ liệu để huấn luyện mô hình dự đoán tử
vong. Văn phòng **không đưa thẳng sổ chung**, vì:

- sổ chung còn **mã bệnh nhân thật** – không được đưa cho người ngoài;
- sổ chung ghi **từng lần đo** (một người có hàng trăm dòng), còn mô hình cần **mỗi người một dòng tóm tắt**.

Văn phòng phải **soạn một bản riêng** – bảng `ai_ready_mortality_24h`.

**Sổ bệnh nhân** (`standardized_patients`):
```
patient_id  age  gender  weight_kg  height_cm  thời_gian_nằm_ICU  tử_vong_trong_viện  từ_viện
1001        65   M       70         170        3 ngày             không               A
1002        90   F       55         160        5 ngày             có                  A
1004        16   M       50         165        2 ngày             không               D   ← trẻ em
1005        50   F       60         158        2 giờ              không               D   ← nằm quá ngắn
```

**Sổ sinh hiệu** (`standardized_vitals`), mỗi lần đo một dòng:
```
patient_id  đo_ở_phút_thứ  nhịp_tim  SpO2  nhiệt_độ
1001        5              88        97    37.0
1001        60             92        96    37.2
1001        600            85        98    36.9
1001        2000           120       90    38.5   ← sau 33 giờ
... (hàng trăm dòng cho mỗi người)
```

**Sổ xét nghiệm** (`standardized_labs`):
```
patient_id  tên_xét_nghiệm  giá_trị  ở_phút_thứ
1001        creatinine      1.1      30
1001        hgb             13.5     45
1001        hemoglobin      13.0     700
```

### 4.2. Bước 1 – Kiểm tra sổ chung có bị sửa lén không

Trước khi soạn, văn phòng **kiểm mã niêm phong của sổ chung**:

> Sổ nguồn gốc ghi: *"Sổ chung phiên bản 3 do văn phòng lập, mã niêm phong `x7y8…`"*.
> Mã niêm phong hiện tại: **`x7y8…`** → **khớp** ✅ → được dùng.

**Trường hợp có chuyện:** ai đó mở sổ chung trên MinIO và **sửa lén** cân nặng của 1001 thành 999. Mã niêm
phong đổi thành `z9z9…`, **không khớp** bản nào văn phòng từng lập → **từ chối soạn**, ghi vi phạm
*"sổ chung không rõ nguồn gốc"*.

**Vì sao cần:** nếu không kiểm, dữ liệu sửa lén đi thẳng vào mô hình AI mà không ai biết.

### 4.3. Bước 2 – Che danh tính

Văn phòng thay mã bệnh nhân thật bằng **mã bí danh**, dùng một **chìa khóa bí mật** chỉ văn phòng giữ:

| Mã thật | Mã bí danh |
|---|---|
| 1001 | `7f3a9c…` |
| 1002 | `b21e04…` |

- **Cùng một người luôn ra cùng một bí danh** → vẫn ghép được sinh hiệu, xét nghiệm của người đó.
- Che **hai loại mã**: mã lượt nằm ICU (`patient_hash`) và mã người (`person_hash`). Mã người giúp nhóm AI biết
  hai lượt nằm ICU là của cùng một người, để không chia một người vào cả tập train lẫn tập test.
- **Không có chìa khóa thì không đoán ngược được.** Mã bệnh nhân chỉ là số nhỏ; nếu che không có khóa, kẻ xấu
  thử lần lượt mọi số là dò ra.
- Cột mã thật **bị xóa hẳn**.

### 4.4. Bước 3 – Chọn đúng người (cohort)

Quy tắc **giống bài báo gốc**:

| Người | Đủ 18 tuổi? | Nằm ICU ≥ 4 giờ? | Có kết quả sống/chết? | Chọn? |
|---|---|---|---|---|
| 1001 | ✅ 65 | ✅ 3 ngày | ✅ | **Có** |
| 1002 | ✅ 90 | ✅ 5 ngày | ✅ | **Có** |
| 1004 | ❌ 16 | | | Không (trẻ em) |
| 1005 | ✅ | ❌ 2 giờ | | Không (không đủ dữ liệu 24 giờ) |

### 4.5. Bước 4 – Tóm tắt 24 giờ đầu: mỗi người một dòng

Mô hình dự đoán **ngay sau 24 giờ đầu nằm ICU**, nên **chỉ được dùng dữ liệu phút 0 đến phút 1440**. Dùng dữ
liệu sau đó là "nhìn trước tương lai".

**Sinh hiệu của 1001:**
```
phút 5:    nhịp tim 88, SpO2 97
phút 60:   nhịp tim 92, SpO2 96
phút 600:  nhịp tim 85, SpO2 98
phút 2000: nhịp tim 120   ← sau 24 giờ → BỎ
```
→ tóm thành: **nhịp tim trung bình 88.3**, **SpO2 thấp nhất 96**, … – tổng **9 con số sinh hiệu**.

**Xét nghiệm của 1001:** `hgb` và `hemoglobin` là **cùng một xét nghiệm** → gộp lại; tóm thành
**10 con số xét nghiệm**.

**Thêm:** **BMI** = 70 / (1.70)² = **24.2**, **GCS** (điểm tỉnh táo), tuổi, giới tính (nam = 1), nguồn dữ liệu.

**Kết quả cần dự đoán:** tử vong trong viện, có = 1, không = 0.

**Bản soạn cho nhóm nghiên cứu:**
```
bí_danh  tuổi  nam  BMI   GCS  nhịp_tim_TB  SpO2_min  ... (23 con số)  tử_vong
7f3a9c…  65    1    24.2  14   88.3         96        ...              0
b21e04…  90    0    21.5  9    105.0        89        ...              1
```

Trước kia nhóm AI phải tự làm việc này qua 5 notebook. Bây giờ văn phòng làm sẵn – đã kiểm định, đã che danh
tính, truy được nguồn gốc.

### 4.6. Bước 5 – Kiểm lần cuối trước khi giao

Sổ chung đã sạch, nhưng **bước 4 là tính toán**, và tính toán có thể sai. Văn phòng kiểm 3 thứ:

**a) Có lộ danh tính không?** Bản soạn còn sót cột mã bệnh nhân thật → **KHÔNG GIAO** ❌.

**b) Các con số có đúng quy định không?** (hai cổng như chặng trước) – BMI âm, hoặc 90% người trống nhịp tim
→ **KHÔNG GIAO** ❌.

**c) So với lần soạn trước, có gì bất thường không?** Có loại lỗi mà quy định **không bắt được**. Ví dụ ai đó
sửa cách tính và **lỡ đảo ngược** sống/chết. Mọi giá trị **vẫn là 0 hoặc 1** – đúng quy định – nhưng **sai hoàn
toàn về nghĩa**. Văn phòng so: *cùng sổ chung như lần trước, chỉ cách tính thay đổi, mà tỷ lệ tử vong nhảy từ
8% lên 92%* → cách tính bị lỗi → **KHÔNG GIAO** ❌.

**d) Cả bản soạn có dùng được cho học máy không?** (gate3) Từng con số đúng quy định chưa chắc cả bản soạn đã
dùng được. Văn phòng xem cả bản:

| Câu hỏi | Ví dụ | Kết quả |
|---|---|---|
| Có viện nào ghi khác đơn vị? | Glucose của viện 146 đợt 3 nhỏ hơn các viện khác 18 lần (mmol/L thay vì mg/dL) | **KHÔNG GIAO** ❌ |
| Tỷ lệ tử vong có hợp lý? | 92% tử vong trong khi tham chiếu là 4–15% → nhãn bị đảo | **KHÔNG GIAO** ❌ |
| Có người bị chép hai lần? | Cùng một bí danh xuất hiện 2 dòng | **KHÔNG GIAO** ❌ |
| Nhãn có mâu thuẫn? | Chết ở ICU nhưng ra viện còn sống (5 lượt) | Giao, **ghi chú** |
| Có người nằm nhiều lượt? | 416 người nằm 1.095 lượt | Giao, **ghi chú**: chia train / test theo `person_hash` |
| Có tổ hợp tuổi + giới quá hiếm? | 89 dòng thuộc nhóm dưới 5 người | Giao, **ghi chú**: nguy cơ nhận ra người |

Qua hết ✅ thì giao, kèm **datasheet** ghi mục đích, định nghĩa nhãn, nguồn, giấy phép và các ghi chú trên.

### 4.7. Bước 6 – Giao và ghi sổ

- Cất bản soạn lên MinIO (bảng Delta `ai_ready_mortality_24h`), mỗi lần soạn là **một phiên bản mới**.
- Ghi **sổ nguồn gốc**: *"Bản soạn phiên bản 2 được làm từ sổ chung phiên bản 3"* – từ đó lần ngược được tới
  **từng hồ sơ của từng viện**.
- Cập nhật **catalog**.

Khi nhóm nghiên cứu lấy dữ liệu:

- văn phòng kiểm **người lấy là ai** – nhà nghiên cứu **chỉ được lấy bản soạn**, không được xem sổ chung hay hồ
  sơ gốc;
- ghi **sổ theo dõi** (audit): ai lấy, lúc nào. Sổ này có chuỗi băm chống sửa: sửa một dòng là bị phát hiện.

```python
from catalog_access import read_table
from pipeline.build_ai_ready import DAC_TRUNG_24H          # 23 đặc trưng

df = read_table("researcher_bob", "ai_ready_mortality_24h")  # kiểm quyền + ghi audit
X, y, nhom = df[DAC_TRUNG_24H], df["mortality"], df["person_hash"].fillna(df["patient_hash"])
# chia train / test theo người (GroupShuffleSplit(groups=nhom)) để một người không nằm ở cả hai tập
```

### 4.8. Tóm tắt standardized → AI-ready

```
① Kiểm sổ chung có bị sửa lén   mã niêm phong phải khớp bản văn phòng đã lập
② Che danh tính                 mã thật → bí danh (có chìa khóa bí mật)
③ Chọn đúng người               ≥ 18 tuổi, nằm ICU ≥ 4 giờ, có kết quả sống/chết
④ Tóm tắt 24 giờ đầu            hàng trăm lần đo → 23 con số mỗi người + kết quả
⑤ Kiểm lần cuối                 lộ danh tính? số liệu đúng quy định? cách tính có bị lỗi?
                                cả bản soạn: sai đơn vị? nhãn đảo? trùng? (gate3) + datasheet
⑥ Giao + ghi sổ                 cất bản soạn, ghi "làm từ sổ chung nào", kiểm người lấy
```

| Câu chuyện | Trong project |
|---|---|
| Kiểm mã niêm phong sổ chung | **Kiểm tra nguồn gốc đầu vào** – `verify_input`, vi phạm `PROVENANCE_UNVERIFIED` |
| Che danh tính bằng chìa khóa | **Giả danh hóa HMAC-SHA256** → cột `patient_hash`, `person_hash` – `governance/privacy.py` |
| Chọn đúng người | **Cohort** |
| Tóm tắt 24 giờ đầu | **Feature engineering**, cửa sổ 0–1440 phút – `pipeline/build_ai_ready.py` |
| Kiểm lộ danh tính | Luật **quyền riêng tư** trong gate 1; **k-anonymity** trong gate3 |
| Kiểm cả bản soạn | **gate3** – `governance/readiness.py`, báo cáo + datasheet ở `readiness_reports` |
| Phát hiện cách tính bị lỗi | **Pipeline drift**, vi phạm `PIPELINE_OUTPUT_DRIFT` |
| Bản soạn | Bảng Delta **ai_ready_mortality_24h** trên MinIO |
| Kiểm người lấy, sổ theo dõi | **RBAC** (`catalog_access/policies.yaml`) + **audit log** (`catalog_access/audit.py`) |

---

## 5. So sánh hai chặng

| | raw → standardized | standardized → AI-ready |
|---|---|---|
| Giống như | **Nhận hồ sơ** từ các viện | **Soạn tài liệu** cho nhóm nghiên cứu |
| Câu hỏi chính | Dữ liệu viện gửi **có dùng được không?** | Đưa cho AI ở dạng **an toàn, đáng tin** chưa? |
| Kiểm theo | **Từng hồ sơ** (mỗi viện, mỗi đợt): gate1, gate2 | **Cả bản soạn**: gate1, gate2, gate3 |
| Việc chính | Lọc hồ sơ hỏng, chép theo **mẫu chung** | Che danh tính, chọn người, **tóm tắt thành con số** |
| Bảo vệ riêng | Phát hiện đổi tên / xóa cột theo từng viện | Kiểm nguồn gốc đầu vào, ẩn danh, luật quyền riêng tư |
| Kết quả | **Mỗi lần đo một dòng**, còn mã thật | **Mỗi lượt nằm ICU một dòng**, chỉ có bí danh, kèm datasheet |
| Ai được xem | Kỹ sư dữ liệu | **Nhà nghiên cứu** |

---

## 6. Khi đợt sau tới thì khác gì

Mỗi lần chạy, pipeline đi **lại đủ quy trình**, nhưng tận dụng kết quả cũ:

| Bước | Lần đầu | Các đợt sau |
|---|---|---|
| Catalog | Tạo mới | **Cập nhật** số dòng; viện mới thì tạo |
| Kiểm kê | Quét toàn bộ raw | Vẫn quét toàn bộ (để phát hiện file cũ bị sửa); file **đã nhận** mà nay khác mã niêm phong → cảnh báo `RAW_BATCH_MODIFIED` rồi khám lại như hồ sơ mới |
| Khám (Spark) | Mọi file | **Chỉ file mới hoặc bị sửa** (mã niêm phong khác) |
| So với lần gửi trước | Chưa có gì để so – ghi phiên bản 1 | **Phát hiện đổi tên / xóa / đổi kiểu** |
| Đổi tên đã duyệt | Không có | **Tự áp khi đọc** |
| Sổ chung | Phiên bản 0, chia ngăn theo viện | **Chỉ chép lại ngăn của viện có thay đổi** (hồ sơ mới, bị sửa, bị trả lại, đổi tên vừa duyệt); các ngăn khác giữ nguyên. Đổi cách tính hoặc đổi hợp đồng → chép lại toàn bộ. Không viện nào đổi → giữ nguyên |
| Bản soạn (AI-ready) | Phiên bản 0 | **Lập lại toàn bộ** từ sổ chung (cần cả bộ để kiểm gate3); phiên bản cũ vẫn xem được |
| Phát hiện cách tính bị lỗi | Không có gì để so | So nếu code thay đổi |
| Vi phạm cũ | Không có | **Tự RESOLVED** (đã qua cổng) hoặc **SUPERSEDED** (vẫn lỗi) |
| Cảnh báo đã chấp nhận rủi ro | Không có | Gặp lại đúng vấn đề đó → **tự đóng** (ACKNOWLEDGED), không làm phiền nữa |

Lưu ý:

- **Schema của hồ sơ bị trả lại không trở thành chuẩn.** Viện B bị trả lại ở đợt 2 vì đổi tên; đến đợt 3 hệ
  thống vẫn so với mẫu của đợt 1, nên lỗi không được "hợp thức hóa" chỉ vì lặp lại.
- **Khám** tăng dần theo từng file, **chép sổ chung** tăng dần theo từng viện: bảng standardized chia phân vùng theo
  `source_hospital`, kết quả của một viện chỉ phụ thuộc hồ sơ của chính viện đó, nên chỉ ngăn của viện có thay đổi
  được đọc lại từ raw và ghi đè (Delta `replaceWhere`). Kết quả giống hệt chép lại toàn bộ (có kiểm thử so sánh).
- **Bản soạn** vẫn lập lại toàn bộ, nhưng đọc từ sổ chung (Parquet) chứ không đọc lại CSV, nên rẻ.

---

## 7. Ai làm gì

| Ai | Làm gì |
|---|---|
| Kỹ sư dữ liệu | Viết `contracts/*.yaml`, `sources/*.yaml` một lần. Duyệt đổi tên cột và chấp nhận rủi ro cho cảnh báo trên dashboard (trang Sự cố). Duyệt khi cố ý đổi code (`python -m governance.pipeline_drift --duyet ...`) |
| Pipeline | Mọi thứ còn lại, tự động trong mỗi lần chạy |
| Người vận hành | Bật lịch chạy một lần (`python -m pipeline.lich_chay`, dịch vụ `scheduler` của Docker, cron hoặc DAG Airflow); pipeline tự chạy khi có file mới, code đổi hoặc vừa duyệt đổi tên. Chạy tay: `python -m pipeline.run_pipeline` |
| Nhà nghiên cứu | Đọc bảng AI-ready qua `read_table`, đọc datasheet trên dashboard (trang Dữ liệu AI-ready) trước khi dùng |

---

## 8. Năm ý cần nhớ

1. **Nền tảng bắt đầu từ raw.** Phần tách viện chỉ là giả lập bệnh viện gửi dữ liệu.
2. **Spark làm cả hai chặng xử lý.** MinIO chứa cả ba tầng: raw là CSV, standardized và AI-ready là Delta Lake.
3. **Chặn theo từng hồ sơ:** một viện gửi hỏng không làm dừng cả hệ thống.
4. **Kiểm bốn lớp:** hợp đồng (giá trị sai luật), so với lần gửi trước (thay đổi cột), so lần chạy trước khi code
   đổi (giá trị sai nghĩa), và cả bộ dữ liệu trước khi lên AI-ready (danh tính, nhãn, sai đơn vị – gate3).
5. **Truy được tận gốc:** mỗi dòng AI-ready → phiên bản sổ chung → từng hồ sơ raw → viện và mã niêm phong.
