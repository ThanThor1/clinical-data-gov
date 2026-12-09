# Giải thích pipeline – từ nguồn dữ liệu đến các bảng AI-ready tổng quát

Tài liệu này mô tả luồng dữ liệu, các cổng quản trị, cấu trúc dữ liệu qua từng tầng, thành phần code và công nghệ
được dùng. Phần tạo `ai_ready` hiện **không định nghĩa một bài toán AI cụ thể**: người dùng tự chọn cohort, cửa sổ thời
gian, đặc trưng và nhãn từ các bảng tổng quát.

---

## 0. Dự án này làm gì

### 0.1. Mục đích

Dự án xây pipeline quản trị dữ liệu ICU từ nhiều hệ thống nguồn: tiếp nhận file, kiểm tra theo hợp đồng, chuẩn hóa,
giả danh hóa, kiểm tra mức sẵn sàng của toàn bộ dữ liệu, rồi xuất các bảng AI-ready có thể tái sử dụng cho nhiều bài
toán. Pipeline không huấn luyện mô hình và tầng AI-ready hiện không áp đặt cohort, cửa sổ thời gian hay bộ đặc trưng
cho một bài toán dự đoán cụ thể.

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

#### Xử lý: các chặng chính

| Việc | Làm gì | Ví dụ |
|---|---|---|
| **Kiểm tra từng lô raw** | Gate1 kiểm cấu trúc; gate2 kiểm chất lượng giá trị theo hợp đồng; lô lỗi nặng bị chặn riêng | Thiếu cột bắt buộc hoặc lỗi giá trị vượt ngưỡng → `BLOCKED` |
| **Chuẩn hóa** | Đưa dữ liệu được nhận về schema chung; làm sạch giá trị ngoài khoảng và ghi thêm nguồn gốc | `patientunitstayid` → `patient_id`; nhiệt độ °F → °C |
| **Tạo AI-ready tổng quát** | Giả danh mã lượt/người; giữ thông tin từng lượt và các sự kiện sinh hiệu/xét nghiệm, không gom thành feature vector theo bài toán | `ai_ready_vitals` giữ mỗi lần đo cùng thời điểm đo |
| **Kiểm định mức bộ dữ liệu (gate3)** | Kiểm tra quyền riêng tư và các rủi ro toàn bảng như sai phân phối, nhãn tham chiếu bất thường, trùng lượt | Một lô glucose lệch phân phối mạnh có thể bị chặn dù từng giá trị hợp lệ |
| **Ghi nguồn gốc và kiểm soát truy cập** | Ghi phiên bản, lineage, catalog, báo cáo/datasheet; quyền đọc/ghi được kiểm tra và audit | Từ bảng AI-ready lần ngược được tới bảng chuẩn hóa và lô raw |

#### Đầu ra: được gì, đảm bảo gì

**Kết quả hiện hành:** ba bảng tổng quát `ai_ready_encounters`, `ai_ready_vitals` và `ai_ready_labs`, cùng bảng mẫu
cũ `ai_ready_icu_mortality`. Các bảng mới không phải bộ đặc trưng của một bài toán: người dùng ghép bảng theo
`patient_hash`, tự lọc cohort/thời gian, tự tổng hợp đặc trưng và tự xác định nhãn phù hợp. Mỗi bảng được kiểm định,
đăng ký catalog, ghi phiên bản/lineage và có báo cáo gate3/datasheet trong metadata.

**Pipeline đảm bảo:**

| Đảm bảo | Nhờ đâu |
|---|---|
| Lô dữ liệu vi phạm nặng hợp đồng **không được chuẩn hóa**; các lô khác vẫn được xử lý | Gate1/gate2 chạy riêng theo lô; lô patient bị chặn làm các bảng cùng đợt `SKIPPED` |
| Mọi viện, mọi nguồn có **cùng tên cột, kiểu, đơn vị, mã**; cân nặng, chiều cao, sinh hiệu, GCS ngoài khoảng hợp lý bị để trống | Chuẩn hóa theo hợp đồng `standardized_*` và kiểm tra lại bảng sau chuẩn hóa |
| Đổi tên / xóa / đổi kiểu cột được **phát hiện và ghi lại**, kèm đường ảnh hưởng | Schema registry so với lần gửi trước; lineage giúp truy vấn bảng/cột liên quan |
| Các bảng AI-ready không chứa mã lượt/người thật; các mã nối đã được giả danh hóa | HMAC-SHA256 (`patient_hash`, `person_hash`) và gate3 kiểm tra quyền riêng tư |
| Rủi ro toàn bảng được báo cáo; gate3 không biến dữ liệu thành “đúng cho mọi bài toán” | Gate3 kiểm tra theo grain/hợp đồng; người dùng vẫn phải đánh giá suitability, chọn nhãn/cohort và xử lý sai lệch định nghĩa giữa nguồn |
| Mỗi phiên bản bảng AI-ready **truy ngược được** về từng file nguồn (viện, đợt, checksum) | Provenance ghi từng lô và từng phiên bản bảng |
| Bảng bị sửa ngoài pipeline thì **không được dùng** để tạo AI-ready | Kiểm checksum đầu vào với các phiên bản pipeline đã ghi |
| Code pipeline đổi mà cùng đầu vào cho đầu ra lệch → **bị chặn** (có hồ sơ mới cùng lúc thì so trên các viện không đổi) | So hồ sơ đầu ra với phiên bản trước (pipeline drift) |
| Mọi lần đọc / ghi **đều được kiểm quyền và ghi log**; sửa, xóa hay chèn dòng log **bị phát hiện** | RBAC thực thi trong `read_table`; log có chuỗi băm HMAC |

**Không đảm bảo** (giới hạn đã biết):

- Giá trị **sai nhưng vẫn hợp lý** do bệnh viện ghi nhầm (cân nặng thật 70 ghi thành 75) – không có gì để so.
- Ở **lần gửi đầu tiên** của một bảng, chưa có lịch sử nên chưa phát hiện được đổi tên cột, chỉ bắt được thiếu cột
  bắt buộc.
- Lỗi vài dòng (dưới 5 dòng) chỉ bị cảnh báo, không bị chặn; các giá trị vô lý đó được để trống khi chuẩn hóa.
- Một số phát hiện gate3 là `WARNING`, không chặn bảng (ví dụ cùng người có nhiều lượt hoặc nhóm quasi-identifier hiếm).
  Người dùng cần cân nhắc khi chia train/test; Challenge 2012 không có mã người nên `person_hash` trống ở nguồn đó.
- Ngưỡng của gate3 (lệch 3 lần, khoảng tỷ lệ nhãn) là quy tắc kinh nghiệm, đã kiểm trên dữ liệu thật để không chặn oan.

### 0.3. Đầu vào và đầu ra cụ thể

Số dòng bên dưới là ảnh chụp lịch sử của bộ dữ liệu demo (25/11/2026), không phải cam kết số dòng ở mọi lần chạy.
Các bảng AI-ready được mô tả theo schema/hợp đồng trong code hiện hành, không theo thống kê của ảnh chụp cũ.

#### Đầu vào

**Nguồn 1 – eICU-CRD Demo 2.0.1** (`../../data/01_landing`), 186 bệnh viện:

| File | Số dòng | Mỗi dòng là | Cột chính được dùng |
|---|---|---|---|
| `patient.csv` | 2.520 | Một lượt nằm ICU | `patientunitstayid`, `age`, `gender`, `admissionweight`, `admissionheight`, `unitdischargeoffset`, `unitdischargestatus`, `hospitaldischargestatus`, `hospitalid` (file có 29 cột) |
| `lab.csv` | 434.660 | Một kết quả xét nghiệm | `patientunitstayid`, `labname`, `labresult`, `labresultoffset` |
| `vitalPeriodic.csv` | 1.634.960 | Một lần đo sinh hiệu (5 phút / lần) | `patientunitstayid`, `observationoffset`, `heartrate`, `systemicmean`, `sao2`, `respiration`, `temperature` |
| `apacheApsVar.csv` | 2.205 | Điểm APACHE của một lượt nằm ICU | `patientunitstayid`, `eyes`, `motor`, `verbal` (3 thành phần của điểm GCS) |

**Nguồn 2 – PhysioNet Challenge 2012, set A** (`../../data/01_landing/challenge2012`):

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

`s3://lakehouse/raw/` (hoặc `../../data/raw` khi chạy không có MinIO) có thư mục theo mẫu
`hospital_<mã>/<thời_điểm>/<tên_bảng>.csv`. Bản demo chia các lượt ICU của 186 viện eICU và `hospital_c2012` thành
ba batch giả lập; số file/bảng catalog thực tế phụ thuộc nguồn và bảng tùy chọn có mặt. CSV eICU được giữ nội dung
trong khi chia; dữ liệu Challenge 2012 đã được adapter chuyển từ EAV sang schema raw trước bước chia batch.

#### Sau khi chuẩn hóa (tầng standardized, bảng Delta Lake)

Ở lần chạy này, **2.238 lô được nhận, 6 lô bị chặn** (các lô bị gây lỗi giả lập trong kịch bản demo).

| Bảng | Số dòng | Mỗi dòng là | Cột |
|---|---|---|---|
| `standardized_patients` | 6.520 (2.520 eICU + 4.000 Challenge 2012) | Một lượt nằm ICU | `patient_id`, `person_id`, `age`, `gender`, `weight_kg`, `height_cm`, `icu_los_min`, `unitdischargestatus`, `hospitaldischargestatus`, `heartrate_mean`, `gcs`, `source_hospital`, `source_batch` |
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
- chọn các trường cần cho hợp đồng chuẩn, gồm mã người nội bộ để gate3 có thể phát hiện nhiều lượt cùng một người;
- thêm `source_hospital`, `source_batch`: dòng này đến từ viện nào, đợt nào.

#### Đầu ra tầng AI-ready (bảng Delta Lake)

Ba bảng chính hiện hành là các bảng **tổng quát, không đặc trưng hóa cho một bài toán cụ thể**. Số dòng thay đổi theo
các lô được nhận ở mỗi lần chạy; grain và tập cột được xác định trong `../../contracts/ai_ready_encounters.yaml`,
`contracts/ai_ready_vitals.yaml` và `contracts/ai_ready_labs.yaml`. Hợp đồng `ai_ready_mortality_24h.yaml` còn trong repo
như tài liệu cũ nhưng `pipeline/build_ai_ready.py` không còn tạo bảng `ai_ready_mortality_24h`.

| Bảng | Grain (mỗi dòng) | Cột chính / ý nghĩa |
|---|---|---|
| `ai_ready_encounters` | Một lượt nằm ICU | `patient_hash`, `person_hash`, `source_system`, `age`, `gender`, `weight_kg`, `height_cm`, `bmi`, `gcs`, `icu_los_min`, `unitdischargestatus`, `hospitaldischargestatus`. Không lọc tuổi, thời gian nằm hay nhãn thiếu. BMI là trường suy ra sẵn; hai trạng thái ra ICU/ra viện được giữ làm dữ liệu tham chiếu, không biến thành nhãn bắt buộc cho mọi bài toán. |
| `ai_ready_vitals` | Một lần đo sinh hiệu | `patient_hash`, `observation_offset`, `heartrate`, `systemicmean`, `sao2`, `respiration`, `temperature`. Giữ mốc phút và từng sự kiện; không chọn cửa sổ 24 giờ, không tính mean/min/max theo lượt. |
| `ai_ready_labs` | Một kết quả xét nghiệm | `patient_hash`, `lab_offset`, `lab_name`, `lab_value`. Giữ mốc phút, tên xét nghiệm và từng kết quả; không gom tên tương đương hoặc tổng hợp theo lượt. |

Trong cả ba bảng mới, `patient_hash` là khóa giả danh của **lượt nằm ICU**, dùng để nối encounter với các sự kiện
vitals/labs. `person_hash` (chỉ có ở encounters) là mã người giả danh; thiếu mã người ở nguồn thì để trống. Người dùng
AI tự quyết định cohort, cắt cửa sổ (ví dụ 24/48 giờ), cách gom sự kiện thành đặc trưng và định nghĩa nhãn. Khi chia
train/test, cần xét các lượt trùng người qua `person_hash` nếu nguồn có mã này.

**`ai_ready_icu_mortality`** là bảng mẫu cũ được giữ lại: một dòng cho mỗi lượt, gồm `patient_hash`, `person_hash`,
`age`, `gender`, `weight_kg`, `heartrate_mean`, `creatinine_max`, `glucose_mean` và `icu_mortality`. Đây là ví dụ
đặc thù về tử vong lúc ra ICU, không thay thế ba bảng tổng quát và không phải định nghĩa chung về cách trích đặc trưng.

#### Đầu ra phụ (metadata, trong metadata DB của nền tảng quản trị)

Metadata nằm ở PostgreSQL (`metadata-db`, docker-compose) hoặc SQLite `../../metadata.db` khi chạy một máy, và **chỉ
governance-api đọc / ghi**. Pipeline báo số liệu lên API; dashboard đọc qua API.

| Bảng | Chứa gì |
|---|---|
| `datasets` | Catalog các bảng raw theo nguồn/bệnh viện, ba bảng standardized và các bảng AI-ready được tạo; số lượng phụ thuộc dữ liệu nguồn |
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
| **Raw** | CSV theo từng nguồn/bệnh viện/đợt. Với nguồn eICU, dữ liệu được chia từ bộ gộp; với nguồn khác schema như Challenge 2012, adapter chuẩn hóa định dạng trước khi ghi raw. Tầng này là đầu vào theo hợp đồng raw của pipeline, không nhất thiết là byte-for-byte bản tải nguồn ban đầu. | Kỹ sư dữ liệu |
| **Standardized** | Dữ liệu các đợt đã qua gate và chuẩn hóa, gộp mọi viện theo schema chung: `patients` một dòng/lượt, `vitals` một dòng/lần đo, `labs` một dòng/kết quả. Còn mã nội bộ `patient_id`/`person_id`. | Kỹ sư dữ liệu, chuyên viên phân tích (bị ẩn cột mã bệnh nhân) |
| **AI-ready** | Bảng tổng quát đã giả danh: encounters một dòng/lượt; vitals và labs mỗi dòng/một sự kiện, nối bằng `patient_hash` | Người dùng AI theo quyền được cấp |

Luồng xử lý:

```
Bệnh viện gửi file CSV
        │
        ▼
RAW            lưu CSV theo viện/đợt, đăng ký catalog và provenance
        │      Spark: kiểm tra từng đợt (2 cổng) → đợt lỗi bị chặn
        │             chuẩn hóa các đợt đạt
        ▼
STANDARDIZED   bảng Delta chung, schema chuẩn, có mã lượt thật và lineage nguồn
        │      Spark: xác minh provenance → tạo encounters/vitals/labs tổng quát
        │             giả danh mã → pipeline drift + gate3 riêng mỗi bảng
        ▼
AI-READY       encounters + chuỗi sự kiện vitals + chuỗi sự kiện labs
        │       người dùng AI tự chọn task, cohort, cửa sổ, features và labels
        ▼
Phân tích / mô hình theo mục tiêu của người dùng

Mọi bước đều báo lên governance-api, nền tảng ghi vào metadata DB: catalog, lineage, provenance, vi phạm, audit log.
```

### 0.5. Công nghệ dùng

| Công nghệ | Dùng để làm gì trong dự án |
|---|---|
| **Apache Spark** | Xử lý phân tán ở raw → standardized và standardized → AI-ready: profile, kiểm soát schema/biến đổi, nối và giả danh hóa; tầng AI-ready không tính bộ đặc trưng của một task. Chạy local (`local[*]`) hoặc Spark standalone |
| **MinIO** | Kho lưu trữ đối tượng tương thích S3, chứa cả 3 tầng trong bucket `lakehouse` |
| **Delta Lake** | Định dạng bảng của tầng standardized và AI-ready. Ghi có giao dịch (lỗi giữa chừng không để lại bảng hỏng) và lưu các phiên bản cũ |
| **FastAPI** (`governance-api`) | Cửa duy nhất vào nền tảng quản trị: cổng kiểm tra, lineage, provenance, vi phạm, phân quyền, audit, cấu hình |
| **PostgreSQL** (`metadata-db`) | Lưu metadata: catalog, lịch sử schema, lineage, provenance, vi phạm, audit log, cấu hình có phiên bản (SQLite khi chạy một máy) |
| **OpenLineage** | Spark tự sinh lineage mức cột, gửi http tới governance-api |
| **YAML** | Bản nạp lần đầu của hợp đồng (`../../contracts`), sổ nguồn (`sources/`), phân quyền (`policies.yaml`) |
| **Streamlit** | Dashboard quản trị có đăng nhập (client của governance-api) |
| **Docker Compose** | Chạy MinIO, PostgreSQL, governance-api, cụm Spark, pipeline và dashboard |

### 0.6. Sơ đồ kỹ thuật

Sơ đồ dưới đây là cùng luồng ở mục 0.4, nhưng ghi bằng tên thật trong project:

```
 CHUẨN BỊ / GIẢ LẬP NGUỒN (pandas; ngoài Spark)
 data/01_landing ─▶ split_hospitals + source_adapters ─▶ data/02_staging/hospital_<mã>/
                              │                                  │
                              │ one-shot: ingest_raw / split_snapshots (xóa raw hospital_* cũ)
                              └─ continuous: simulator, token riêng, batch nhỏ + lỗi/retry ─┘
═══════════════════════════════════════════════════════▼══════════════════════════════
 NỀN TẢNG DỮ LIỆU                                      MinIO s3://lakehouse / local lake

 RAW            raw/hospital_<mã>/<đợt>/{patient, lab, vitalPeriodic, apacheApsVar}.csv
                + đăng ký catalog
      │  Spark: profile → gate1 (schema) + gate2 (giá trị) theo batch
      ▼
 STANDARDIZED   standardized/{patients, labs, vitals}                 (bảng Delta Lake)
      │  Spark: xác minh provenance → HMAC → drift + gate3 theo grain
      ▼
 AI-READY       ai_ready/{ai_ready_encounters, ai_ready_vitals, ai_ready_labs,
                         ai_ready_icu_mortality}                             (bảng Delta Lake)
      │
      ▼
 Người dùng AI đọc theo quyền → tự chọn task, cohort, cửa sổ thời gian, features, labels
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

| Nguồn | Nội dung / giấy phép / thời kỳ | Tệp landing |
|---|---|---|
| [eICU-CRD Demo 2.0.1](https://physionet.org/content/eicu-crd-demo/2.0.1/) (PhysioNet) | Dữ liệu demo bảng rộng của 186 bệnh viện; ODbL 1.0; lượt nhập viện giai đoạn 2014–2015 | `patient.csv`, `lab.csv`, `vitalPeriodic.csv`; `apacheApsVar.csv` không bắt buộc trong `../../data/01_landing` |
| [PhysioNet/CinC Challenge 2012, set A](https://physionet.org/content/challenge-2012/1.0.0/) | 4.000 lượt ICU, dạng dài `Time,Parameter,Value`, giới tính 0/1, thiếu = -1, giờ dạng hh:mm; ODC-By 1.0; giai đoạn 2001–2008 theo khai báo nguồn | `set-a.tar.gz`, `Outcomes-a.txt` trong `../../data/01_landing/challenge2012` |

Challenge 2012 có mặt để chứng minh nền tảng xử lý được **nguồn không đồng nhất**.

### 1.2. Phần giả lập – không thuộc nền tảng

Bộ eICU landing là **các file gộp của 186 viện**. Để tạo kịch bản đa viện, repo có hai cách giả lập khác nhau:

1. **Nạp demo một lần:** `split_hospitals.py` cắt eICU theo `hospitalid` vào `data/02_staging/hospital_<mã>/`; `source_adapters.py` chuyển Challenge 2012 từ EAV thành các CSV theo schema raw, theo `../../sources/challenge2012.yaml`; `ingest_raw.py` gọi `split_snapshots.py`, chia ID lượt ICU của mỗi viện thành tối đa ba batch ở mốc 08:00, 14:00, 20:00 và ghi qua `lake/` vào local raw hoặc S3/MinIO.
2. **Giả lập gửi liên tục:** `../../simulator` đọc cùng staging nhưng mỗi nhịp gửi vài bệnh viện và một nhóm lượt ICU mới; mặc định 3 phút/nhịp, 3 viện/nhịp, 5–15 lượt/viện, 15% xác suất batch lỗi. Với xác suất mặc định 80%, batch lỗi được gửi lại đúng sau 1–3 nhịp. Trạng thái mô phỏng được lưu để khởi động lại và tiếp tục.

Hai bước chia/chuyển ở đầu là **chuẩn bị dữ liệu demo**, không phải Spark và không mô phỏng việc bệnh viện thu thập
bệnh án. Nguồn thật cần được cấp phép/tải từ PhysioNet và đặt ở landing; pipeline nhận dữ liệu bắt đầu khi các file
raw được ghi vào lake. Trong mô hình liên tục, `../../simulator` chỉ ghi file raw, không chạy Spark hay chuẩn hóa.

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

- **Đường dẫn** biểu diễn nguồn/batch/loại bảng; local lake dùng `../../data/raw`, cấu hình MinIO dùng `s3://lakehouse/raw/`.
- Trong simulator, mỗi bệnh viện dùng token `benh_vien_<mã>` và thông tin ghi S3 giới hạn ở tiền tố raw; API kiểm tra quyền, catalog và audit khi nhận batch. Đây là mô hình demo có credential riêng, không phải chỉ một tài khoản chung.
- `split_snapshots.py` tạo ba mốc giả lập cách nhau sáu giờ; `../../simulator` tạo thời gian gửi thực tế, tăng dần theo từng viện. Không nhầm timestamp demo với thời điểm bệnh án thật.
- Gói eICU được chia giữ dữ liệu CSV; Challenge 2012 được chuyển schema trong staging trước, vì vậy raw của nguồn này không phải bản byte-for-byte của `set-a.tar.gz`.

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
| `contracts/*.yaml` | **Hợp đồng dữ liệu**: schema, kiểu, ngưỡng null/range, cột nhạy cảm, semantics và readiness; áp dụng theo `applies_to` | Một hợp đồng cho từng bảng raw/standardized/AI-ready, có cả hợp đồng cũ còn trong repo | Khi đổi quy tắc chất lượng (tăng `version`) |
| `sources/*.yaml` | **Sổ đăng ký nguồn**: định dạng gốc, giấy phép, viện thuộc nguồn, mappings và semantics | Một file cho mỗi hệ thống nguồn | Khi kết nối thêm một hệ thống nguồn mới |

Viện mới **cùng hệ thống** (eICU) gửi dữ liệu thì không ai phải viết gì: pipeline tự đăng ký và tự áp hợp đồng.

### 2.4. Vì sao phải đăng ký

Catalog **được dùng thật**, không chỉ để xem:

- **Ẩn cột nhạy cảm:** khi đọc bảng, hệ thống lấy `sensitive_columns` từ catalog để ẩn với người không đủ quyền.
- **Phân quyền:** xác định bảng thuộc tầng nào để biết vai trò nào được đọc.
- **Tìm dữ liệu:** `read_table("researcher_bob", "ai_ready_encounters")` tra `file_path` để biết bảng nằm đâu.
- **Trách nhiệm:** `owner` cho biết ai phải xử lý khi có vi phạm.

Mỗi lần chạy, pipeline **đăng ký lại** (upsert): lần đầu thì thêm, các lần sau cập nhật số dòng và thời gian.

| Đối chiếu | Trong project |
|---|---|
| Bảng catalog | Bảng `datasets` trong metadata DB (qua governance-api) |
| Hàm đăng ký | `register_dataset` – `../../catalog_access/catalog.py` |
| Đăng ký bảng raw | `register_raw_tables` – `../../pipeline/ingest_raw.py` |
| Lấy thông tin từ hợp đồng | `catalog_metadata` – `../../governance/contracts.py` |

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
| Mã niêm phong | **Checksum** SHA-256 – `file_checksum`, `../../governance/provenance.py` |
| Sổ nhận | Danh sách `FileGui` – `tim_file_gui`, `../../pipeline/standardize.py` |
| Ký "weight = cân nặng" | **Duyệt đổi tên cột** – bảng `schema_approvals`, hàm `ap_doi_ten_da_duyet` |
| Phiếu nhận xét | **Hồ sơ dữ liệu** (profile) – `profile_spark`, `../../governance/profiling.py`; lưu ở `batch_profiles` |
| Bản quy định | **Hợp đồng dữ liệu** `contracts/*.yaml` |
| Kiểm lần 1 / lần 2 | **Gate 1** (schema + hợp đồng) / **Gate 2** (Kahn) – `../../governance/gates.py` |
| So với lần gửi trước | **Schema registry** – `../../governance/schema_registry.py` |
| Nhận / trả lại / nhắc nhở | **ACCEPTED / BLOCKED / WARNING** |
| Sổ vi phạm | Bảng `violations` – `../../governance/violation_engine.py` |
| Sổ nguồn gốc | **Provenance** – bảng `batch_ingestions`, `dataset_versions` |
| Phát hiện cách chép bị lỗi | **Pipeline drift** – `../../governance/pipeline_drift.py` |
| Sổ chung | Bảng Delta **standardized_patients / labs / vitals** trên MinIO |

---

## 4. Từ standardized lên AI-ready – giữ dữ liệu tổng quát, không chọn task

### 4.1. Ranh giới trách nhiệm

`standardized_*` là dữ liệu đã chuẩn hóa nhưng còn `patient_id`/`person_id` thật. `build_ai_ready.py` tạo các bảng
được phép dùng ở tầng AI-ready bằng cách xác minh nguồn gốc, giả danh hóa, tính một số trường tổng quát, kiểm tra
readiness và ghi Delta. Code này **không** lọc theo tuổi hay thời gian nằm ICU, không chọn 24/48 giờ, không gộp
vitals/labs thành một vector và không tuyên bố một cột outcome là nhãn chung cho mọi mô hình.

### 4.2. Xác minh đầu vào và giả danh hóa

Trước khi đọc mỗi bảng standardized, `_doc_dau_vao()` gọi `verify_input`: phiên bản Delta hiện tại phải khớp với
phiên bản đã được pipeline ghi và có provenance đầu vào. Bảng bị sửa/ghi ngoài luồng hoặc không truy được phiên bản
được xác nhận thì không được dùng để dựng AI-ready. `standardized_patients` là đầu vào bắt buộc; `standardized_vitals`
và `standardized_labs` có thể chưa tồn tại. Các bảng sự kiện được lọc bằng `left_semi` để chỉ giữ patient có trong
`standardized_patients`, tránh sự kiện mồ côi.

`patient_id` được chuyển thành `patient_hash` bằng HMAC-SHA256 trong Spark; `person_id` (nếu nguồn có) được chuyển
thành `person_hash`. Mã giả danh vẫn cho phép nối các bảng và nhận ra nhiều lượt ICU thuộc cùng người khi có
`person_hash`; nó không phải là mã định danh gốc. Nguồn không có mã người, như Challenge 2012, để `person_hash` trống.

### 4.3. Cấu trúc và ý nghĩa từng bảng

**`ai_ready_encounters` – một dòng cho mỗi lượt nằm ICU.** Pipeline giữ cả người lớn/trẻ em, lượt nằm ngắn/dài và
lượt thiếu trạng thái ra viện; người dùng tự xác định cohort và cách xử lý nhãn thiếu. Các trường gồm:

| Cột | Ý nghĩa / cách tạo |
|---|---|
| `patient_hash` | Mã giả danh của lượt ICU, bắt buộc và dùng để nối hai bảng sự kiện |
| `person_hash` | Mã giả danh của người; nullable nếu nguồn không cung cấp mã người |
| `source_system` | Tên nguồn lấy từ `sources/*.yaml`, ví dụ `eicu_demo` hoặc `challenge2012` |
| `age`, `gender` | Tuổi và giới chuẩn hóa ở tầng standardized |
| `weight_kg`, `height_cm` | Cân nặng và chiều cao đã chuẩn hóa; có thể null nếu thiếu/không hợp lý |
| `bmi` | Trường tổng quát tính bằng cân nặng (kg) / chiều cao (m)²; chỉ tính khi cân nặng 20–300 kg và BMI 10–80 theo `feature_rules`/hợp đồng, ngược lại để trống |
| `gcs` | Điểm Glasgow từ thành phần APACHE eICU hoặc GCS thấp nhất 24 giờ đầu của Challenge 2012; cách định nghĩa khác giữa nguồn |
| `icu_los_min` | Thời gian nằm ICU theo phút, null nếu nguồn không cung cấp |
| `unitdischargestatus` | Trạng thái khi ra ICU theo nguồn; ở Challenge 2012 cấu hình nguồn ánh xạ thành tử vong trong bệnh viện nên có cảnh báo lệch ngữ nghĩa |
| `hospitaldischargestatus` | Trạng thái khi ra viện nếu nguồn có; null không đồng nghĩa với sống |

Hợp đồng `../../contracts/ai_ready_encounters.yaml` dùng `hospitaldischargestatus` như nhãn **tham chiếu để phát hiện
vấn đề chất lượng** và tạo datasheet; nó không bắt người dùng phải dùng trường này làm target của bài toán.

**`ai_ready_vitals` – một dòng cho mỗi lần đo sinh hiệu.** Giữ `patient_hash`, `observation_offset` (phút kể từ lúc
vào ICU), `heartrate`, `systemicmean`, `sao2`, `respiration`, `temperature`. Không gộp theo lượt và không cắt mốc
thời gian; các giá trị đã qua bước làm sạch ở standardized. `sao2` có thể là SpO2 đo qua da ở eICU hoặc SaO2 khí
máu ở Challenge 2012, nên cần đọc limitations trong datasheet trước khi gộp/phân tích.

**`ai_ready_labs` – một dòng cho mỗi kết quả xét nghiệm.** Giữ `patient_hash`, `lab_offset`, `lab_name`, `lab_value`.
Pipeline không gom nhóm các tên gần nghĩa, không lọc thời gian và không tổng hợp mean/max; đơn vị đi theo tên xét
nghiệm, và datasheet lưu ý có thể có nhiều alias như `glucose`/`bedside glucose`.

### 4.4. Vì sao bảng vẫn hữu ích cho nhiều bài toán

Ba bảng cùng dùng `patient_hash`: người dùng có thể lấy các lượt phù hợp trong `encounters`, nối với sinh hiệu/xét
nghiệm, rồi tự định nghĩa phép biến đổi theo câu hỏi nghiên cứu. Ví dụ một bài toán có thể lấy các sự kiện trong 24
giờ đầu và tính mean/min/max; bài toán khác có thể dùng 48 giờ, cửa sổ trước/sau một can thiệp, hoặc chỉ một nhóm
xét nghiệm. Các phép lọc, nhóm tên xét nghiệm, feature engineering, chọn target, xử lý missing values và chia
train/validation/test thuộc bước phân tích/mô hình downstream, không thuộc `build_ai_ready.py`.

Khi phân tách train/test, `person_hash` cho phép gom các lượt cùng người về một phía, tránh cùng người xuất hiện ở cả
hai tập. Nếu `person_hash` trống, dữ liệu không cung cấp đủ thông tin để áp dụng biện pháp đó cho nguồn tương ứng.

### 4.5. Bảng mẫu cũ `ai_ready_icu_mortality`

Code vẫn tạo `ai_ready_icu_mortality` để duy trì ví dụ nhỏ cũ: mỗi lượt có `patient_hash`, `person_hash`, `age`,
`gender`, `weight_kg`, `heartrate_mean`, `creatinine_max`, `glucose_mean`, `icu_mortality`. Bảng này gộp một số
xét nghiệm (creatinine max, glucose mean) và tạo nhãn từ `unitdischargestatus == Expired`; vì vậy nó gắn với một
ví dụ tử vong ICU, không phải đầu ra tổng quát hay cách làm chuẩn cho mọi task. Không nhầm `icu_mortality` với
`hospitaldischargestatus`/tử vong trong bệnh viện. Ở Challenge 2012, nguồn chỉ có nhãn tử vong bệnh viện nhưng adapter
đưa nó vào cả hai trường trạng thái; vì vậy cột `icu_mortality` của bảng mẫu không có cùng ý nghĩa giữa hai nguồn và
phát sinh `SEMANTIC_MISMATCH`. Nên dùng ba bảng tổng quát và đọc limitations trước khi phân tích đa nguồn.

### 4.6. Pipeline drift và gate3 – cổng cuối trước khi ghi

Trước gate3, pipeline lập hồ sơ đầu ra và kiểm `pipeline_drift`: nếu code đổi nhưng cùng đầu vào tạo phân phối đầu ra
khác bất thường, bảng bị chặn thay vì ghi đè phiên bản trước. Sau đó `check_readiness()` chạy gate3 độc lập trên từng
bảng AI-ready. Đây là cổng theo **mức bộ dữ liệu**; gate1/gate2 chỉ chạy trên từng lô raw, không chạy lại trên bảng
do code tạo.

| Kiểm tra gate3 | Bảng áp dụng | Tác dụng / kết quả |
|---|---|---|
| A0 – quyền riêng tư | Tất cả | BREAKING nếu còn cột định danh nhạy cảm hoặc cột ngoài hợp đồng; xác nhận chỉ schema cho phép được xuất |
| A1 – k-anonymity | `encounters` | Cặp/quasi-identifier hiếm (ví dụ tuổi, giới, nguồn) tạo cảnh báo re-identification; cảnh báo không tự động loại dòng |
| B1 – nhất quán phân phối giữa các lô | Cả ba | So median theo bệnh nhân của biến tại từng lô với toàn hệ thống; lô có đủ mẫu, lệch từ 2 lần cảnh báo, từ 3 lần chặn |
| B2 – tỷ lệ nhãn tham chiếu bất thường | `encounters` | Tỷ lệ `hospitaldischargestatus` dương theo toàn bảng/theo nguồn ngoài khoảng trong hợp đồng có thể chặn nếu đủ cỡ mẫu |
| B3 – trạng thái ra ICU/ra viện mâu thuẫn | `encounters` (dùng thống kê từ standardized đầu vào) | Báo tỷ lệ lượt `unitdischargestatus=Expired` nhưng ra viện còn sống; đánh giá theo ngưỡng hợp đồng |
| B4 – nhãn tham chiếu bị thiếu | `encounters` | Hợp đồng hiện dùng `label_missing: kept`: lượt vẫn ở bảng, trạng thái để null, không tự gán 0; báo cáo thiếu nhãn là `INFO` |
| B5 – trùng lượt ICU | `encounters` | Trùng `patient_hash` là BREAKING; một dòng tương ứng một lượt |
| B6 – một người nhiều lượt | `encounters` | `person_hash` lặp là cảnh báo; người dùng cần chia tập theo người |

`vitals`/`labs` có grain `event`: hash lặp lại là hợp lệ, không có nhãn mỗi dòng, nên chỉ chạy các kiểm tra privacy
A0 và phân phối B1; không chạy A1/B2–B6 như bảng encounters. Riêng B3/B4 được tính từ thống kê đầu vào standardized
để đưa vào báo cáo readiness của encounters. Tùy hợp đồng, gate3 ghi report và datasheet vào
`readiness_reports`, kể cả trường hợp bị chặn. Gate3 cho biết các rủi ro đã kiểm tra, không chứng nhận dữ liệu phù
hợp cho mọi câu hỏi nghiên cứu.

### 4.7. Ghi bảng, lineage và đọc dữ liệu

Khi một bảng qua drift check và gate3, `write_table_spark()` ghi nó thành Delta tại `data/ai_ready/<table>` hoặc lake
được cấu hình; pipeline ghi `dataset_versions`, đăng ký catalog và thu lineage standardized → AI-ready từ sự kiện
OpenLineage của lệnh ghi. Mỗi bảng có provenance đầu vào riêng. Gate3 của một bảng bị chặn không đồng nghĩa hai bảng
khác cũng bị chặn. Nếu `standardized_vitals`/`standardized_labs` không tồn tại thì chỉ bảng sự kiện tương ứng bị bỏ
qua; nếu một bảng standardized đã tồn tại nhưng provenance không hợp lệ, `_tao_gold()` dừng tạo cả ba bảng gold.

Người dùng đọc bảng qua lớp truy cập/catalog theo vai trò, không nên đọc file lưu trữ trực tiếp. Ví dụ các bước
downstream theo khái niệm là: đọc encounters để chọn lượt và target; lọc `ai_ready_vitals`/`ai_ready_labs` theo
`patient_hash` và offset; tự tổng hợp ra ma trận đặc trưng. Mã thực hiện mô hình/feature engineering thuộc dự án sử
dụng dữ liệu, không nằm trong `../../pipeline/build_ai_ready.py`.

### 4.8. Tóm tắt standardized → AI-ready

```
① Xác minh standardized   Delta/provenance phải khớp phiên bản pipeline đã ghi
② Giả danh hóa            patient_id → patient_hash; person_id → person_hash nếu nguồn có
③ Dựng bảng tổng quát     encounters mỗi lượt; vitals/labs mỗi sự kiện, không lọc cohort/cửa sổ
④ Kiểm pipeline drift     đầu ra lệch bất thường khi code đổi → chặn
⑤ Chạy gate3 riêng bảng   privacy + readiness theo grain (encounter/event), ghi report/datasheet
⑥ Ghi và đăng ký          Delta + version + catalog + OpenLineage khi qua cổng
⑦ Downstream              người dùng tự chọn task, cohort, thời gian, features, labels
```

| Thành phần | Trong project |
|---|---|
| Xác minh nguồn gốc đầu vào | `verify_input` – `../../governance_client/provenance.py` / `governance/provenance.py` |
| Giả danh hóa bằng HMAC-SHA256 | `pseudonymize_spark` – `../../governance/privacy.py` |
| Dựng ba bảng tổng quát + bảng mẫu | `build_encounters()`, `build_vitals()`, `build_labs()`, `build_ai_ready()` – `../../pipeline/build_ai_ready.py` |
| Kiểm đầu ra khi code đổi | `check_pipeline_drift` – `../../governance/pipeline_drift.py` |
| Readiness và datasheet | `check_readiness` – `../../governance/readiness.py`; báo cáo ở `readiness_reports` |
| Ghi Delta / version / catalog | `write_table_spark`, `record_dataset_version`, `register_dataset` |
| Lineage giữa tầng | OpenLineage Spark và `../../governance/openlineage_ingest.py` |
| Phân quyền đọc / audit | `read_table` – `../../catalog_access`; chính sách trong `catalog_access/policies.yaml` |

---

## 5. So sánh hai chặng

| | raw → standardized | standardized → AI-ready |
|---|---|---|
| Mục đích | Đánh giá từng đợt gửi và đưa nguồn về schema chung | Tạo các bảng tổng quát có thể chia sẻ/analyze với mã giả danh |
| Đầu vào | CSV raw theo bệnh viện/đợt | Delta standardized có provenance xác thực |
| Cổng | Gate1 (schema) + gate2 (giá trị), từng batch | Kiểm input provenance + pipeline drift + gate3 theo bảng/grain |
| Biến đổi | Đổi tên đã duyệt, ép kiểu, chuẩn hóa đơn vị/mã, làm sạch out-of-range | HMAC IDs; BMI cơ bản trong encounters; giữ nguyên grain/time của vitals và labs |
| Kết quả | `standardized_patients` (encounter), `standardized_vitals`/`standardized_labs` (events), còn mã nội bộ | `ai_ready_encounters` (mỗi lượt), `ai_ready_vitals`/`ai_ready_labs` (mỗi sự kiện), cùng bảng mẫu cũ |
| Trách nhiệm người dùng AI | Chưa nên dùng trực tiếp nếu cần chia sẻ mã giả danh | Tự chọn task, cohort, time window, features, label, xử lý missing và thiết kế validation |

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
| Bảng AI-ready | Phiên bản 0 | Dựng lại từ standardized để tính readiness toàn bộ; mỗi bảng được gate3 riêng, bảng bị chặn không ghi đè phiên bản cũ |
| Phát hiện cách tính bị lỗi | Không có gì để so | So nếu code thay đổi |
| Vi phạm cũ | Không có | **Tự RESOLVED** (đã qua cổng) hoặc **SUPERSEDED** (vẫn lỗi) |
| Cảnh báo đã chấp nhận rủi ro | Không có | Gặp lại đúng vấn đề đó → **tự đóng** (ACKNOWLEDGED), không làm phiền nữa |

Lưu ý:

- **Schema của hồ sơ bị trả lại không trở thành chuẩn.** Viện B bị trả lại ở đợt 2 vì đổi tên; đến đợt 3 hệ
  thống vẫn so với mẫu của đợt 1, nên lỗi không được "hợp thức hóa" chỉ vì lặp lại.
- **Khám** tăng dần theo từng file, **chép sổ chung** tăng dần theo từng viện: bảng standardized chia phân vùng theo
  `source_hospital`, kết quả của một viện chỉ phụ thuộc hồ sơ của chính viện đó, nên chỉ ngăn của viện có thay đổi
  được đọc lại từ raw và ghi đè (Delta `replaceWhere`). Kết quả giống hệt chép lại toàn bộ (có kiểm thử so sánh).
- **`standardized_*`** được cập nhật theo các bệnh viện có thay đổi; nếu không có đầu vào nào đổi thì giữ nguyên.
- **AI-ready** được tạo từ các bảng standardized đã xác minh provenance; `encounters`, `vitals`, `labs` qua drift/gate3 riêng, và bản cũ vẫn được giữ nếu lần mới bị chặn.
- Lưu ý: `pipeline.ingest_raw` là bước dựng dữ liệu demo, và `split_snapshots` xóa các thư mục `hospital_*` hiện có ở raw trước khi ghi lại. Không dùng bước giả lập này như cơ chế upload incremental của hệ thống nhận dữ liệu thật.

---

## 7. Ai làm gì

| Ai | Làm gì |
|---|---|
| Kỹ sư dữ liệu | Viết `contracts/*.yaml`, `sources/*.yaml` một lần. Duyệt đổi tên cột và chấp nhận rủi ro cho cảnh báo trên dashboard (trang Sự cố). Duyệt khi cố ý đổi code (`python -m governance.pipeline_drift --duyet ...`) |
| Pipeline | Mọi thứ còn lại, tự động trong mỗi lần chạy |
| Người vận hành | Bật lịch chạy một lần (`python -m pipeline.lich_chay`, dịch vụ `scheduler` của Docker, cron hoặc DAG Airflow); pipeline tự chạy khi có file mới, code đổi hoặc vừa duyệt đổi tên. Chạy tay: `python -m pipeline.run_pipeline` |
| Nhà nghiên cứu | Đọc bảng AI-ready qua `read_table`, đọc datasheet trên dashboard (trang Dữ liệu AI-ready) trước khi dùng |

---

## 8. Bản đồ code và công nghệ

Tài liệu này bao quát các module xử lý pipeline; theo phạm vi đã thống nhất trước đó, không mô tả nội dung trong
`../../pipeline/explore_data`.

| Thành phần | Nhiệm vụ trong luồng |
|---|---|
| `../../pipeline/split_hospitals.py` | Bước giả lập cho eICU: đọc CSV gộp ở `../../data/01_landing`, chia theo `hospitalid`, gắn lab/vitals/APACHE với viện qua `patientunitstayid`, ghi các CSV staging. Có thể dùng `--top`; xóa các thư mục `hospital_*` staging cũ trước khi tạo lại. |
| `../../pipeline/source_adapters.py` | Đọc `sources/*.yaml`; bỏ qua nguồn `csv_wide` đã theo schema, chuyển nguồn `eav_long` như Challenge 2012 từ tar EAV sang `patient.csv`, `vitalPeriodic.csv`, `lab.csv` và APACHE tùy cấu hình. Dùng `pandas`; xử lý giá trị thiếu/mã, đổi `hh:mm` sang phút, ánh xạ nhãn/biến; ví dụ GCS dùng giá trị thấp nhất trong 24 giờ đầu theo cấu hình nguồn. Ghi staging, không ghi trực tiếp Delta. |
| `../../pipeline/split_snapshots.py` | Chia ID lượt ICU của mỗi viện thành ba mảng bằng `numpy.array_split`, đưa patient và các event liên quan vào cùng đợt; tạo tên thư mục giả lập cách nhau 6 giờ và ghi qua `../../lake`. Xóa các thư mục `hospital_*` raw cũ trước khi chạy. |
| `../../pipeline/ingest_raw.py` | Kích hoạt chia staging thành raw, đếm dòng và đăng ký bảng raw theo cặp loại dữ liệu × bệnh viện vào catalog; lấy metadata từ hợp đồng và sổ nguồn. `apacheApsVar.csv` là tùy chọn. |
| `../../pipeline/standardize.py` | Spark đọc raw, profile theo lô/checksum, chạy gate1 + gate2, chỉ xử lý lô được nhận, chuẩn hóa ba bảng Delta, kiểm pipeline drift và ghi provenance/catalog/lineage. |
| `../../pipeline/build_ai_ready.py` | Spark xác minh nguồn standardized, giả danh hóa, dựng ba bảng tổng quát và bảng `ai_ready_icu_mortality` mẫu; chạy drift/gate3 theo từng bảng rồi ghi Delta/version/catalog/lineage. |
| `../../pipeline/tung_buoc.py` | Adapter CLI cho DAG Airflow chạy mỗi bước ở tiến trình riêng nhưng chung `run_id`: `bat-dau`, `standardize`, `ai-ready`, `hoan-tat`, `ket-thuc`, `tom-tat`. Lỗi (kể cả SIGTERM) đóng run `FAILED`; không có việc thì trả mã 99 để DAG skip. |
| `../../simulator/benh_vien.py` (ngoài `pipeline/`) | Mô phỏng bệnh viện gửi incremental vào raw qua `governance_client.tiep_nhan.gui_dot`; mỗi viện có token riêng, gửi theo trạng thái lưu bền, có thể cố ý làm hỏng batch và gửi lại bản sửa. Không xử lý Spark. |
| `../../pipeline/spark_session.py` | Cấu hình Spark/Delta, local hoặc standalone, S3A/MinIO và OpenLineage; mặc định `local[*]`, Java 17+ cần cho Spark. |
| `../../pipeline/run_pipeline.py` | Điều phối một lần raw → standardized → ai_ready trong cùng run; dò raw mới/bị sửa, thay đổi code/hợp đồng hoặc phê duyệt schema; khóa chống chạy chồng và reconcile catalog. Đây là entry point vận hành ưu tiên. |
| `../../pipeline/lich_chay.py` | Bộ lập lịch polling nhẹ gọi `run_pipeline` theo chu kỳ; thay thế được bằng cron/Airflow. |
| `../../pipeline/inject_errors.py` | Tạo và khôi phục lỗi demo có kiểm soát ở dữ liệu raw hoặc mô phỏng lỗi trong transform; không phải bước làm sạch production. |
| `../../pipeline/__init__.py` | Đánh dấu package Python và mô tả các entry point chính; không chứa logic xử lý. |
| `../../pipeline/tests/test_pipeline.py` | Kiểm tra tích hợp các tầng: batch gates, Delta/provenance, truy cập, nguồn khác schema, gold tables, readiness và pipeline runner. |
| `../../pipeline/tests/test_lich_chay.py` | Kiểm tra chu kỳ scheduler, lỗi/dừng và các điều kiện điều phối; Airflow được giả lập trong test thay vì cần service thật. |
| `../../pipeline/tests/test_lineage_tu_dong.py` | Kiểm tra OpenLineage Spark suy luận lineage cột và phát hiện cạnh lineage thay đổi khi công thức đổi. |
| `../../pipeline/tests/test_hop_dong_nguong.py` | Kiểm tra ngưỡng lấy từ YAML và việc đổi hợp đồng tác động đến kết quả/versioning. |
| `../../orchestration/airflow/clinical_data_gov_dag.py` | DAG gọi `pipeline.tung_buoc` qua các task Airflow, truyền cùng `run_id` xuyên suốt; lựa chọn khác là scheduler polling trong `../../pipeline/lich_chay.py`. |

### Công nghệ và ranh giới hệ thống

| Công nghệ / thành phần | Vai trò |
|---|---|
| Python, `pandas`, `numpy` | CLI/module pipeline; pandas/numpy chủ yếu dùng chuẩn bị dữ liệu mô phỏng và adapter nguồn khác schema. |
| Apache Spark (`pyspark`) | Xử lý phân tán raw → standardized và standardized → AI-ready bằng DataFrame API; không phải công cụ tải dữ liệu từ PhysioNet. |
| Delta Lake (`delta-spark`) | Lưu standardized/AI-ready dạng Delta, quản lý các phiên bản và cho phép đọc phiên bản lịch sử. |
| MinIO / S3A, `../../lake` | Object storage cho raw/Delta; nếu không cấu hình lake từ xa, dữ liệu nằm dưới `../../data`. S3A là client S3, dự án không dùng HDFS. |
| Governance API + `governance_client` | Pipeline gửi yêu cầu gate, catalog, provenance, drift, readiness và quyền truy cập; dữ liệu profile/summary được dùng cho quyết định, không thay thế bảng nghiệp vụ. |
| OpenLineage Spark | Thu lineage từ plan lệnh ghi; `../../governance/openlineage_ingest.py` nhận/chuyển sự kiện vào metadata. Có fallback lineage nếu listener không chạy. |
| YAML (`../../contracts`, `sources/`) | Hợp đồng schema/chất lượng/privacy/readiness và khai báo nguồn, license, mappings/semantics. |
| SQLite / PostgreSQL, Streamlit | Metadata DB lưu catalog, batches, versions, violations, lineage, audit, reports; dashboard đọc qua governance API. |

Ở cấu hình hiện tại, `../../requirements.txt` ghim `pyspark==4.2.0` và `delta-spark==4.4.1`; `spark_session.py` khai báo
OpenLineage Spark `1.55.0`. Biến môi trường như `SPARK_MASTER`, `SPARK_DRIVER_MEMORY`, `SPARK_SHUFFLE_PARTITIONS`,
`OPENLINEAGE_ENABLED` và cấu hình S3 quyết định cách chạy; xem `pipeline/spark_session.py`/README để biết đủ tham số.

### Lệnh chạy từng chặng

```bash
python -m pipeline.split_hospitals       # mô phỏng eICU -> data/02_staging
python -m pipeline.source_adapters       # adapter nguồn khác schema -> staging
python -m pipeline.ingest_raw            # chia batch giả lập + đăng ký raw
python -m pipeline.run_pipeline          # vận hành chuẩn: raw -> standardized -> ai_ready

# Khi gỡ lỗi, có thể chạy riêng hai job Spark:
python -m pipeline.standardize            # raw -> standardized
python -m pipeline.build_ai_ready         # standardized -> ai_ready

# Trong Docker, mở Spark standalone rồi gọi runner trong container pipeline:
docker compose --profile cluster up -d spark-master spark-worker-1 spark-worker-2
docker compose --profile pipeline run --rm -e SPARK_MASTER=spark://spark-master:7077 pipeline python -m pipeline.run_pipeline
```

Ba lệnh đầu chỉ phục vụ chuẩn bị demo. Khi bệnh viện/nguồn thật đã ghi file vào raw theo quy ước, pipeline vận hành
bắt đầu từ `run_pipeline`; không chạy lại thao tác tách/xóa raw của bước giả lập nếu cần giữ batch hiện có.

---

## 9. Năm ý cần nhớ

1. **Nền tảng bắt đầu từ raw.** Phần tách viện chỉ là giả lập bệnh viện gửi dữ liệu.
2. **Spark làm cả hai chặng xử lý.** MinIO chứa cả ba tầng: raw là CSV, standardized và AI-ready là Delta Lake.
3. **Chặn theo từng hồ sơ:** một viện gửi hỏng không làm dừng cả hệ thống.
4. **Các cổng có phạm vi khác nhau:** gate1/gate2 từng batch raw; pipeline drift kiểm đầu ra khi logic đổi; gate3 readiness/privacy ở mức bảng AI-ready.
5. **AI-ready là task-agnostic:** không có feature vector mặc định; nhóm sử dụng tự dựng cohort, cửa sổ, đặc trưng và target.
6. **Truy được tận gốc:** mỗi bảng AI-ready gắn với phiên bản standardized và các batch raw đầu vào qua provenance/lineage.
