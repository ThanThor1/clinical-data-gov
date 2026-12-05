# Hướng dẫn mã nguồn `pipeline/`

Tài liệu này giải thích cấu trúc mã, trách nhiệm từng module, thứ tự xử lý và công nghệ được dùng trong thư mục `pipeline/`. Nội dung tập trung vào cách code được tổ chức và phối hợp; phần giải thích nghiệp vụ theo ví dụ nằm ở [`../GIAI_THICH_PIPELINE.md`](../GIAI_THICH_PIPELINE.md).

> Phạm vi: các module Python ở cấp `pipeline/` và thư mục `pipeline/tests/`. Theo yêu cầu, không khảo sát hay mô tả các tệp trong `pipeline/explore_data/`.

## 1. Nhìn nhanh cấu trúc

```text
pipeline/
├── __init__.py
├── build_ai_ready.py
├── ingest_raw.py
├── inject_errors.py
├── lich_chay.py
├── run_pipeline.py
├── source_adapters.py
├── spark_session.py
├── split_hospitals.py
├── split_snapshots.py
├── standardize.py
├── tests/
│   ├── test_hop_dong_nguong.py
│   ├── test_lich_chay.py
│   ├── test_lineage_tu_dong.py
│   └── test_pipeline.py
├── explore_data/      # không thuộc phạm vi tài liệu này
└── .gitkeep           # tệp giữ thư mục, không chứa logic xử lý
```

Các module được chia thành ba nhóm chính:

1. **Chuẩn bị dữ liệu mô phỏng:** `split_hospitals.py`, `source_adapters.py`, `split_snapshots.py`, `ingest_raw.py`.
2. **Xử lý các tầng dữ liệu:** `standardize.py` và `build_ai_ready.py`, dùng Spark để tạo bảng Delta.
3. **Vận hành, cấu hình và kiểm thử:** `spark_session.py`, `run_pipeline.py`, `lich_chay.py`, `inject_errors.py`, `tests/`.

## 2. Luồng dữ liệu và thứ tự gọi

```text
data/01_landing (dữ liệu nguồn)
    ├── split_hospitals.py  ──┐
    └── source_adapters.py ───┴──> data/02_staging/hospital_<mã>/
                                       │
                               split_snapshots.py
                                       │
                               raw/<hospital>/<đợt>/*.csv
                                       │
                               ingest_raw.py
                               (chia đợt + đăng ký catalog)
                                       │
                               standardize.py  [Spark]
                                       │
                               standardized_*  [Delta Lake]
                                       │
                               build_ai_ready.py [Spark]
                                       │
                     ai_ready_icu_mortality và ai_ready_mortality_24h [Delta]
```

Các lệnh chuẩn bị dữ liệu mẫu có thể chạy riêng theo thứ tự:

```bash
python -m pipeline.split_hospitals
python -m pipeline.source_adapters
python -m pipeline.ingest_raw
```

Sau khi tầng raw đã có dữ liệu, hai bước xử lý cốt lõi là:

```bash
python -m pipeline.standardize
python -m pipeline.build_ai_ready
```

Khi vận hành theo lịch, nên gọi `python -m pipeline.run_pipeline` thay vì tự quản lý hai bước cuối; module này gom chúng vào cùng một lần chạy và quản lý trạng thái/provenance.

## 3. Mô tả từng module

### Chuẩn bị và nạp dữ liệu

| Tệp | Nhiệm vụ | Cách triển khai và lưu ý |
|---|---|---|
| `split_hospitals.py` | Mô phỏng việc chia bộ eICU dạng gộp thành dữ liệu từng bệnh viện. | Dùng `pandas` để đọc các CSV, xác định bệnh viện qua `hospitalid`, gắn lab/sinh hiệu với bệnh nhân bằng `patientunitstayid`, rồi ghi vào `data/02_staging/hospital_<mã>/`. Có thể giới hạn số viện bằng `--top`. Trước khi ghi, module xóa các thư mục `hospital_*` cũ trong staging; không chạy trên thư mục staging chứa dữ liệu cần giữ. Đây là bước chuẩn bị demo, không phải thành phần bắt buộc của hệ thống nhận dữ liệu thật. |
| `source_adapters.py` | Chuyển nguồn có cấu trúc khác schema chuẩn sang các CSV staging dùng chung với eICU. | Đọc cấu hình từ `sources/*.yaml` qua `governance.sources`. Bộ chuyển `eav_long` dùng `tarfile` và `pandas` để đọc các tệp trong `.tar.gz` trực tiếp, đổi thời gian `hh:mm` sang phút, xử lý mã thiếu/mã phân loại, gộp dữ liệu theo luật cấu hình và ghi `patient.csv`, `vitalPeriodic.csv`, `lab.csv` (cùng `apacheApsVar.csv` nếu có). Nguồn `csv_wide` đã đúng schema nên được bỏ qua. Muốn hỗ trợ định dạng mới, cần thêm converter và đăng ký trong `BO_CHUYEN`. |
| `split_snapshots.py` | Chia dữ liệu mỗi bệnh viện thành ba đợt giả lập có mốc thời gian. | Dùng `pandas` và `numpy.array_split` để chia các ID lượt nằm ICU; các bảng patient/lab/vital/APACHE của cùng lượt được đưa vào cùng đợt. Ghi CSV qua lớp `lake/`, do đó đích có thể là thư mục local hoặc MinIO/S3. Trước khi chia, module xóa các thư mục `hospital_*` cũ ở đích raw rồi tạo lại. |
| `ingest_raw.py` | Điểm kết nối giữa dữ liệu staging và tầng raw/catalog trong kịch bản demo. | Gọi `split_into_timestamps()` để tạo raw, sau đó tìm file theo bệnh viện và loại bảng, đếm dòng và đăng ký dataset qua `catalog_access.register_dataset`. Metadata về hợp đồng/cột nhạy cảm lấy từ `governance.contracts`; hệ thống nguồn/định dạng lấy từ `governance.sources`. Bảng APACHE là tùy chọn. Tầng raw giữ các CSV nguồn; module này không chuẩn hóa dữ liệu. |

### Xử lý tầng standardized và AI-ready

| Tệp | Nhiệm vụ | Cách triển khai và kết quả |
|---|---|---|
| `standardize.py` | Xử lý `raw → standardized`. Đây là module lớn nhất, điều phối kiểm tra từng lô, chuẩn hóa và ghi bảng. | Tạo `FileGui` cho mỗi file raw, đọc tiêu đề và tính checksum; gom file theo schema trước khi Spark đọc để tránh ghép lệch cột theo vị trí. Tạo hồ sơ chất lượng bằng Spark, dùng lại hồ sơ đã lưu nếu checksum/hợp đồng chưa đổi; sau đó chạy gate1/gate2 theo lô và ghi trạng thái `ACCEPTED`, `BLOCKED` hoặc `SKIPPED`. Chỉ các lô được nhận mới được chuẩn hóa. Các phép biến đổi gồm đổi tên đã duyệt, ép kiểu, chuẩn hóa tuổi/giới, làm sạch giá trị ngoài khoảng, chuyển nhiệt độ °F sang °C, tổng hợp nhịp tim và GCS. Cuối cùng kiểm tra các bảng standardized, ghi Delta, catalog, provenance và lineage. |
| `build_ai_ready.py` | Xử lý `standardized → ai_ready` và tạo hai bộ dữ liệu nghiên cứu. | Trước khi đọc đầu vào, xác minh checksum/phiên bản provenance; sau đó giả danh `patient_id`/`person_id` bằng HMAC-SHA256 qua hàm Spark. Tạo `ai_ready_icu_mortality` (bảng mẫu về tử vong ICU) và `ai_ready_mortality_24h` (cohort người lớn, cửa sổ 24 giờ, 23 đặc trưng và nhãn tử vong trong bệnh viện). Chạy gate1, gate2, kiểm tra pipeline drift và gate3 về mức sẵn sàng AI; chỉ ghi Delta, catalog, version và lineage khi qua kiểm tra. |

#### Các phần quan trọng trong `standardize.py`

- **Khám phá đầu vào:** `tim_file_gui()` liệt kê các file theo quy ước thư mục raw; `FileGui` giữ mã viện, đợt, loại bảng, tiêu đề và checksum.
- **Đọc an toàn nhiều schema:** `doc_csv_spark()` nhóm file có cùng header/ánh xạ, khai báo schema chuỗi cho Spark và hợp nhất theo tên cột. Cách này ngăn Spark ghép dữ liệu sai khi các viện có thứ tự hoặc tập cột khác nhau.
- **Tính hồ sơ và dùng cache:** `lap_ho_so()` gọi `profile_spark()` và lưu hồ sơ theo checksum cùng hợp đồng. File có đổi tên cột được duyệt sẽ được tính hồ sơ lại.
- **Cổng dữ liệu theo lô:** `kiem_tra_lo()` áp gate1 rồi gate2. Nếu patient của một đợt bị chặn, các bảng vital/lab cùng đợt được ghi nhận `SKIPPED` thay vì đưa vào xử lý độc lập.
- **Biến đổi:** `chuan_hoa_benh_nhan()`, `chuan_hoa_sinh_hieu()`, `chuan_hoa_xet_nghiem()` và các hàm liên quan dựng schema chuẩn. Quy tắc hợp đồng quyết định khoảng hợp lý; dữ liệu ngoài khoảng được đặt thành null thay vì xóa cả lượt bệnh nhân.
- **Ghi tầng chuẩn hóa:** `_ghi_bang_standardized()` ghi Delta qua `write_table_spark()`, đăng ký version/provenance/catalog và thu lineage từ sự kiện OpenLineage.

#### Các phần quan trọng trong `build_ai_ready.py`

- `calc_lab_features()` tổng hợp xét nghiệm cho bảng tử vong ICU mẫu.
- `calc_vital_features_24h()` và `calc_lab_features_24h()` chỉ tổng hợp trong cửa sổ thời gian cấu hình ở hợp đồng; tên xét nghiệm được ánh xạ về các nhóm tính năng chuẩn.
- `build_mortality_24h()` áp dụng cohort, tính BMI/giới/GCS, ghép đặc trưng sinh hiệu và xét nghiệm, tạo nhãn tử vong bệnh viện và giả danh hóa mã.
- `_doc_dau_vao()` không chấp nhận bảng standardized không khớp một version đã được pipeline ghi nhận.
- `_kiem_tra_va_ghi()` gom hồ sơ, quality gates, drift, gate3 và thao tác ghi bảng; khi gate chặn, phiên bản AI-ready trước đó không bị thay thế.

### Spark, điều phối và hỗ trợ demo

| Tệp | Nhiệm vụ | Cách triển khai và lưu ý |
|---|---|---|
| `spark_session.py` | Tạo/cấu hình `SparkSession` dùng chung. | Cấu hình Spark/Delta extensions, bộ nhớ, shuffle partitions, UI và driver host qua biến môi trường. Mặc định chạy `local[*]`; cấu hình `SPARK_MASTER` để dùng Spark standalone. Khi lake dùng S3/MinIO, thêm các thư viện Hadoop AWS/AWS SDK và cấu hình S3A. OpenLineage được bật mặc định để thu lineage cột từ các lệnh ghi; nếu không khởi động được, pipeline cảnh báo và dùng lineage dự phòng. Cần Java 17 trở lên theo cấu hình dự án. |
| `run_pipeline.py` | Điều phối một lần chạy vận hành từ raw đến AI-ready. | Kiểm tra có việc dựa trên checksum raw, version code, hash hợp đồng và phê duyệt đổi schema. Dùng khóa `flock` cạnh metadata DB để ngăn chạy chồng; mở Spark một lần, gọi `standardize.main()` rồi `build_ai_ready.main()`, đối chiếu catalog và đóng Spark nếu module tự tạo session. CLI có `--chi-kiem-tra`, `--chi-khi-co-moi` và `--ghi-chu`; mã thoát phân biệt không có việc, bị chặn hoàn toàn và lỗi. |
| `lich_chay.py` | Bộ lập lịch polling nhẹ, không cần thư viện scheduler bổ sung. | Mỗi chu kỳ gọi `run_pipeline.chay(..., chi_khi_co_moi=True)`, mặc định 15 phút; Spark chỉ được khởi động khi có việc bởi `run_pipeline`. Bắt `SIGINT`/`SIGTERM` để kết thúc sau lượt đang chạy và tiếp tục lịch nếu một lượt lỗi. Docker Compose có service scheduler; có thể thay bằng cron hoặc Airflow. |
| `inject_errors.py` | Tạo lỗi có kiểm soát để minh họa/kiểm thử governance. | Hỗ trợ lỗi schema, kiểu, thiếu dữ liệu, giá trị bất hợp lý và sai đơn vị; trước khi sửa raw sẽ sao lưu đợt 3, có lệnh khôi phục. Biến môi trường `PIPELINE_LOI_GIA_LAP` mô phỏng lỗi trong logic biến đổi, ví dụ đổi cân nặng sang pound hoặc đảo nhãn. Đây là công cụ test/demo, không dùng trong xử lý dữ liệu production. |
| `__init__.py` | Đánh dấu `pipeline` là Python package và mô tả các bước chính. | Không chứa logic chạy pipeline. |
| `.gitkeep` | Giữ thư mục `pipeline/` trong Git khi cần. | Không phải mã thực thi. |

## 4. Thư mục kiểm thử `pipeline/tests/`

| Tệp test | Nội dung chính |
|---|---|
| `test_pipeline.py` | Kiểm thử tích hợp các tầng bằng dữ liệu giả: đăng ký raw, chạy Spark end-to-end, chất lượng và trạng thái lô, Delta/provenance/time travel, quyền đọc/ghi, lỗi dữ liệu và lỗi pipeline, duyệt đổi tên, nguồn khác schema, đặc trưng 24 giờ, gate3 và điều phối chạy khi có thay đổi. |
| `test_lich_chay.py` | Kiểm tra chu kỳ scheduler, xử lý lỗi để lịch tiếp tục, dừng bằng tín hiệu và cấu trúc DAG Airflow/điều kiện skip khi không có việc. Không cần Spark/Airflow thật cho các kiểm tra này. |
| `test_lineage_tu_dong.py` | Kiểm thử OpenLineage với Spark: lineage cột được suy ra từ phép biến đổi, và thay đổi công thức (ví dụ BMI không còn dùng chiều cao) làm cạnh lineage biến mất, được ghi nhận. |
| `test_hop_dong_nguong.py` | Xác nhận ngưỡng được đọc từ YAML hợp đồng: sửa hợp đồng làm thay đổi đầu ra, config version và lý do pipeline cần chạy; kiểm tra ngưỡng chuyển đổi nhiệt độ. |

Test tích hợp cần Spark/Java sẽ tự bỏ qua nếu môi trường không đáp ứng fixture; README dự án mô tả lệnh kiểm thử đầy đủ và chế độ không Spark. Có thể chạy riêng nhóm test pipeline bằng:

```bash
pytest pipeline/tests
```

## 5. Công nghệ và phụ thuộc

| Công nghệ/thư viện | Vai trò trong `pipeline/` |
|---|---|
| Python | Ngôn ngữ triển khai các module và CLI `python -m pipeline.<module>`. |
| `pandas`, `numpy` | Chuẩn bị dữ liệu demo, chuyển đổi nguồn dạng dài và chia dữ liệu thành đợt trước khi xử lý phân tán. |
| Apache Spark (`pyspark`) | Xử lý các tập dữ liệu lớn ở hai bước raw → standardized và standardized → AI-ready; dùng DataFrame API và phép tổng hợp/join phân tán. |
| Delta Lake (`delta-spark`) | Định dạng bảng cho standardized/AI-ready, hỗ trợ ghi versioned và đọc lại phiên bản. |
| OpenLineage Spark | Tạo sự kiện lineage từ kế hoạch thực thi các lệnh ghi Spark; ingest sự kiện nằm trong `governance/openlineage_ingest.py`. |
| MinIO / S3A và lớp `lake/` | Lưu tầng raw/Delta trên object storage; cùng code có thể dùng local storage khi không cấu hình lake từ xa. `hadoop-aws` là client S3A, không đồng nghĩa hệ thống dùng HDFS. |
| SQLite và YAML | Pipeline gọi các module khác để lưu catalog/provenance/audit trong `metadata.db`, đọc hợp đồng từ `contracts/` và cấu hình nguồn từ `sources/`. |
| `pytest` | Unit, integration và regression tests trong `pipeline/tests/`. |

Phiên bản các gói cốt lõi được ghim trong `requirements.txt`: `pyspark==4.2.0`, `delta-spark==4.4.1`; `spark_session.py` cấu hình OpenLineage Spark `1.55.0` và cần Java 17 trở lên. Xem `README.md` để biết hướng dẫn cài đặt, Docker/MinIO và các biến môi trường vận hành.

## 6. Ranh giới trách nhiệm với các thư mục khác

`pipeline/` điều phối biến đổi dữ liệu, nhưng không tự cài đặt mọi chức năng quản trị. Các thành phần chính được gọi từ module khác:

- `governance/`: hợp đồng, profiling, gate chất lượng, schema registry, lineage, provenance, privacy, readiness và pipeline drift.
- `catalog_access/`: catalog, phân quyền và lớp đọc/ghi có audit.
- `lake/`: thống nhất thao tác file/bảng ở local và MinIO/S3.
- `contracts/` và `sources/`: cấu hình dữ liệu, ngưỡng, schema chuẩn và ánh xạ từng hệ thống nguồn.
- `orchestration/airflow/`: DAG Airflow bên ngoài package `pipeline`; `pipeline/lich_chay.py` là bộ lập lịch polling độc lập.

## 7. Tài liệu liên quan

- [Giải thích pipeline theo luồng nghiệp vụ](../GIAI_THICH_PIPELINE.md)
- [README dự án](../../README.md): cài đặt, chạy demo, vận hành định kỳ, cấu hình và kiểm thử
- [Các hợp đồng dữ liệu](../../contracts/)
- [Sổ đăng ký nguồn](../../sources/)