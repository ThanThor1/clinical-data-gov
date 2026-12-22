# Hướng dẫn chi tiết

Tài liệu đầy đủ của hệ thống quản trị dữ liệu lâm sàng đa bệnh viện: kiến trúc, luồng dữ liệu, cài đặt, chạy,
triển khai Docker, cấu hình, vận hành, kết quả đánh giá và hạn chế. Phần giới thiệu ngắn và cách chạy nhanh nằm ở
[README.md](../README.md).

## Mục lục

1. [Kiến trúc](#1-kiến-trúc)
2. [Cấu trúc thư mục](#2-cấu-trúc-thư-mục)
3. [Cài đặt](#3-cài-đặt)
4. [Chạy](#4-chạy)
5. [Triển khai bằng Docker](#5-triển-khai-bằng-docker-nền-tảng--cụm-spark)
6. [Cấu hình](#6-cấu-hình)
7. [Vận hành](#7-vận-hành)
8. [Kết quả đánh giá](#8-kết-quả-đánh-giá-python-run_evalpy)
9. [Hạn chế](#9-hạn-chế)

---

## 1. Kiến trúc

### 1.0. Hai phía: hệ sinh thái dữ liệu và nền tảng quản trị

```
 HỆ SINH THÁI DỮ LIỆU                                   NỀN TẢNG QUẢN TRỊ (governance platform)
 ┌────────────────────────────────────┐                ┌──────────────────────────────────────────────┐
 │ bệnh viện (benh_vien_<mã>) → raw    │                │ governance-api (FastAPI, governance_api/)     │
 │ MinIO: raw / standardized / ai_ready│   HTTP + token │   catalog · hợp đồng · sổ nguồn · schema      │
 │ Spark pipeline + bộ lập lịch        │ ─────────────► │   cổng gate1/2/3 · lineage · provenance       │
 │   governance_client (SDK):          │                │   vi phạm · phân quyền · sổ audit             │
 │   tính hồ sơ / số liệu tổng hợp,    │ ◄───────────── │ metadata-db (PostgreSQL): mọi metadata + cấu  │
 │   checksum, giả danh, ẩn cột        │  quyết định    │   hình có phiên bản (hợp đồng, nguồn, quyền)  │
 │ Spark OpenLineage listener ─────────┼── sự kiện ───► │ dashboard (Streamlit): client của API,        │
 └────────────────────────────────────┘                │   người dùng đăng nhập nhận token             │
                                                        └──────────────────────────────────────────────┘
```

Ba điểm nối, tất cả qua HTTP (`POST /api/v1/<nhóm>/<thao tác>`, tài liệu tự sinh ở `/docs`):

1. **Cổng kiểm tra** – pipeline tính hồ sơ chất lượng của từng lô (gate1 / gate2) và số liệu tổng hợp của bảng
   AI-ready (gate3) bằng Spark ngay trên kho của mình, gửi lên API; nền tảng so với hợp đồng, quyết định qua / chặn,
   ghi vi phạm. **Dữ liệu bệnh nhân không rời khỏi hệ sinh thái.**
2. **Lineage** – listener OpenLineage của Spark gửi sự kiện thẳng tới `POST /api/v1/lineage` (http transport, như gửi
   tới Marquez); nền tảng lưu sự kiện và dựng cạnh lineage mức cột.
3. **Truy cập dữ liệu** – `read_table` hỏi API "người này đọc bảng này được không, cột nào phải ẩn"; API quyết định
   và ghi sổ audit, client đọc kho rồi ẩn cột.
4. **Tiếp nhận** – mỗi bệnh viện gửi đợt dữ liệu bằng **tài khoản riêng** `benh_vien_<mã>` (vai trò
   `hospital_submitter`: chỉ ghi raw của chính viện mình). Client hỏi quyền ghi, ghi tệp vào
   `raw/hospital_<mã>/<thời điểm gửi>/`, rồi báo `POST /api/v1/ingest/submit` (tệp, số dòng, checksum); nền tảng
   kiểm lại quyền, ghi bảng `raw_submissions`, đăng ký bảng raw vào catalog và ghi audit `submit:raw` /
   `resubmit:raw`. Ở kho MinIO viện cũng chỉ có tài khoản `benh-vien` với chính sách chỉ ghi tiền tố `raw/` và
   `landing/`.
   Viện thuộc nguồn **khác định dạng** (sổ nguồn: `format` khác `csv_wide`) không gửi vào raw mà gửi **tệp gốc** vào
   vùng landing (`POST /api/v1/ingest/submit_source`, bảng `source_submissions`); xem mục 1.2.

Cấu hình (hợp đồng, sổ nguồn, phân quyền) nằm trong metadata-db, **có phiên bản** (bảng `config_documents`); các tệp
YAML trong repo chỉ dùng để nạp lần đầu (mục 6). Danh tính: pipeline dùng token dịch vụ `GOVERNANCE_SERVICE_TOKEN`;
người dùng đăng nhập (`/api/v1/auth/login`) nhận token 8 giờ – thao tác nhân danh ai (đọc bảng, duyệt đổi tên, chấp
nhận rủi ro) lấy tên từ token, không từ nội dung yêu cầu.

Không đặt `GOVERNANCE_API_URL` thì API chạy **trong tiến trình** trên metadata DB cục bộ (SQLite `metadata.db`):
vẫn đi qua đúng các endpoint, chỉ không qua mạng – dùng cho kiểm thử và chạy thử trên một máy.

### 1.1. Luồng dữ liệu

```
data/01_landing/                       (bộ dữ liệu tải về, KHÔNG sửa)
   ├─ patient.csv, lab.csv, vitalPeriodic.csv        eICU demo: CSV dạng bảng, 2,07 triệu dòng, 186 viện
   ├─ apacheApsVar.csv                                eICU demo, không bắt buộc: thành phần GCS (cột gcs)
   └─ challenge2012/set-a.tar.gz, Outcomes-a.txt     Challenge 2012: dạng dài Time,Parameter,Value, 4.000 lượt
   │ eICU: split_hospitals tách theo viện, mỗi viện gửi 3 đợt thẳng vào raw
   │ Challenge 2012: viện c2012 gửi TỆP GỐC, 3 đợt, vào vùng landing (giữ nguyên từng byte):
   │      s3://lakehouse/landing/hospital_c2012/<đợt>/<12 ký tự đầu SHA-256>_{set-a.tar.gz,Outcomes-a.txt}
   │      │ chuyen_doi_nguon (bước đầu của pipeline), theo sources/*.yaml: đổi tên tham số, đổi mã 0/1, -1 → trống,
   │      │ hh:mm → phút; đợt hỏng → FAILED, không ghi gì vào raw
   ▼      ▼
s3://lakehouse/raw/hospital_<mã>/<thời điểm gửi>/{patient,lab,vitalPeriodic,apacheApsVar}.csv  ← tầng RAW (MinIO)
   │ standardize  (Apache Spark, tài khoản pipeline_service)
   │   đổi tên cột đã được kỹ sư dữ liệu DUYỆT (schema_approvals) khi đọc; cảnh báo nguồn định nghĩa khác
   │   1 job Spark / loại dữ liệu: hồ sơ chất lượng của MỌI lô cùng lúc (groupBy theo file)
   │   – file gom theo dòng tiêu đề (Spark đọc lẫn nhiều CSV sẽ khớp cột theo vị trí)
   │   – hồ sơ lưu theo checksum: lần sau chỉ tính file mới / bị sửa (xử lý tăng dần)
   │   file đã nhận ở lần chạy trước mà checksum đổi (viện gửi đè đợt cũ) → WARNING RAW_BATCH_MODIFIED
   │   gate1 (cấu trúc) + gate2 (giá trị) trên hồ sơ từng lô → ACCEPTED / BLOCKED / SKIPPED, ghi provenance
   │   (nơi DUY NHẤT gate1 / gate2 chạy)
   │   chỉ dựng lại VIỆN có thay đổi (lô mới / bị sửa / bị chặn / đổi tên vừa duyệt); code hoặc hợp đồng đổi
   │   → dựng lại toàn bộ; không viện nào đổi → giữ nguyên bảng, không đọc raw
   │   chỉ lô đã qua cổng được chuẩn hóa; giá trị ngoài khoảng hợp lý → để trống
   │   (sinh hiệu: nhiệt độ °F → °C, MAP < 20, nhịp thở < 5, ... → trống theo hợp đồng standardized_vitals)
   │   trước khi ghi: code pipeline đổi mà đầu ra lệch (cùng đầu vào) → chặn (pipeline_drift); có lô mới cùng
   │   lúc thì so trên các viện không đổi đầu vào (bản cũ đọc bằng Delta time travel) → vẫn chặn được
   │   ghi: chỉ thay phân vùng của các viện dựng lại (Delta replaceWhere)
   │   sau khi ghi: lineage raw → standardized thu từ sự kiện OpenLineage của chính lệnh ghi (cột bệnh viện
   │   đổi tên đã duyệt ghi theo tên hợp đồng: một cột một cạnh)
   ▼
s3://lakehouse/standardized/standardized_{patients,labs,vitals}/  (Delta Lake, phân vùng theo source_hospital) ← STANDARDIZED
   │ build_ai_ready  (Apache Spark)
   │   kiểm tra nguồn gốc đầu vào (verify_input): bảng standardized phải khớp checksum một phiên bản pipeline đã ghi
   │   giả danh patient_id / person_id bằng HMAC-SHA256 (hàm có sẵn của Spark), ghép source_system, tính BMI
   │   ba bảng tổng quát: KHÔNG lọc cohort, KHÔNG lọc cửa sổ thời gian, KHÔNG gom đặc trưng, KHÔNG định nghĩa nhãn;
   │   vitals / labs chỉ bỏ dòng mồ côi (bệnh nhân không có trong standardized_patients)
   │   kiểm tra lệch đầu ra khi code đổi
   │   gate3 – cổng duy nhất của tầng AI-ready: quyền riêng tư (cột định danh / cột lạ) + mức bộ dữ
   │   liệu: phân phối giữa các lô, nhãn, một người nhiều lượt,
   │   k-anonymity ... + datasheet (readiness_reports); BREAKING -> không ghi, giữ phiên bản trước
   │   sau khi ghi: lineage standardized → AI-ready thu từ sự kiện OpenLineage
   ▼
s3://lakehouse/ai_ready/ai_ready_{encounters,vitals,labs}/     (Delta Lake, mỗi bảng 1 file) ← tầng AI-READY (tổng quát)

metadata DB (PostgreSQL trong docker-compose; SQLite metadata.db khi chạy một máy) – chỉ governance-api đọc / ghi:
             datasets, schema_versions, schema_approvals, lineage_edges, violations, audit_log, pipeline_runs,
             batch_ingestions, batch_profiles, dataset_versions, dataset_version_inputs, code_approvals,
             readiness_reports, config_documents (cấu hình có phiên bản), openlineage_events (sự kiện đã nhận),
             raw_submissions, source_submissions (tệp gốc trong vùng landing), source_conversions (tệp raw → tệp gốc)
dashboard/app.py (Streamlit, client của governance-api): Tổng quan · Demo trực tiếp · Dữ liệu AI-ready · Sự cố & vi
             phạm (kèm duyệt đổi tên cột) · Catalog · Truy cập dữ liệu · Lineage · Provenance · Audit
Spark chạy local[*] trên một máy, hoặc trên cụm Spark standalone (1 master + 2 worker) bằng docker-compose.
```

**Một luồng chạy duy nhất.** Các bước của một lần chạy chỉ định nghĩa ở `pipeline/run_pipeline.py::chay_mot_lan`:
(0) tệp gốc trong vùng landing → raw, (1) raw → standardized, (2) standardized → AI-ready, (3) tra lại bảng AI-ready bị ảnh hưởng cho vi phạm của lần chạy,
(4) đối chiếu catalog với kho. Lịch chạy, Airflow, nút chạy trên dashboard, `run_demo.py`, `run_eval.py` và kiểm thử
đều gọi hàm này. Mỗi cổng chỉ chạy ở một chỗ: gate1 + gate2 trên từng lô raw (bước 1), gate3 trên từng bảng AI-ready
(bước 2).

Mức độ vi phạm: **BREAKING** chặn lô, **WARNING** cho qua nhưng ghi lại, **INFO** chỉ để biết.
**Chấp nhận rủi ro:** kỹ sư dữ liệu xem xét một cảnh báo (hoặc cả một loại cảnh báo) và chấp nhận rủi ro kèm lý do
ngay trên dashboard (trang Sự cố) -> cảnh báo chuyển **ACKNOWLEDGED**, ghi sổ audit; mỗi vi phạm có một chữ ký
(bảng | lô | loại lỗi | khóa) nên lần chạy sau gặp lại đúng vấn đề đó sẽ tự đóng thay vì mở lại. Lỗi BREAKING không
chấp nhận được. Bỏ chấp nhận được (cảnh báo mở lại ở lần chạy sau).
Trạng thái vi phạm: **OPEN** → **RESOLVED** (lô / bảng qua cổng ở lần chạy sau) hoặc **SUPERSEDED** (lần chạy sau
ghi lại đúng lỗi đó), tự cập nhật khi mỗi lần chạy kết thúc.
Lỗi theo tỷ lệ chỉ BREAKING khi vượt ngưỡng (1% dòng, hoặc `max_null_pct` với ô trống) **và** có ít nhất
`min_bad_rows` (mặc định 5) dòng lỗi – lô chỉ vài bệnh nhân không bị chặn oan vì 1–2 ô trống.

### 1.2. Nguồn khác định dạng: vùng landing và bước chuyển đổi

Vùng landing nằm cạnh ba tầng trong kho nhưng **không phải một tầng dữ liệu**: nó chỉ giữ tệp gốc như bệnh viện gửi,
không sửa, không xóa. (Đừng nhầm với `data/01_landing` trên đĩa, nơi đặt bộ dữ liệu tải về.)

1. **Gửi.** Viện `c2012` gửi mỗi đợt gồm một `set-a.tar.gz` (các tệp `Time,Parameter,Value` của bệnh nhân trong đợt) và phần
   tương ứng của `Outcomes-a.txt`. Nền tảng kiểm quyền đúng viện, tự tính lại đường dẫn, ghi audit `submit:landing` và
   bảng `source_submissions` với `status = RECEIVED`. Tên tệp mang 12 ký tự đầu của SHA-256, nên bản gửi lại nằm cạnh bản
   cũ chứ không ghi đè. Viện này gửi thẳng vào raw thì bị từ chối, vì tệp raw đó sẽ không truy được về tệp gốc.
2. **Chuyển đổi** (`pipeline/chuyen_doi_nguon.py`, bước đầu của mỗi lần chạy, không cần Spark). Với từng đợt `RECEIVED`: đối
   chiếu SHA-256, chuyển trên bộ nhớ theo ánh xạ trong sổ nguồn, ghi 4 tệp chuẩn vào `raw/hospital_c2012/<đợt>/`, đăng ký
   như một đợt gửi bình thường, rồi đổi status sang `CONVERTED`. Sau đó đợt này qua gate1 / gate2 như mọi lô khác.
3. **Đợt lỗi** (tệp hỏng, sai checksum, giá trị không phải số): `FAILED` kèm lý do, không ghi tệp nào vào raw; nếu là bản gửi
   lại thì raw của bản trước giữ nguyên. Các đợt khác vẫn chạy tiếp. Mất kết nối kho thì giữ `RECEIVED`, lần sau thử lại.
4. **Chạy lại.** Đợt `CONVERTED` không chuyển lại; bệnh viện gửi lại nội dung khác thì chuyển lại. Sửa ánh xạ trong sổ nguồn
   **không** tự chuyển lại các đợt cũ; muốn áp dụng thì yêu cầu từng đợt:
   `python -m pipeline.chuyen_doi_nguon --lam-lai c2012/<đợt>` (dùng được cho cả đợt `FAILED`), lần chạy sau sẽ chuyển.
5. **Truy vết.** Bảng `source_conversions` nối từng tệp raw (đường dẫn, checksum) với tệp gốc: `patient.csv` lấy từ cả hai
   tệp gốc, ba tệp còn lại chỉ từ `set-a.tar.gz`. Cây nguồn gốc của một phiên bản AI-ready (trang *Lịch sử tạo dữ liệu*)
   đi tới tệp gốc, và phép kiểm tra checksum cũng kiểm các tệp gốc. Lineage mức cột từ tham số gốc vẫn sinh từ sổ nguồn.

Xem trước và sau của một lượt nằm ICU (in dữ liệu bệnh nhân nên có hỏi quyền đọc raw và ghi audit):

```bash
python -m pipeline.xem_chuyen_doi --ma 132539 --so-dong 10
```

`run_eval.py` và `experiments/` vẫn chuyển cả bộ dữ liệu một lần ra staging bằng `python -m pipeline.source_adapters` như
trước, để kết quả đo cũ không đổi. Hai cách dùng chung một hàm chuyển đổi và cho giá trị giống nhau
(`pipeline/tests/test_chuyen_doi_nguon.py`).

### 1.3. Phân vùng và ghi tăng dần

**Phân vùng.** Ba bảng standardized **phân vùng theo `source_hospital`** (mỗi viện một phân vùng): kết quả của một
viện chỉ phụ thuộc lô của chính viện đó, nên lần chạy lại chỉ ghi đè phân vùng của các viện có thay đổi bằng Delta
`replaceWhere`, phần còn lại giữ nguyên (xử lý tăng dần, mục 7). Đổi lại, 187 nguồn gửi sinh ra khoảng 187 file
Parquet nhỏ cho mỗi bảng. Bảng AI-ready **không** phân vùng: luôn được dựng lại cả bảng từ standardized (gate3 cần cả
bộ dữ liệu) và gom thành 1 file Parquet; Delta Lake vẫn lưu thống kê min/max để bỏ qua file khi lọc.

---

## 2. Cấu trúc thư mục

```
governance_api/   NỀN TẢNG – dịch vụ FastAPI: đăng ký thao tác, xác thực (token dịch vụ / token người dùng)
catalog_access/   NỀN TẢNG – lớp DB (SQLite / PostgreSQL), catalog, phân quyền, sổ audit, đăng nhập
governance/       NỀN TẢNG – kho cấu hình có phiên bản, hợp đồng, schema registry, cổng kiểm tra, lineage,
                  provenance, quyền riêng tư, vi phạm
governance_client/ HỆ SINH THÁI – SDK gọi governance-api: tính hồ sơ / số liệu / checksum / giả danh tại chỗ,
                  đọc / ghi bảng có hỏi quyền, chuyển tiếp sự kiện OpenLineage
contracts/        hợp đồng dữ liệu YAML cho từng bảng (raw / standardized / ai_ready); hợp đồng raw = schema chuẩn
sources/          sổ đăng ký nguồn: mỗi hệ thống nguồn một file YAML (định dạng gốc, giấy phép, ánh xạ về schema chuẩn)
pipeline/         HỆ SINH THÁI – SparkSession, tách viện, chuyển đổi nguồn, chia đợt, nạp raw, chuẩn hóa (Spark), tạo
                  AI-ready (Spark), gây lỗi giả lập; chỉ nói chuyện với nền tảng qua governance_client
dashboard/        giao diện Streamlit (client của governance-api)
simulator/        HỆ SINH THÁI – bộ giả lập bệnh viện: vài phút một lần vài viện gửi đợt mới (thỉnh thoảng kèm lỗi,
                  rồi gửi lại bản đúng), mỗi viện một tài khoản; chỉ ghi tệp
orchestration/    DAG Airflow (mỗi bước pipeline một task) + ảnh Airflow; script khởi tạo MinIO (bucket, tài khoản viện)
run_demo.py       chạy toàn bộ kịch bản demo bằng một lệnh
run_eval.py       đo số liệu đánh giá (dùng cho báo cáo)
*/tests/          kiểm thử (pytest)
```

---

## 3. Cài đặt

Cần **Python 3.12+** và **Java 17+** (Spark chạy trên JVM; Ubuntu: `sudo apt install openjdk-17-jre-headless`).

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt    # có pyspark 4.2.0 + delta-spark 4.4.1
```

Lần đầu khởi động Spark sẽ tải jar Delta Lake (khoảng 90 MB) và OpenLineage (`io.openlineage:openlineage-spark_2.13:1.55.0`,
44 MB) từ Maven, lưu ở `~/.ivy2.5.2`, cần mạng một lần. Không tải được jar OpenLineage (mất mạng) thì pipeline vẫn chạy:
lineage giữa các tầng dùng danh sách viết tay, in cảnh báo và ghi vi phạm `LINEAGE_FALLBACK` (xem mục 6.1).
Đã chạy thử với Java 17 (trong ảnh Docker) và Java 25, Python 3.12 và 3.13.

**RAM:** chạy demo đầy đủ (eICU + Challenge 2012) cần khoảng **4 GB** trống (đo được 3,7 GB), chủ yếu là JVM của
Spark (driver mặc định 2g). Máy ít RAM thì đặt `SPARK_DRIVER_MEMORY=1g` (giảm khoảng 1 GB, demo vẫn chạy hết) hoặc
giảm số core, ví dụ `SPARK_MASTER=local[4]`.

**Dữ liệu:** tải eICU-CRD Demo tại https://physionet.org/content/eicu-crd-demo/2.0.1/, giải nén
`patient.csv.gz`, `lab.csv.gz`, `vitalPeriodic.csv.gz` và đặt vào `data/01_landing/`:

```
data/01_landing/patient.csv
data/01_landing/lab.csv
data/01_landing/vitalPeriodic.csv
```

**Nguồn thứ hai (không bắt buộc, nên có để demo nguồn không đồng nhất):** tải 2 file của
[PhysioNet/CinC Challenge 2012](https://physionet.org/content/challenge-2012/1.0.0/) (giấy phép ODC-By 1.0,
không cần đăng ký), KHÔNG cần giải nén:

```bash
mkdir -p data/01_landing/challenge2012 && cd data/01_landing/challenge2012
curl -LO https://physionet.org/files/challenge-2012/1.0.0/set-a.tar.gz
curl -LO https://physionet.org/files/challenge-2012/1.0.0/Outcomes-a.txt
```

Chưa có hai file này thì pipeline vẫn chạy với riêng eICU (bộ giả lập báo "Bỏ qua nguồn challenge2012").

**Bảng APACHE (không bắt buộc, cần cho cột `gcs` của bảng `ai_ready_encounters`):** cùng bộ eICU-CRD Demo,
không cần đăng ký:

```bash
cd data/01_landing
curl -LO https://physionet.org/files/eicu-crd-demo/2.0.1/apacheApsVar.csv.gz && gunzip apacheApsVar.csv.gz
```

Chưa có file này thì pipeline vẫn chạy, cột `gcs` của phần eICU để trống.

Thư mục `data/` không được commit (xem `.gitignore`). Khi dùng dữ liệu, ghi nguồn theo giấy phép: eICU-CRD Demo
(ODbL 1.0), Challenge 2012 (ODC-By 1.0).

---

### 3.1. Kho dữ liệu MinIO + Delta Lake

Ba tầng **raw** (CSV), **standardized** và **AI-ready** (bảng Delta Lake) nằm trong bucket `lakehouse` của
**MinIO** (kho đối tượng tương thích S3). Không có Hadoop / HDFS: Spark chỉ dùng jar `hadoop-aws` làm thư viện client
S3 (`s3a://`); dashboard và `read_table` đọc Delta bằng thư viện `deltalake` (không cần Java). Đầu vào
`data/01_landing`, `data/02_staging` vẫn nằm trên đĩa. Cạnh ba tầng, bucket có thêm **vùng landing** (`landing/`) giữ tệp
gốc của nguồn khác định dạng (mục 1.2); chạy `LAKE_URI=local` thì là `data/landing/`. Mọi truy cập file đi qua lớp `lake/`.

```bash
cp .env.example .env                 # tài khoản MinIO, LAKE_URI, S3_ENDPOINT
docker compose up -d minio           # API :9000, giao diện web http://localhost:9001 (minioadmin / minioadmin)
set -a; source .env; set +a          # chạy pipeline từ máy: nạp biến môi trường
python run_demo.py --reset           # bucket được tạo tự động
```

Không đặt `LAKE_URI` thì mặc định là MinIO `s3://lakehouse` (endpoint `http://localhost:9000`, tài khoản
`minioadmin`), nên phải bật `docker compose up -d minio minio-init` trước khi chạy. Đặt `LAKE_URI=local` để dữ liệu
nằm trong `data/raw`, `data/standardized`, `data/ai_ready` (kiểm thử luôn chạy ở chế độ này). Lần đầu chạy với MinIO, Spark tải thêm jar `hadoop-aws` + AWS SDK (khoảng 40 MB).

## 4. Chạy

### 4.1. Demo một lệnh

```bash
python run_demo.py --reset            # 186 viện eICU + Challenge 2012, khoảng 10 phút
python run_demo.py --reset --top 3    # chạy nhanh với 3 viện eICU đông bệnh nhân nhất (+ Challenge 2012 nếu có)
```

Chạy các kịch bản 1, 1b, 2–9 và in ✅ / ❌ cho từng kịch bản:

1. Dữ liệu thật của 187 nguồn gửi đi qua 3 tầng. Các lô kém chất lượng **có sẵn** trong eICU bị chặn đúng lô
   (6 lô vital: viện 246 thiếu 64–100% nhịp tim, 3 lô có nhiều nhịp tim < 20); 6.520 bệnh nhân lên AI-ready
   (2.520 eICU + 4.000 Challenge 2012).
   **1b.** Nguồn không đồng nhất: Challenge 2012 (dạng dài, giới tính 0/1, -1 là thiếu, thời gian hh:mm) gửi tệp gốc
   vào vùng landing, bước đầu của pipeline chuyển về lược đồ chuẩn theo `sources/challenge2012.yaml`; lineage đi từ tham số gốc
   (`nguon_challenge2012.Weight → raw_patient_hospital_c2012.admissionweight → … → ai_ready_encounters.weight_kg`);
   cảnh báo `SEMANTIC_MISMATCH` vì nhãn của nguồn này là tử vong trong **bệnh viện**, không phải lúc ra ICU
   (ảnh hưởng cột `unitdischargestatus` của `ai_ready_encounters`), và vì `SaO2`
   của nguồn này là khí máu động mạch, còn hợp đồng định nghĩa `sao2` là SpO2 đo qua da (ảnh hưởng cột `sao2` của
   `ai_ready_vitals`).
2. Viện 123 (đông bệnh nhân thứ 2 của eICU) đổi tên cột `admissionweight → weight` ở đợt 3: bị chặn, chỉ ra bảng
   `ai_ready_encounters` bị ảnh hưởng, audit có dòng BLOCKED, provenance ghi lô BLOCKED (lab / vital cùng đợt SKIPPED).
3. Kỹ sư dữ liệu **duyệt** thay đổi đó (`weight` chính là `admissionweight`) → chạy lại → lô qua cổng mà bệnh viện
   không phải gửi lại; vi phạm của kịch bản 2 chuyển RESOLVED; provenance của lô ghi ánh xạ đã duyệt; lineage có cạnh
   từ cột `weight`.
4. Nhà nghiên cứu đọc bảng raw bị từ chối (DENIED); chuyên viên phân tích đọc standardized nhưng cột
   `patient_id` bị ẩn.
5. Truy ngược bảng AI-ready về 2.238 lô nguồn của 187 nguồn gửi (kèm checksum); một job Spark ngoài pipeline ghi đè
   bảng standardized → tạo AI-ready bị chặn; lịch sử phiên bản Delta; phiên bản cũ vẫn kiểm tra được nhờ time travel.
6. Sổ audit toàn vẹn; sửa một dòng trên bản sao DB → bị phát hiện.
7. Pipeline đổi code (giả lập lỗi: chuẩn hóa cân nặng sang pound). Dữ liệu sai vẫn gần như nằm trong khoảng hợp lý
   nên cổng hợp đồng không chặn; bộ phát hiện lệch đầu ra thấy cùng đầu vào mà cân nặng trung bình +120% → chặn
   (`PIPELINE_OUTPUT_DRIFT`), tầng AI-ready giữ nguyên; sửa code chạy lại → vi phạm RESOLVED.
8. Ba bảng AI-ready tổng quát: đúng hợp đồng (không gom đặc trưng, không định nghĩa nhãn), nhà nghiên cứu đọc qua
   lớp phân quyền; truy được lô nguồn và lineage của GCS (bảng APACHE của eICU, tham số `GCS` gốc của Challenge 2012).
   Hệ thống dừng ở tầng AI-ready, không huấn luyện mô hình.

9. **gate3 – AI readiness**: báo cáo kiểm tra mức bộ dữ liệu + datasheet của hai bảng AI-ready (dữ liệu thật qua
   cổng, kèm cảnh báo: 5 lượt chết ở ICU nhưng ra viện còn sống, 416 người eICU nằm ICU nhiều lượt,
   k-anonymity ...; GCS của hai nguồn khác định nghĩa được khai báo ở sổ nguồn -> SEMANTIC_MISMATCH).
   Viện hạng 1 gửi glucose theo mmol/L ở đợt 3: giá trị vẫn hợp lệ từng dòng nên gate1 / gate2 cho qua, gate3 chặn
   (`DISTRIBUTION_INCONSISTENCY` ghi một lần vào `standardized_labs`, chỉ ra đúng lô và hai bảng AI-ready bị ảnh
   hưởng), tầng AI-ready giữ phiên bản sạch; viện gửi lại -> RESOLVED.

`--reset` xóa `metadata.db` cũ trước khi chạy. **Cần `--reset` sau khi cập nhật lên phiên bản có gate3 / person_hash**:
`standardized_patients` có thêm cột `person_id` và hai bảng AI-ready có thêm `person_hash` (mã NGƯỜI giả danh, để chia train / test theo người), DB cũ sẽ coi đó là đầu ra lệch do code đổi (`PIPELINE_OUTPUT_DRIFT`). Bỏ `--reset` thì chạy tiếp trên DB hiện có.
Trong lúc chạy, giao diện Spark ở http://localhost:4040.

### 4.2. Chạy từng bước

```bash
python -m pipeline.split_hospitals        # data/01_landing -> data/02_staging (--top k: chỉ k viện)
python -m pipeline.ingest_raw             # chia 3 đợt -> raw trên MinIO, đăng ký catalog
python -c "from simulator.tep_goc import nap_demo; nap_demo()"   # Challenge 2012: gửi tệp gốc, 3 đợt, vào vùng landing
python -m pipeline.chuyen_doi_nguon       # xem các đợt tệp gốc đang chờ (run_pipeline sẽ chuyển đổi)
python -m pipeline.standardize            # raw -> standardized (Spark + Delta)
python -m pipeline.build_ai_ready         # standardized -> ai_ready (Spark + Delta)

# Gây lỗi giả lập cho đợt 3 rồi chạy lại standardize để xem bị chặn
python -m pipeline.inject_errors --loi doi_ten               # doi_ten | doi_kieu | xoa_cot | nhip_tim_500 | thieu_can_nang | glucose_mmol
python -m pipeline.inject_errors --loi xoa_cot --vien 264    # chỉ định viện
python -m pipeline.inject_errors --sua-lai --vien 123        # khôi phục đợt 3 của viện 123

# Lỗi do PIPELINE (code biến đổi sai, dữ liệu nguồn đúng): can_nang_pound | dao_nhan_ra_vien
PIPELINE_LOI_GIA_LAP=can_nang_pound python -m pipeline.standardize       # bị chặn: PIPELINE_OUTPUT_DRIFT
# Đổi CÔNG THỨC (BMI không dùng chiều cao): số liệu vẫn trông bình thường, lineage tự động bắt được
PIPELINE_LOI_GIA_LAP=bmi_bo_chieu_cao python -m pipeline.build_ai_ready  # INFO LINEAGE_CHANGED: bớt height_cm -> bmi
python -m governance.pipeline_drift --duyet <phiên bản code> --nguoi engineer_alice --ly-do "cố ý đổi đầu ra"
```

Duyệt phiên bản code cũng làm được trên dashboard: trang **Sự cố & vi phạm** → tab *Duyệt thay đổi code* (xem mục "Khi có
vi phạm BREAKING").

Duyệt đổi tên cột (thay cho việc bắt bệnh viện gửi lại): trên dashboard, trang **Vi phạm** → "Duyệt thay đổi
schema", hoặc từ code:

```python
from governance_client import ket_noi
from governance_client.cong import approve_rename

phien = ket_noi.dang_nhap("engineer_alice", "<mật khẩu>")     # người duyệt lấy từ token, ghi audit
with ket_noi.voi_token(phien["token"]):
    approve_rename("engineer_alice", "raw_patient_hospital_123", "weight", "admissionweight", "đổi tên hợp lệ")
```

Xem nhanh từ dòng lệnh (công cụ quản trị phía NỀN TẢNG, chạy nơi có metadata DB – trong Docker:
`docker compose exec governance-api python -m ...`):

```bash
python -m governance.violation_engine     # thống kê vi phạm
python -m governance.provenance           # cây nguồn gốc của bảng AI-ready mới nhất + kiểm tra checksum
python -m catalog_access.access           # thử phân quyền
python -m governance.sources              # sổ đăng ký nguồn và ánh xạ về schema chuẩn
```

### 4.3. Dashboard

```bash
streamlit run dashboard/app.py            # http://localhost:8501
```

Đăng nhập bằng tài khoản + mật khẩu (mỗi lần đăng nhập, đúng hay sai, đều ghi vào sổ audit). Tài khoản demo:

| Tài khoản | Mật khẩu | Vai trò |
|---|---|---|
| `engineer_alice` | `alice@2026` | Kỹ sư dữ liệu (xem mọi tầng, sổ audit, duyệt đổi tên cột) |
| `analyst_dave` | `dave@2026` | Chuyên viên phân tích (cột định danh bị ẩn) |
| `researcher_bob` | `bob@2026` | Nhà nghiên cứu (chỉ tầng AI-ready) |
| `guest_charlie` | `charlie@2026` | Khách (chỉ catalog) |

Đây là mật khẩu demo, **đổi khi triển khai thật**: đăng nhập bằng `engineer_alice`, vào trang **Cấu hình →
Phân quyền → Người dùng**, đặt lại mật khẩu từng tài khoản.
Dashboard nhiều trang (`st.navigation`, mã ở `dashboard/app_pages/`), mỗi trang trả lời câu hỏi của một nhóm người xem;
menu hiện theo vai trò (khách chỉ thấy Tổng quan, Danh mục, Quyền của tôi; chỉ kỹ sư thấy Nhật ký audit và Cấu hình):

| Trang | Trả lời câu hỏi |
|---|---|
| Tổng quan | Hệ thống có ổn không? Dữ liệu AI-ready dùng được chưa? Việc gì cần xử lý (kèm cách xử lý)? Biểu đồ lỗi chặn theo lần chạy và sự cố đang mở theo loại |
| Demo trực tiếp (chỉ kỹ sư) | Chọn một tình huống lỗi (đổi tên cột, xóa cột, sai kiểu, giá trị phi lý, thiếu giá trị, sai đơn vị đo) → làm hỏng đợt 3 của một viện → chạy pipeline ở nền → xem lỗi bị chặn ở cổng nào, bảng AI nào được bảo vệ → khôi phục dữ liệu gốc. Có kịch bản trình bày 5 phút |
| Dữ liệu AI-ready | Bảng có qua gate3 không, cần lưu ý gì khi dùng (danh tính, học máy), nhãn theo nhóm, datasheet (tải JSON) |
| Danh mục dữ liệu | Có những bảng nào, của ai, hợp đồng nào, cột nào nhạy cảm, cấu trúc thực tế; tab *Nguồn và ánh xạ*: tham số gốc → cột chuẩn, cách đổi giá trị, cột khác nghĩa, các đợt gửi tệp gốc kèm trạng thái chuyển đổi |
| Quyền của tôi | Tôi được đọc tầng nào, cột nào bị ẩn; đọc thử một bảng qua lớp phân quyền |
| Sự cố & vi phạm | Cái gì đang hỏng (gom theo loại, kèm việc cần làm), ở viện / lô nào, ảnh hưởng bảng AI nào; duyệt đổi tên cột, duyệt thay đổi code |
| Nguồn gốc (lineage) | Một biến AI-ready đến từ đâu (sơ đồ Graphviz); một cột nguồn hỏng thì ảnh hưởng gì |
| Lịch sử tạo dữ liệu | Bảng tạo khi nào, từ bao nhiêu lô / viện, kiểm tra checksum, time travel Delta, các lần chạy; các đợt bệnh viện đã gửi kèm kết quả cổng (chỉ kỹ sư) |
| Nhật ký audit | Sổ có toàn vẹn không, ai đã làm gì |
| Cấu hình | Sửa hợp đồng, sổ nguồn, phân quyền có phiên bản (kiểm tra, so sánh, khôi phục); quản lý tài khoản (chỉ kỹ sư dữ liệu) |

Thanh bên của mọi trang báo pipeline đang chạy hay đang nghỉ (tự làm mới 3 giây một lần, kể cả lần chạy từ lịch /
dòng lệnh); chạy xong thì trang tự tải lại số liệu. Pipeline khởi động từ trang Demo chạy trong tiến trình con
(`python -m pipeline.run_pipeline`), trạng thái và nhật ký ghi ở `.dashboard/` (`DASHBOARD_STATE_DIR`).
Giao diện dùng theme ở `.streamlit/config.toml` (font Be Vietnam Pro, icon Material Symbols); chạy lệnh từ gốc repo.
Trang **Truy cập dữ liệu** đọc bảng thật qua `read_table` nên kết quả (được phép / bị từ chối / bị ẩn cột)
và dòng audit giống hệt khi đọc từ code. Dashboard đọc bảng Delta bằng thư viện `deltalake`, không cần Java.

### 4.4. Đánh giá

```bash
python run_eval.py                        # đầy đủ (API trong tiến trình, khoảng 1,5 giờ vì E3 đo 3 lần mỗi phép)
python run_eval.py --nhanh                # bỏ phép đo theo số core / số viện
python run_eval.py --out ket_qua_eval     # ghi thêm CSV + tong_hop.json
python run_eval.py --api-rieng postgresql://gov:gov@127.0.0.1:55432/postgres --out ket_qua_eval
                                          # API chạy tiến trình riêng trên PostgreSQL, OpenLineage gửi qua http
```

Mỗi môi trường đánh giá dùng một tiền tố riêng `danh_gia/<mã>` trong bucket MinIO (xóa khi xong) và DB tạm, không đụng
dữ liệu demo hay `metadata.db` thật.

### 4.5. Chạy định kỳ (vận hành)

Pipeline vận hành chạy một lệnh: raw -> standardized -> AI-ready trong **một** lần chạy, và chỉ chạy khi có việc:
file raw mới (đường dẫn chưa từng thấy) hoặc bị sửa (checksum khác lần ghi trước của chính file đó), code pipeline hoặc sổ nguồn đổi, **hợp đồng dữ liệu đổi** (phiên bản
cấu hình = băm nội dung `contracts/*.yaml` khác lần chạy trước; lý do ghi rõ tệp nào đổi), vừa duyệt đổi
tên cột, vừa duyệt đúng phiên bản code của lần chạy trước, hoặc có tệp gốc chờ chuyển đổi trong vùng landing. Cuối mỗi lần chạy, catalog được đối chiếu với kho lưu trữ: bảng / thư mục có trong kho mà không có trong
catalog → WARNING `UNREGISTERED_DATASET` (`governance/catalog_reconcile.py`, chạy riêng: `python -m governance.catalog_reconcile`). Có khóa (`PIPELINE_LOCK_FILE`, mặc định `.pipeline.lock`) nên hai lần chạy không chồng nhau.

```bash
python -m pipeline.run_pipeline --chi-kiem-tra     # có việc không? mã thoát 0 = có, 99 = không
python -m pipeline.run_pipeline --chi-khi-co-moi   # chạy nếu có việc
python -m pipeline.lich_chay --moi-phut 15         # tự kiểm tra 15 phút một lần (Ctrl+C để dừng)
```

Ba cách lập lịch, chọn một:

| Cách | Lệnh / cấu hình |
|---|---|
| Bộ lập lịch có sẵn (Docker) | `docker compose --profile scheduler up -d scheduler` (đổi chu kỳ: `LICH_MOI_PHUT=5`) |
| cron | `*/15 * * * * cd /đường/dẫn/repo && .venv/bin/python -m pipeline.run_pipeline --chi-khi-co-moi >> logs/pipeline.log 2>&1` |
| Airflow (Docker) | `docker compose --profile airflow up -d` – xem mục 5.1 |

Mã thoát của `run_pipeline`: 0 thành công / một phần bị chặn / không có việc, 1 bị chặn hoàn toàn, 2 lỗi. Mỗi lần
chạy hiện trên dashboard (Lịch sử tạo dữ liệu) với mô tả "chạy theo lịch: <lý do>".

**Chạy từng bước** (dùng cho Airflow, mỗi bước một tiến trình, chung một `run_id`):

```bash
python -m pipeline.run_pipeline --chi-kiem-tra             # cảm biến: 0 có việc, 99 không có việc
RUN_ID=$(python -m pipeline.tung_buoc bat-dau --ghi-chu "thử" | tail -1)  # mở lần chạy (99 nếu lần chạy khác còn dở)
python -m pipeline.tung_buoc chuyen-doi  --run-id $RUN_ID  # tệp gốc trong vùng landing -> raw
python -m pipeline.tung_buoc standardize --run-id $RUN_ID  # raw -> standardized (gate1 + gate2)
python -m pipeline.tung_buoc ai-ready    --run-id $RUN_ID  # standardized -> AI-ready (gate3)
python -m pipeline.tung_buoc hoan-tat    --run-id $RUN_ID  # lineage, đối chiếu catalog, đóng vi phạm đã hết
python -m pipeline.tung_buoc ket-thuc    --run-id $RUN_ID  # chốt trạng thái (bước trước lỗi -> FAILED)
python -m pipeline.tung_buoc tom-tat                       # tóm tắt vi phạm đang mở
```

### 4.6. Kiểm thử

```bash
pytest                    # toàn bộ (test Spark mất vài phút)
pytest -m "not spark"     # chỉ các test không cần Spark (vài giây)
pytest governance_api     # API: xác thực, quyền theo loại thao tác, danh tính từ token, OpenLineage, cấu hình

# Chạy lại các test của nền tảng trên PostgreSQL (mỗi test một schema riêng)
TEST_PG_URL=postgresql://gov:gov@localhost:5432/governance pytest -m "not spark"
```

Test dùng DB tạm, khóa tạm và dữ liệu giả, không cần dữ liệu thật (riêng `governance/tests/test_real_data.py`
tự bỏ qua nếu chưa có `data/02_staging`). Máy chưa có Java / pyspark thì test Spark tự bỏ qua.

---

## 5. Triển khai bằng Docker (nền tảng + cụm Spark)

Hai chế độ, **không chạy cùng lúc** (cùng ghi một kho, một metadata DB):

| Chế độ | Dùng khi | Dịch vụ |
|---|---|---|
| Vận hành liên tục (mục 5.1) | xem dữ liệu chảy: bệnh viện gửi, pipeline định kỳ, vi phạm mở rồi tự đóng | `hospital-simulator` + `airflow` (hoặc `scheduler`) |
| Kịch bản có kiểm soát | thuyết trình từng bước lặp lại được, đo số liệu cho báo cáo | container `pipeline`: `run_demo.py`, `run_eval.py` |

```bash
cp .env.example .env      # đặt GOVERNANCE_SERVICE_TOKEN, mật khẩu PostgreSQL / MinIO
CODE_VERSION=$(git describe --always --dirty) docker compose build

# Nền tảng quản trị: PostgreSQL + governance-api (http://localhost:8000/docs) + dashboard
docker compose up -d metadata-db governance-api dashboard

# a) Spark chạy ngay trong container pipeline (local[*]), gọi governance-api qua mạng
docker compose run --rm pipeline                         # = python run_demo.py

# b) Spark chạy trên cụm: 1 master + 2 worker
docker compose --profile cluster up -d                   # giao diện master: http://localhost:8080
docker compose run --rm -e SPARK_MASTER=spark://spark-master:7077 pipeline
docker compose --profile cluster down

docker compose run --rm -e GOVERNANCE_API_URL= pipeline python run_eval.py   # đánh giá (API trong tiến trình, DB tạm)
```

- `metadata-db` không mở cổng ra máy: chỉ `governance-api` đọc / ghi metadata. Pipeline, bộ lập lịch, dashboard
  chỉ biết địa chỉ API (`GOVERNANCE_API_URL=http://governance-api:8000`).
- Khóa sổ audit và khóa ký token nằm trong volume `api-state` của API; khóa giả danh bệnh nhân nằm trong volume
  `state` của phía pipeline (giả danh làm ngay trong Spark, nền tảng không cần khóa này).

- Mọi container dùng **một ảnh** (Spark 4.2.0, Delta Lake 4.4.1, Java 17, Python 3.12) nên các node giống hệt nhau;
  jar Delta Lake được tải sẵn vào ảnh.
- `data/` của máy (chỉ chứa dữ liệu đầu vào `01_landing`, `02_staging`) được gắn vào mọi container ở `/app/data`;
  ba tầng raw / standardized / ai_ready nằm trên MinIO (`LAKE_URI=s3://lakehouse`, endpoint `http://minio:9000`).
- Bộ nhớ / số core mỗi worker: `SPARK_WORKER_MEMORY` (mặc định 1g), `SPARK_WORKER_CORES` (mặc định 2).
- Container chạy bằng người dùng thường (uid 1000).
- Chạy trong container chậm hơn chạy thẳng trên máy, khoảng gấp đôi (đo trên cùng laptop 12 core).

### 5.1. Vận hành liên tục: bệnh viện gửi dữ liệu + Airflow

```bash
docker compose up -d                                          # nền tảng + MinIO (+ minio-init) + dashboard
docker compose --profile simulator --profile airflow up -d    # bệnh viện gửi liên tục + Airflow
docker compose logs -f hospital-simulator                     # viện nào gửi đợt nào, đợt nào kèm lỗi
```

- **minio-init** (một lần): tạo bucket `lakehouse` và tài khoản kho `HOSPITAL_S3_ACCESS_KEY` với chính sách
  `chi-ghi-raw` – chỉ `PutObject` vào `lakehouse/raw/*` và `lakehouse/landing/*`, không đọc, không ghi tầng khác. Nâng
  cấp từ bản cũ: chạy lại `docker compose up -d minio-init` để tài khoản này được ghi vùng landing.
- **chuan-bi-staging** (một lần): tách `data/01_landing` theo bệnh viện vào `data/02_staging` – nguồn dữ liệu của
  bộ giả lập (Challenge 2012 không qua bước này: bộ giả lập đọc thẳng bộ tải về và gửi tệp gốc).
- **cap-token-benh-vien** (một lần, phía nền tảng): ký token cho tài khoản `benh_vien_<mã>` của mọi viện (trong staging và
  trong sổ nguồn) bằng khóa của governance-api, ghi vào volume `hospital-credentials` (bộ giả lập chỉ đọc). Chạy tay:
  `python -m governance_api.cap_token_benh_vien --ra benh_vien.json [--vien 146 167] [--ngay 30]`.
- **hospital-simulator**: mỗi `SIMULATOR_MOI_PHUT` phút, `SIMULATOR_SO_VIEN` viện ngẫu nhiên gửi đợt mới (5–15
  bệnh nhân tiếp theo của viện, kèm lab / sinh hiệu) vào `raw/hospital_<mã>/<thời điểm gửi>/`. Với xác suất
  `SIMULATOR_TY_LE_LOI` đợt bị làm hỏng bằng một lỗi của `pipeline/inject_errors.py` (đổi tên cột, đổi kiểu, xóa
  cột, nhịp tim 500, thiếu cân nặng, glucose sai đơn vị); 1–3 nhịp sau viện **gửi lại bản đúng** vào cùng thư mục
  (audit `resubmit:raw`). Viện `c2012` gửi tệp gốc vào `landing/hospital_c2012/<thời điểm gửi>/`, các lỗi trên được gây
  ngay trong tệp gốc (`simulator/tep_goc.py`), thêm một lỗi riêng: tệp `tar.gz` bị cắt cụt. Lỗi đổi kiểu và tệp cắt cụt bị
  bắt ở bước chuyển đổi (đợt `FAILED`), các lỗi còn lại đi tới cổng như ở eICU. Không có token dịch vụ, không có tài khoản quản trị kho. Trạng thái (đã gửi tới bệnh nhân
  nào, đợt nào chờ gửi lại) nằm trong volume `simulator-state`, khởi động lại vẫn chạy tiếp. Chạy trên máy:
  `python -m simulator --chuan-bi --moi-phut 1 --so-nhip 5`.
- **airflow** (http://localhost:8088, demo không cần đăng nhập): DAG `clinical_data_gov_pipeline`, lịch
  `AIRFLOW_LICH` (mặc định 5 phút), không chạy bù, một lần chạy một lúc:

  ```
  kiem_tra_co_viec ─► bat_dau_lan_chay ─► chuyen_doi_nguon ─► raw_sang_standardized ─► standardized_sang_ai_ready
     (không có việc: skipped)                                                                    │
                            tom_tat_vi_pham ◄─ ket_thuc_lan_chay (luôn chạy) ◄─ hoan_tat ◄───────┘
  ```

  Mỗi task là một lệnh `pipeline.tung_buoc` trong venv riêng của pipeline trong ảnh Airflow
  (`orchestration/airflow/Dockerfile`), gọi nền tảng qua governance-api bằng token dịch vụ.
- Trên dashboard: lần chạy mới hiện ở *Lịch sử*, đợt lỗi bị chặn ở cổng và mở vi phạm ở *Sự cố*; khi viện gửi lại
  bản đúng, lần chạy sau nhận đợt đó và vi phạm tự chuyển `RESOLVED`. *Audit* ghi từng lần gửi của từng viện.
- Không cần giao diện Airflow: thay `--profile airflow` bằng `--profile scheduler` (một lệnh `--chi-khi-co-moi`
  định kỳ). Đừng bật cả hai.
- Muốn quay lại kịch bản có kiểm soát: `docker compose --profile simulator --profile airflow stop`, rồi
  `docker compose run --rm pipeline`.

---

## 6. Cấu hình

### 6.1. Biến môi trường

| Biến | Ý nghĩa | Mặc định |
|---|---|---|
| `SPARK_MASTER` | `local[*]` (một máy) hoặc `spark://<master>:7077` (cụm) | `local[*]` |
| `SPARK_DRIVER_MEMORY` / `SPARK_EXECUTOR_MEMORY` | bộ nhớ driver / executor | `2g` / `1g` |
| `SPARK_SHUFFLE_PARTITIONS` | số phân vùng khi groupBy / join | `8` |
| `SPARK_UI` | `1` bật giao diện Spark ở cổng 4040, `0` tắt | `1` |
| `SPARK_DRIVER_HOST` | địa chỉ driver cho executor gọi lại khi chạy cụm (`auto` = IP máy) | – |
| `OPENLINEAGE_ENABLED` | `1` gắn listener OpenLineage: lineage giữa các tầng thu tự động từ Spark; `0` tắt, dùng danh sách viết tay (cảnh báo `LINEAGE_FALLBACK`) | `1` |
| `GOVERNANCE_API_URL` | địa chỉ governance-api; không đặt → API chạy trong tiến trình trên metadata DB cục bộ | rỗng |
| `GOVERNANCE_SERVICE_TOKEN` | token dịch vụ của pipeline / bộ lập lịch / Spark OpenLineage (đặt giống nhau ở API và bên gọi) | rỗng |
| `GOVERNANCE_API_SECRET` / `GOVERNANCE_API_KEY_FILE` | khóa ký token đăng nhập của API / file khóa | `.secrets/api_session.key` |
| `OPENLINEAGE_DIR` | thư mục nhận sự kiện OpenLineage khi không có API ở xa (file transport); có `GOVERNANCE_API_URL` thì Spark gửi http thẳng tới API | `.lineage/` ở gốc repo |
| `OPENLINEAGE_CHO_GIAY` | số giây tối đa chờ sự kiện của một lệnh ghi (listener gửi bất đồng bộ); hết giờ → dùng danh sách viết tay cho bảng đó | `60` |
| `CLINICAL_GOV_DB` | metadata DB của nền tảng: đường dẫn SQLite hoặc `postgresql://...` (chỉ governance-api dùng) | `metadata.db` ở gốc repo |
| `PATIENT_HASH_SECRET` / `PATIENT_HASH_KEY_FILE` | Khóa HMAC giả danh (≥ 16 ký tự) / file khóa | `.secrets/patient_hash.key` |
| `AUDIT_LOG_SECRET` / `AUDIT_LOG_KEY_FILE` | Khóa HMAC sổ audit (≥ 16 ký tự) / file khóa | `.secrets/audit_log.key` |
| `CONTRACTS_DIR` / `SOURCES_DIR` / `POLICIES_FILE` | Đọc cấu hình thẳng từ tệp thay vì kho cấu hình trong DB (test dùng bản tạm) | rỗng |
| `PIPELINE_LOCK_FILE` | Tệp khóa để hai lần chạy pipeline không chồng nhau | `.pipeline.lock` ở gốc repo |
| `DASHBOARD_STATE_DIR` | Trạng thái / nhật ký của lần chạy khởi động từ trang Demo | `.dashboard/` |
| `CODE_VERSION` | Phiên bản code khi không có git (luôn kèm băm nội dung mã nguồn pipeline) | rỗng |
| `HOSPITAL_S3_ACCESS_KEY` / `HOSPITAL_S3_SECRET_KEY` | tài khoản MinIO của bệnh viện (chỉ ghi `raw/`, `landing/`), minio-init tạo | `benh-vien` / `doi-mat-khau-benh-vien` |
| `HOSPITAL_TOKENS_FILE` | tệp JSON `{mã viện: token}` của bộ giả lập; không đặt + API trong tiến trình → tự ký | rỗng |
| `SIMULATOR_MOI_PHUT` / `SIMULATOR_SO_VIEN` / `SIMULATOR_TY_LE_LOI` | chu kỳ gửi / số viện mỗi nhịp / xác suất đợt kèm lỗi | `3` / `3` / `0.15` |
| `SIMULATOR_STATE_FILE` | trạng thái bộ giả lập | `.simulator/trang_thai.json` |
| `AIRFLOW_LICH` / `AIRFLOW_DB_PASSWORD` | lịch cron của DAG / mật khẩu Postgres riêng của Airflow | `*/5 * * * *` / `airflow` |
| `PIPELINE_LOI_GIA_LAP` | Giả lập lỗi pipeline cho một lần chạy: `can_nang_pound`, `dao_nhan_ra_vien`; đổi công thức: `bmi_bo_chieu_cao` | rỗng |

Chưa có file khóa thì hệ thống tự sinh khóa ngẫu nhiên 256 bit (quyền 600). Thư mục `.secrets/`
nằm trong `.gitignore`, **không commit**.

**Kho cấu hình có phiên bản.** Hợp đồng (`contracts/*.yaml`), sổ nguồn (`sources/*.yaml`) và phân quyền
(`catalog_access/policies.yaml`) được nạp vào metadata DB ở lần khởi tạo đầu tiên; từ đó nguồn sự thật là DB, mỗi
lần sửa là một phiên bản mới (ai sửa, lúc nào, lý do, băm nội dung), lần chạy pipeline ghi lại phiên bản cấu hình
đã dùng. Tệp YAML trong repo chỉ là **cấu hình mặc định** cho lần khởi tạo đầu tiên.

Sửa cấu hình trên **trang Cấu hình** của dashboard (chỉ vai trò `data_engineer`):

- chọn loại (hợp đồng, sổ nguồn, phân quyền) và tài liệu, xem bản hiện hành kèm phiên bản, người sửa, thời điểm;
- sửa trong ô YAML, bấm **Kiểm tra** để báo lỗi cú pháp hoặc thiếu trường trước khi lưu (cùng bước kiểm tra lúc lưu);
- **Lưu** kèm lý do; lưu hợp đồng thì trang nhắc lần chạy pipeline sau sẽ dựng lại toàn bộ;
- **Lịch sử và so sánh**: so hai phiên bản (dòng thêm / bớt), khôi phục một bản cũ (lưu nội dung cũ thành phiên bản
  mới, lịch sử không mất);
- phân quyền: thêm tài khoản, đổi vai trò, đặt lại mật khẩu, xóa tài khoản bằng form. Mật khẩu băm không bao giờ gửi
  về trình duyệt; máy chủ tự băm và giữ nguyên mật khẩu khi lưu YAML vai trò. Không lưu được bản phân quyền làm mất
  hết tài khoản `data_engineer` có mật khẩu.

Các thao tác này là `config.*` của governance-api (`governance/config_admin.py`), ghi sổ audit kể cả khi bị từ chối.
Dòng lệnh vẫn dùng được cho việc hàng loạt:

```bash
python -m governance.config_store nap contracts          # nạp lại contracts/*.yaml thành phiên bản mới (tệp đổi)
python -m governance.config_store xem contracts          # phiên bản hiện hành
```

### 6.2. Phân quyền – `catalog_access/policies.yaml`

| Vai trò | raw | standardized | ai_ready | Cột nhạy cảm | Sổ audit |
|---|---|---|---|---|---|
| `data_engineer` (Kỹ sư dữ liệu) | đọc + ghi | đọc + ghi | đọc + ghi | thấy | xem |
| `analyst` (Chuyên viên phân tích) | ⛔ | đọc | đọc | **bị ẩn** | ⛔ |
| `researcher` (Nhà nghiên cứu) | ⛔ | ⛔ | đọc | bị ẩn | ⛔ |
| `guest` (Khách) | ⛔ | ⛔ | ⛔ | – | ⛔ |
| `hospital_submitter` (Bệnh viện gửi dữ liệu) | **chỉ ghi, chỉ của viện mình** | ⛔ | ⛔ | – | ⛔ |

Tài khoản bệnh viện không cần liệt kê từng người: mục `user_patterns` gán `benh_vien_*` → `hospital_submitter`, và
quy tắc `own_hospital_only` chỉ cho `benh_vien_146` ghi bảng có đuôi `_hospital_146` (không phải `_hospital_1460`).

Thêm người dùng, đổi vai trò, đặt lại mật khẩu: trang **Cấu hình → Phân quyền → Người dùng**. Vai trò chỉ tra theo tài
khoản trong `users`: gõ tên vai trò (ví dụ `data_engineer`) không được nhận quyền của vai trò đó. Người không có
trong danh sách nhận `default_role: guest` (mặc định từ chối). Pipeline chạy bằng tài khoản `pipeline_service`
(không có mật khẩu nên không đăng nhập dashboard được).

### 6.3. Hợp đồng dữ liệu – `contracts/*.yaml`

Mỗi file áp dụng cho một hoặc nhiều bảng (`applies_to`, cho phép mẫu `*`, ví dụ `raw_patient_hospital_*`
cho mọi viện, kể cả nguồn Challenge 2012 sau khi ánh xạ). Mỗi cột có thể khai báo:

| Trường | Ý nghĩa |
|---|---|
| `type` | `int` / `float` / `string` / `category` |
| `required` | cột bắt buộc: thiếu, đổi tên, xóa, sai kiểu → BREAKING |
| `nullable`, `max_null_pct` | có được trống không, % trống tối đa (Completeness) |
| `min`, `max` | khoảng hợp lý (Plausibility); giá trị ngoài khoảng bị để trống khi chuẩn hóa |
| `allowed_values`, `pattern` | tập giá trị / biểu thức chính quy (Conformance) |
| `sensitive` | cột định danh: bị ẩn với vai trò không được xem, không được xuất hiện ở tầng AI-ready |
| `semantics` | định nghĩa của cột (ví dụ `icu_discharge_status`); nguồn khai báo khác → cảnh báo `SEMANTIC_MISMATCH` |
| `description` | mô tả, hiện trong catalog |

Ở mức hợp đồng: `tier` (raw / standardized / ai_ready) và `min_bad_rows` (mặc định 5).

**Ngưỡng của phép biến đổi cũng nằm trong hợp đồng, không viết cứng trong code** (mục `cohort`, `feature_rules`,
`transform_rules`, giá trị phải là số): `ai_ready_encounters.yaml` khai báo khoảng cân nặng khi tính BMI
(`feature_rules.bmi_weight_kg_min` / `_max`); `standardized_vitals.yaml` khai báo ngưỡng nhận diện °F. Khoảng BMI chỉ
khai báo **một lần** ở `columns.bmi` (`min` / `max`), dùng cho cả làm sạch lẫn kiểm tra ở gate. Tầng AI-ready không có
ngưỡng cohort hay cửa sổ thời gian: đó là việc của người dùng AI. Hợp đồng thiếu khóa → pipeline dùng giá trị mặc định cũ và in cảnh báo.
Mô tả lineage có số viết dạng mẫu `{hd:<bảng>:<đường.dẫn>}` và được điền từ hợp đồng khi ghi cạnh.

**Hợp đồng được theo dõi phiên bản như code:** phiên bản cấu hình = SHA-256 (12 ký tự đầu) nội dung mọi
`contracts/*.yaml` (sắp xếp theo tên tệp), lưu vào `pipeline_runs`, `batch_ingestions`, `dataset_versions`
(nội dung từng phiên bản ở bảng `config_versions` để biết tệp nào đổi). Trường `version` gõ tay chỉ để hiển thị.
Bộ phát hiện lệch đầu ra coi (phiên bản code, phiên bản cấu hình) là một cặp: chỉ hợp đồng đổi mà cùng đầu vào,
đầu ra lệch → WARNING `PIPELINE_OUTPUT_DRIFT` kèm tên hợp đồng đã đổi (không chặn: đổi hợp đồng là cố ý); duyệt
trên dashboard (trang *Sự cố & vi phạm*, tab *Duyệt thay đổi code*) hoặc bằng
`python -m governance.pipeline_drift --duyet-cau-hinh <phiên bản> --nguoi engineer_alice --ly-do "..."`. Hợp đồng có
`tier: ai_ready` được áp thêm luật quyền riêng tư: bảng chỉ được chứa đúng các cột đã khai báo và không được
có cột nào là `sensitive` ở bất kỳ hợp đồng nào. Các hợp đồng `raw_*` cũng là **schema chuẩn** mà mọi nguồn phải
được ánh xạ về.

Hợp đồng tầng `ai_ready` có thêm mục `readiness` – cấu hình **gate3** (`governance/readiness.py`):

| Trường | Ý nghĩa |
|---|---|
| `intended_use`, `label_definition`, `limitations` | mục đích sử dụng, định nghĩa nhãn, hạn chế đã biết – đưa vào datasheet |
| `label`, `label_source_column`, `label_missing` | cột nhãn, cột gốc ở standardized, nhãn thiếu bị `excluded` (loại) hay `zero` (gán 0 → cảnh báo) |
| `label_pct`, `label_pct_by_source` | khoảng tỷ lệ nhãn dương hợp lý (%), toàn bảng / theo nguồn; ngoài khoảng → BREAKING (≥ 200 dòng mới xét) |
| `quasi_identifiers`, `k_min` | cột gần định danh và k của k-anonymity |
| `consistency` | biến của từng bảng standardized được so phân phối giữa các lô (≥ 10 bệnh nhân; lệch ≥ 3 lần → BREAKING, ≥ 2 → WARNING). Khác biệt định nghĩa giữa các nguồn khai báo ở `semantics` của sổ nguồn |

### 6.4. Sổ đăng ký nguồn – `sources/*.yaml`

Mỗi hệ thống nguồn một file (`python -m governance.sources` để xem). Đúng một nguồn có `hospitals: default`
(eICU, đã đúng schema chuẩn); nguồn khác liệt kê mã viện của nó.

| Trường | Ý nghĩa |
|---|---|
| `name`, `system`, `license`, `url` | tên, mô tả, giấy phép, nơi tải – hiện trong catalog |
| `collection_period`, `person_id` | thời gian thu thập, nguồn có mã người hay không – đưa vào datasheet của gate3 |
| `format` | `csv_wide` (đúng schema chuẩn) hoặc `eav_long` (dạng dài, cần bộ chuyển) |
| `landing`, `files` | thư mục đặt bộ tải về trên đĩa (bộ giả lập lấy tệp gốc ở đây) và tên các tệp gốc mà mỗi đợt gửi phải có đủ |
| `missing_value`, `id_parameter`, `time_column` | giá trị "không có" của nguồn, tham số mã lượt nằm ICU, cột thời gian `hh:mm` |
| `patient`, `vital`, `lab`, `apache` | ánh xạ: cột chuẩn ← tham số gốc (`from`), đổi mã (`values`), luật gộp nhiều lần đo (`rule: first` – giá trị đầu tiên, `rule: min_24h` – thấp nhất trong 24 giờ đầu), labname chuẩn (`to`), hệ số đổi đơn vị (`scale`) |
| `semantics` | định nghĩa của nguồn cho các cột dễ hiểu khác nhau (so với `semantics` trong hợp đồng) |

Xem ánh xạ của từng nguồn trên dashboard: trang *Danh mục dữ liệu*, tab *Nguồn và ánh xạ*.

Thêm nguồn mới cùng định dạng: thêm một file YAML. Định dạng mới: thêm một hàm vào `BO_CHUYEN` của
`pipeline/source_adapters.py`. Sửa file nguồn là đổi phiên bản code pipeline (xem mục 7).

---

## 7. Vận hành

**Đọc dữ liệu từ code** (luôn hỏi quyền governance-api; API quyết định cột nào bị ẩn và ghi sổ audit):

```python
from governance_client.kho import read_table, read_table_spark
from governance_client.loi import AccessDenied

df = read_table("researcher_bob", "ai_ready_encounters")         # pandas, được phép
try:
    read_table("researcher_bob", "raw_patient_hospital_123")     # bị từ chối, audit ghi DENIED
except AccessDenied as loi:
    print(loi.reason)

# Với Spark: trả về DataFrame Spark, cũng kiểm tra quyền + ẩn cột nhạy cảm
from pipeline.spark_session import get_spark
sdf = read_table_spark(get_spark(), "analyst_dave", "standardized_patients")
```

### 7.1. Dùng tầng AI-ready (người dùng AI)

Nền tảng giao cho người dùng AI ba bảng tổng quát, đã qua gate1 / gate2 / gate3, đã giả danh hóa và truy được nguồn
gốc. Việc lọc cohort, chọn cửa sổ thời gian, gom đặc trưng và định nghĩa nhãn cho một bài toán cụ thể (ví dụ mô hình
dự đoán tử vong) là việc của người dùng, nằm ngoài phạm vi nền tảng. Ghép ba bảng theo
`patient_hash`:

```python
from governance_client.kho import read_table

enc = read_table("researcher_bob", "ai_ready_encounters")   # mỗi lượt nằm ICU một dòng (có kiểm tra quyền + audit)
vit = read_table("researcher_bob", "ai_ready_vitals")       # mỗi lần đo: patient_hash, observation_offset, ...
lab = read_table("researcher_bob", "ai_ready_labs")         # mỗi kết quả: patient_hash, lab_offset, lab_name, lab_value
# ví dụ: sinh hiệu 24 giờ đầu của các lượt có trạng thái ra viện
vit_24h = vit[vit["observation_offset"].between(0, 1440)].merge(
    enc.loc[enc["hospitaldischargestatus"].notna(), ["patient_hash"]], on="patient_hash")
```

Lưu ý khi dùng: khóa là `patient_hash` / `person_hash` (chia train / test theo `person_hash`); `source_system` cho biết
nguồn – Challenge 2012 không đo hemoglobin, `sao2` là khí máu động mạch, `unitdischargestatus` là tử vong trong bệnh
viện, `icu_los_min` trống. Datasheet của từng bảng (gate3) xem trên dashboard, trang Dữ liệu AI-ready.

**Khi có vi phạm BREAKING:** mở dashboard trang *Vi phạm* (mặc định lọc vi phạm đang mở) → xem bảng, cột, lô gây
lỗi (`hospital_<mã>/<thời điểm gửi>`) và bảng AI-ready bị ảnh hưởng, rồi:
- dữ liệu sai → báo bệnh viện gửi lại → chạy lại pipeline;
- bệnh viện chỉ đổi tên cột, nội dung không đổi → kỹ sư dữ liệu bấm *Duyệt đổi tên cột* → chạy lại pipeline;
- `PIPELINE_OUTPUT_DRIFT` (code pipeline đổi, cùng đầu vào mà đầu ra lệch) → sửa code; nếu thay đổi là **cố ý**
  thì kỹ sư dữ liệu duyệt phiên bản code, một trong hai cách:
  - trên dashboard: trang *Sự cố & vi phạm* → tab *Duyệt thay đổi code*. Mỗi phiên bản đang chờ duyệt có danh sách
    mọi chỗ lệch (bảng, mức, chi tiết); xem hết, ghi lý do, tích ô xác nhận rồi bấm *Duyệt phiên bản code*. Phiên bản
    hợp đồng đổi (chỉ cảnh báo) duyệt ở cùng tab. Cuối tab là các lần đã duyệt;
  - bằng lệnh: `python -m governance.pipeline_drift --duyet <phiên bản code> --nguoi <tài khoản> --ly-do "..."`.

  Duyệt là cho qua phiên bản đó với **mọi** bảng và cột, kể cả bảng AI-ready chưa được so vì lần chạy đã dừng trước đó.
  Duyệt phiên bản code xong, bộ lập lịch (mục 4.5) tự chạy lại một lần; không bật lịch thì chạy lại pipeline bằng tay.

Lần chạy sau tự chuyển vi phạm của lô / bảng đã qua cổng sang RESOLVED. Lô bị chặn không bao giờ lên tầng trên;
schema của lô lỗi không trở thành chuẩn cho các lô sau.

**Xử lý tăng dần.** Lần chạy lại chỉ phải tính hồ sơ chất lượng (quét CSV bằng Spark) cho file mới / file bị sửa, và
chỉ đọc lại raw, chuẩn hóa, ghi lại phân vùng của **các viện có thay đổi** (bảng standardized phân vùng theo
`source_hospital`; kết quả của một viện chỉ phụ thuộc lô của chính viện đó). Gate1 / gate2 vẫn chạy trên mọi lô vì chỉ
đọc hồ sơ đã lưu. Code pipeline hoặc hợp đồng đổi → kết quả của mọi viện có thể đổi → dựng lại toàn bộ. Tầng
AI-ready luôn dựng lại cả bảng từ standardized (đọc Parquet, rẻ; gate3 cần cả bộ dữ liệu).

**File đã nhận bị gửi đè** (cùng đường dẫn, checksum khác): WARNING `RAW_BATCH_MODIFIED` kèm checksum cũ / mới, rồi lô
được kiểm tra lại qua gate1 / gate2 như lô mới (bản sửa có thể đúng). Phiên bản bảng dựng từ nội dung cũ vẫn truy
được checksum cũ (provenance) nhưng không tái tạo lại được từ raw.

**Phiên bản code** của mỗi lần chạy (`pipeline_runs.code_version`, `dataset_versions.code_version`) =
`git describe` + băm nội dung `pipeline/*.py`, `governance/*.py`, `sources/*.yaml`: sửa một dòng là phiên bản đổi.

**Kiểm tra định kỳ:**
- Toàn vẹn sổ audit: trang *Audit* trên dashboard, hoặc `verify_audit_chain()`.
- Nguồn gốc dữ liệu AI-ready: trang *Provenance* → *Kiểm tra lại checksum* (kiểm cả phiên bản cũ nhờ Delta
  time travel), hoặc `python -m governance.provenance`.

**Sao lưu:** sao lưu cùng lúc metadata DB và các khóa (`.secrets/`, hoặc volume `api-state` + `state` khi chạy
Docker). PostgreSQL: `docker compose exec metadata-db pg_dump -U gov governance > sao_luu.sql`; SQLite: dùng
`backup_database()` vì DB ở chế độ WAL.
Mất khóa sổ audit thì không xác minh được sổ cũ; đổi khóa giả danh thì mã `patient_hash` các lần sau sẽ khác.
Không chạy `VACUUM` trên bảng Delta nếu còn muốn kiểm tra lại phiên bản cũ.

---

## 8. Kết quả đánh giá (`python run_eval.py`)

Đo ngày 14–15/12/2026 trên toàn bộ dữ liệu: 186 bệnh viện eICU + nguồn Challenge 2012 (187 nguồn gửi), 561 đợt gửi,
2.244 lô; laptop AMD Ryzen 5 6600H (6 nhân / 12 luồng, 14 GiB RAM), Spark `local[*]`; governance-api chạy tiến trình
riêng trên PostgreSQL 16, OpenLineage gửi sự kiện qua http (`--api-rieng`); cả lần đánh giá 4.659,3 s. Kết quả chi
tiết (CSV + `tong_hop.json`): ghi vào thư mục `--out`, ví dụ `ket_qua_eval/`. Mỗi phép đo E3 chạy 3 lần, báo trung vị.

| Phép đo | Kết quả |
|---|---|
| E1. Dữ liệu thật, hai hệ thống nguồn | 2.238 / 2.244 lô qua cổng 1/2; chặn 6 lô vital kém chất lượng có sẵn của eICU (3 PLAUSIBILITY, 3 COMPLETENESS); 218 cảnh báo; 0 cảnh báo đối chiếu danh mục; standardized: patients 6.520, labs 672.577, vitals 1.867.954 dòng; AI-ready: `ai_ready_encounters` 6.520, `ai_ready_vitals` 1.867.954, `ai_ready_labs` 672.577 – **gate3 cả 3 bảng đạt**, 0 chặn; 12.733 cạnh lineage tự động, 0 lần dùng danh sách viết tay |
| E2. 6 loại lỗi dữ liệu giả lập – có governance | phát hiện đúng loại 6/6, chặn đúng lô 6/6, chỉ ra đúng bảng AI-ready 6/6, **0 dòng nhiễm bẩn** trên cả 3 bảng gold; cái giá: dòng của lô bị chặn bị loại (0 – 6.038 dòng tùy lỗi); glucose gửi theo mmol/L (đúng từng dòng) chỉ gate3 bắt được (không ghi `ai_ready_labs`) |
| E2. – không governance (Spark đọc CSV theo vị trí, không cổng) | 5/6 lỗi ảnh hưởng AI-ready, đều **âm thầm**: nhịp tim 500 (157 dòng `ai_ready_vitals` sai), glucose mmol/L (146 dòng `ai_ready_labs` sai), xóa cột (8 dòng sai, 8 mất giá trị), đổi kiểu và thiếu cân nặng (9 và 3 dòng mất giá trị); đổi tên cột bị che vì Spark khớp theo vị trí |
| E7. 2 lỗi **pipeline** giả lập (cân nặng sang pound, đảo trạng thái ra viện) | cổng hợp đồng bắt 0/2; lỗi pound do bộ phát hiện lệch đầu ra chặn (`PIPELINE_OUTPUT_DRIFT` BREAKING); đảo trạng thái ra viện (cột chuỗi, bộ phát hiện lệch không thấy) do gate3 chặn (`LABEL_INTEGRITY` BREAKING trên `ai_ready_encounters`); **0 dòng nhiễm bẩn**. Tắt bộ phát hiện: lỗi pound làm sai 6.024 dòng `ai_ready_encounters`; sửa code chạy lại thì AI-ready trở về như lúc sạch |
| E8. Lineage tự cập nhật (OpenLineage) | gộp theo viện: 113 cạnh tự động, phủ 57/57 cạnh viết tay (thiếu 0, thừa 56 – chủ yếu cạnh khóa nối `patientunitstayid`); đổi công thức BMI bỏ chiều cao: `ai_ready_encounters` 13 → 12 cạnh, mất `height_cm → bmi`, có `LINEAGE_CHANGED` (INFO), bộ phát hiện lệch đầu ra không báo; sửa code chạy lại: về 13 cạnh |
| E3. Hiệu năng | lập hồ sơ 2.244 lô: Spark 16,4 s (pandas từng file 26,4 s); chạy đầy đủ lần đầu 101,8 s (không OpenLineage 95,1 s); chạy lại khi không đổi 51,7 s; 1 viện có lô mới (replaceWhere) 67,6 s; theo số core: 1 → 185,5 s, 2 → 132,8 s, 4 → 113,3 s, 8 → 106,9 s (nhanh 1,74 lần) |
| E4. Phân quyền | 30/30 tình huống (5 vai trò × 6 thao tác) đúng thiết kế; tài khoản `benh_vien_146` ghi dữ liệu viện 123 bị từ chối, có dòng audit DENIED; người lạ và gõ tên vai trò bị từ chối; cột định danh bị ẩn với analyst |
| E5. Sổ audit (PostgreSQL) | phát hiện 4/4 kiểu can thiệp trên sổ 138.552 dòng: sửa dòng, xóa dòng giữa, chèn dòng giả (không có khóa), xóa 5 dòng cuối |
| E6. Provenance | truy ngược 3 bảng AI-ready về 2.238 lô của 187 nguồn gửi (encounters 1.677, vitals 1.677, labs 2.238 lô); checksum khớp hết; truy được 1 dòng `ai_ready_encounters` về đúng lô và file gốc; chặn bảng bị ghi ngoài pipeline; kiểm tra lại phiên bản cũ bằng time travel; phát hiện file raw bị sửa sau khi nạp |

(Thời gian chạy có thể chênh tùy máy.)

---

## 9. Hạn chế

- Đăng nhập dashboard dùng mật khẩu băm trong `policies.yaml`: chưa có SSO, xác thực hai lớp hay khóa tài khoản
  sau nhiều lần sai (các lần sai đều đã ghi audit). Lớp kiểm soát quyền nằm ở code đọc / ghi (`read_table`,
  `write_table`); ai có tài khoản quản trị MinIO thì vẫn đọc được file, nên khi triển khai thật cần phân quyền chi
  tiết hơn ở tầng lưu trữ (hiện MinIO chỉ tách tài khoản bệnh viện: chỉ ghi được `raw/` và `landing/`; các viện chung một
  tài khoản kho nên "viện nào ghi thư mục viện nấy" do nền tảng kiểm lúc báo gửi).
- Kho dữ liệu là một MinIO đơn nút; governance-api hiện là một tiến trình trên một PostgreSQL, chưa nhân bản.
- Người có **cả** khóa sổ audit và quyền ghi DB vẫn có thể ghi lại toàn bộ chuỗi băm. Nên định kỳ lưu
  băm dòng cuối (`hash_cuoi`) ra một nơi khác để đối chiếu.
- Phần ra quyết định của cổng kiểm tra và ghi metadata (qua governance-api) chạy tuần tự trên driver, nên thêm core
  quá 8 không nhanh hơn (đo được: 8 core 73,8 s, 12 luồng 73,5 s – đúng định luật Amdahl). Muốn mở rộng tiếp
  cần ghi metadata theo lô lớn hoặc dùng cơ sở dữ liệu chịu được ghi song song.
- 186 "bệnh viện" eICU có cùng cấu trúc; tính không đồng nhất thật đến từ nguồn thứ hai (Challenge 2012: khác định
  dạng, tên biến, mã hóa, giá trị thiếu, cách ghi thời gian, định nghĩa nhãn). Nguồn này được coi là một "viện"
  (`c2012`) gửi 3 đợt. Bộ chuyển mới hỗ trợ dạng `eav_long`; định dạng khác (FHIR, HL7) cần thêm bộ chuyển.
- Khác biệt về định nghĩa (nhãn tử vong ICU so với tử vong bệnh viện, SaO2 khí máu so với SpO2 đo qua da) chỉ được
  cảnh báo, không tự sửa: cột `unitdischargestatus` của `ai_ready_encounters` gộp hai định nghĩa (ra ICU / ra viện),
  cột `sao2` của `ai_ready_vitals` gộp hai cách đo; người dùng dữ liệu cần lọc theo `source_system` nếu bài toán đòi hỏi.
- Bảng `ai_ready_encounters` giữ nguyên `icu_los_min` trống với Challenge 2012 (nguồn không ghi thời gian nằm ICU;
  mọi lượt của nguồn này ≥ 48 giờ theo mô tả bộ dữ liệu) và nguồn này không đo hemoglobin: người dùng tự quyết định
  cách lọc cohort cho hai nguồn.
- Bộ phát hiện lệch đầu ra so số dòng, kiểu, % ô trống và trung bình cột số với ngưỡng cố định (20%, 10 điểm):
  lỗi code chỉ đổi phân phối của cột chữ (ví dụ đảo mã giới tính) hoặc lệch nhỏ hơn ngưỡng sẽ không bị bắt;
  khi cả code lẫn dữ liệu đầu vào cùng đổi thì chỉ cảnh báo, không chặn.

