# Quản trị dữ liệu lâm sàng đa bệnh viện (Clinical Data Governance)

Đề tài 5: *Trustworthy Clinical Data Governance and Provenance for Multi-Hospital AI-Ready Data*.

**Dự án môn Big Data – Nhóm 3:** Vũ Xuân Dũng, Nguyễn Xuân Dũng, Nguyễn Nho Dương.

[Mục tiêu](#mục-tiêu-và-nơi-đáp-ứng) · [Kiến trúc](#kiến-trúc) · [Chạy nhanh](#chạy-nhanh) ·
[Chạy bằng Docker](#chạy-bằng-docker) · [Tài khoản demo](#tài-khoản-demo) · [Kịch bản minh họa](#kịch-bản-minh-họa-run_demopy) ·
[Kết quả](#kết-quả-thực-nghiệm) · [Hạn chế](#hạn-chế)

Nền tảng quản trị dữ liệu đặt trước mọi việc dùng dữ liệu lâm sàng nhiều bệnh viện cho AI, phân tích hay nghiên cứu.
Hệ thống nhận dữ liệu ICU từ **hai hệ thống nguồn khác hẳn nhau**: 186 bệnh viện của eICU-CRD Demo (CSV dạng bảng) và
PhysioNet/CinC Challenge 2012 (4.000 lượt nằm ICU, dạng dài "thời gian, tham số, giá trị", mã hóa và định nghĩa nhãn
khác), tổng khoảng 2,56 triệu dòng. Dữ liệu đi qua ba tầng **raw → standardized → AI-ready** trên kho **MinIO**, được xử
lý bằng **Apache Spark**, lưu thành bảng **Delta Lake**, và được kiểm soát ở mọi bước.

Bệnh viện dùng đúng lược đồ chuẩn (eICU) gửi thẳng vào tầng raw. Bệnh viện dùng định dạng khác (Challenge 2012) gửi
**tệp gốc** vào **vùng landing**, nơi tệp được giữ nguyên từng byte; bước đầu tiên của pipeline chuyển tệp gốc về lược đồ
chuẩn theo sổ nguồn rồi mới ghi vào raw, và mỗi tệp raw truy được về tệp gốc của nó.

Tầng AI-ready gồm ba bảng **tổng quát** (task-agnostic): `ai_ready_encounters` (mỗi lượt nằm ICU một dòng),
`ai_ready_vitals` (mỗi lần đo sinh hiệu một dòng), `ai_ready_labs` (mỗi kết quả xét nghiệm một dòng) – đã giả danh
hóa, qua kiểm tra và truy được nguồn gốc. **Phạm vi dừng ở tầng AI-ready**: hệ thống không lọc nhóm bệnh nhân, không xây
đặc trưng, không định nghĩa nhãn và không huấn luyện mô hình; đó là việc của người dùng dữ liệu.

> Tài liệu đầy đủ (kiến trúc chi tiết, cấu hình, vận hành, Docker, đánh giá, hạn chế):
> **[docs/HUONG_DAN_CHI_TIET.md](docs/HUONG_DAN_CHI_TIET.md)**. Giải thích riêng phần pipeline:
> [docs/pipeline/GIAI_THICH_PIPELINE.md](docs/pipeline/GIAI_THICH_PIPELINE.md).

## Mục tiêu và nơi đáp ứng

| Mã | Mục tiêu | Đáp ứng ở đâu |
|---|---|---|
| M1 | Danh mục siêu dữ liệu cho nguồn không đồng nhất | Sổ đăng ký nguồn `sources/*.yaml`, tiếp nhận tệp gốc vào vùng landing `governance/tiep_nhan_goc.py`, bước chuyển đổi `pipeline/chuyen_doi_nguon.py`, danh mục ba tầng `catalog_access/catalog.py`, đối chiếu kho `governance/catalog_reconcile.py` |
| M2 | Lineage từ hệ thống nguồn tới dữ liệu AI-ready | Lineage mức cột thu tự động từ Spark bằng OpenLineage (`governance/openlineage_ingest.py`, `governance/lineage.py`); provenance theo W3C PROV (`governance/provenance.py`) |
| M3 | Hợp đồng dữ liệu và cổng chất lượng | Hợp đồng có phiên bản `contracts/*.yaml`; gate1 + gate2 trên từng lô (`governance/gates.py`), gate3 mức bộ dữ liệu (`governance/readiness.py`) |
| M4 | Giám sát thay đổi cấu trúc và phiên bản | `governance/schema_registry.py` (phát hiện và duyệt đổi tên cột theo từng viện); phiên bản code, hợp đồng, bảng Delta |
| M5 | Nhật ký kiểm toán và chính sách truy cập | RBAC + ẩn cột nhạy cảm (`catalog_access/access.py`, `data_access.py`); sổ audit chuỗi băm HMAC (`catalog_access/audit.py`) |
| M6 | Phát hiện vi phạm do thay đổi quy trình hoặc cấu trúc | Sổ vi phạm có vòng đời (`governance/violation_engine.py`); bộ phát hiện sai lệch đầu ra do code (`governance/pipeline_drift.py`) |

## Kiến trúc

```
 HỆ SINH THÁI DỮ LIỆU (giữ dữ liệu bệnh nhân)        NỀN TẢNG QUẢN TRỊ (giữ luật và siêu dữ liệu)
 ┌──────────────────────────────────────┐           ┌───────────────────────────────────────────┐
 │ bệnh viện (tài khoản riêng) → raw     │  HTTP +   │ governance-api (FastAPI)                   │
 │ MinIO: raw / standardized / ai_ready  │  token    │   catalog · hợp đồng · sổ nguồn · schema   │
 │ pipeline Spark + Airflow / lịch chạy  │ ────────► │   gate1/2/3 · lineage · provenance         │
 │ governance_client: hồ sơ, checksum,   │ ◄──────── │   vi phạm · phân quyền · sổ audit          │
 │   giả danh, đọc/ghi có hỏi quyền      │ quyết định│ metadata DB (PostgreSQL / SQLite)           │
 │ listener OpenLineage của Spark ───────┼─ sự kiện ►│ dashboard (Streamlit, client của API)      │
 └──────────────────────────────────────┘           └───────────────────────────────────────────┘
```

Hai phía chỉ nói chuyện qua API. Phía hệ sinh thái tự tính hồ sơ chất lượng, số liệu tổng hợp, checksum và giả danh
hóa rồi gửi kết quả lên; nền tảng quyết định cho qua hay chặn và ghi sổ. **Không có dòng dữ liệu bệnh nhân nào đi qua API**
(khi một luật bị vi phạm, thống kê gửi lên có kèm tối đa ba giá trị ví dụ, không gắn với mã bệnh nhân).
Chi tiết luồng dữ liệu và một lần chạy: [mục 1 của hướng dẫn chi tiết](docs/HUONG_DAN_CHI_TIET.md#1-kiến-trúc).

## Cấu trúc thư mục

```
governance_api/    NỀN TẢNG – dịch vụ FastAPI: thao tác, xác thực token
governance/        NỀN TẢNG – cấu hình có phiên bản, hợp đồng, schema registry, cổng kiểm tra, lineage, provenance,
                   quyền riêng tư, vi phạm
catalog_access/    NỀN TẢNG – metadata DB, catalog, phân quyền, sổ audit, đăng nhập
governance_client/ HỆ SINH THÁI – thư viện gọi API: hồ sơ, checksum, giả danh, đọc/ghi có hỏi quyền, OpenLineage
pipeline/          HỆ SINH THÁI – Spark: tách viện, chuyển nguồn, nạp raw, chuẩn hóa, tạo AI-ready, gây lỗi giả lập
lake/              lớp lưu trữ: MinIO (mặc định) hoặc đĩa local
simulator/         bộ giả lập bệnh viện gửi dữ liệu liên tục
dashboard/         giao diện Streamlit
contracts/         hợp đồng dữ liệu (YAML) cho ba tầng
sources/           sổ đăng ký nguồn (YAML)
orchestration/     DAG Airflow; script khởi tạo MinIO (bucket, tài khoản bệnh viện chỉ ghi raw/ và landing/)
run_demo.py        toàn bộ kịch bản minh họa bằng một lệnh
experiments/       thực nghiệm của báo cáo (E1–E6)
```

## Chạy nhanh

Cần **Python 3.12+**, **Java 17+** và **Docker** (cho MinIO).

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

docker compose up -d minio minio-init     # kho dữ liệu: API :9000, giao diện http://localhost:9001
```

**Dữ liệu:** tải eICU-CRD Demo (https://physionet.org/content/eicu-crd-demo/2.0.1/), giải nén `patient.csv`,
`lab.csv`, `vitalPeriodic.csv` vào `data/01_landing/`. Nên có thêm Challenge 2012 và bảng APACHE – cách tải ở
[mục 3 của hướng dẫn chi tiết](docs/HUONG_DAN_CHI_TIET.md#3-cài-đặt). Thư mục `data/` không được commit.

```bash
python run_demo.py --reset --top 3        # chạy nhanh: 3 viện eICU + Challenge 2012
python run_demo.py --reset                # đầy đủ: 186 viện eICU + Challenge 2012
streamlit run dashboard/app.py            # dashboard http://localhost:8501 (tài khoản demo: engineer_alice / alice@2026)
pytest -m "not spark"                     # kiểm thử nhanh (toàn bộ: pytest)
```

Mặc định ba tầng dữ liệu (và vùng landing) nằm trên MinIO `s3://lakehouse` (tài khoản `minioadmin`). Đặt `LAKE_URI=local` để chạy trên
thư mục `data/` mà không cần Docker; kiểm thử luôn chạy ở chế độ này.

Chạy demo đầy đủ cần khoảng 4 GB RAM trống và mất khoảng 10 phút.

## Chạy bằng Docker

Cách này chỉ cần Docker, không phải cài Python và Java. Đặt dữ liệu vào `data/01_landing/` như trên rồi chạy:

```bash
cp .env.example .env                      # đổi mật khẩu và GOVERNANCE_SERVICE_TOKEN trước khi dùng thật
docker compose up -d --build              # MinIO, PostgreSQL, governance-api, dashboard
docker compose run --rm pipeline          # kịch bản minh họa, Spark chạy trên một máy
```

| Dịch vụ | Địa chỉ |
|---|---|
| Dashboard | http://localhost:8501 |
| Tài liệu API | http://localhost:8000/docs |
| Giao diện MinIO | http://localhost:9001 |

Các chế độ khác:

```bash
# Spark trên cụm một master, hai worker (giao diện: http://localhost:8080)
docker compose --profile cluster up -d
docker compose run --rm -e SPARK_MASTER=spark://spark-master:7077 pipeline

# Vận hành liên tục: bệnh viện giả lập gửi dữ liệu, Airflow chạy pipeline (giao diện: http://localhost:8088)
docker compose --profile simulator --profile airflow up -d
```

Không chạy `pipeline` cùng lúc với `simulator`. Chi tiết:
[mục 5 của hướng dẫn chi tiết](docs/HUONG_DAN_CHI_TIET.md#5-triển-khai-bằng-docker-nền-tảng--cụm-spark).

## Tài khoản demo

| Tài khoản | Mật khẩu | Vai trò |
|---|---|---|
| `engineer_alice` | `alice@2026` | Kỹ sư dữ liệu: xem mọi tầng, xem sổ audit, duyệt đổi tên cột |
| `analyst_dave` | `dave@2026` | Chuyên viên phân tích: cột định danh bị ẩn |
| `researcher_bob` | `bob@2026` | Nhà nghiên cứu: chỉ đọc tầng AI-ready |
| `guest_charlie` | `charlie@2026` | Khách: chỉ xem danh mục |

Các mật khẩu này chỉ dùng để demo. Đổi trong `catalog_access/policies.yaml` và `.env` trước khi triển khai thật.

## Kịch bản minh họa (`run_demo.py`)

| # | Kịch bản |
|---|---|
| 1, 1b | Dữ liệu thật của hai nguồn qua ba tầng; lô kém chất lượng có sẵn bị chặn đúng lô; nguồn khác định dạng gửi tệp gốc, pipeline chuyển về lược đồ chuẩn, cảnh báo khác định nghĩa |
| 2, 3 | Bệnh viện đổi tên cột → bị chặn đúng lô; kỹ sư duyệt đổi tên → lô qua cổng, vi phạm RESOLVED |
| 4 | Phân quyền: nhà nghiên cứu đọc raw bị từ chối, chuyên viên phân tích bị ẩn cột định danh |
| 5 | Provenance: truy ngược AI-ready về lô nguồn; bảng ghi ngoài quy trình bị chặn; time travel |
| 6 | Sổ audit: sửa một dòng là bị phát hiện |
| 7 | Lỗi do code pipeline lọt qua hợp đồng nhưng bị bộ phát hiện sai lệch đầu ra chặn |
| 8 | Ba bảng AI-ready tổng quát đúng hợp đồng, đọc qua phân quyền, truy được nguồn gốc |
| 9 | gate3: glucose sai đơn vị lọt qua gate1/gate2 nhưng bị gate3 chặn đúng lô |

Mô tả chi tiết từng kịch bản: [mục 4.1](docs/HUONG_DAN_CHI_TIET.md#41-demo-một-lệnh).

## Kết quả thực nghiệm

Sáu thực nghiệm chạy trên dữ liệu của 187 nguồn (2.244 lô), với 174 lượt lỗi được đưa vào có chủ đích.

| Thực nghiệm | Kết quả chính |
|---|---|
| E1. Phát hiện lỗi | Chặn 82/174 lượt lỗi, cảnh báo 54 lượt; không chặn nhầm lô nào trong 2.026 lô sạch. Lỗi cấu trúc 30/30, lỗi do code 4/4 |
| E2. So sánh | Cấu hình duy nhất chặn đủ 4/4 lỗi do code. Great Expectations chặn được nhiều lỗi giá trị hơn (82 so với 48) |
| E3. Truy vết | Thu đủ 47/47 quan hệ trực tiếp giữa các cột (precision 54,7%); 24/24 phiên bản AI-ready truy được về lô gốc; phát hiện 7/7 mục dữ liệu không đăng ký |
| E4. Truy cập | 792/792 quyết định quyền đúng; phát hiện 25/30 lần can thiệp sổ audit |
| E5. Hiệu năng | Một lần chạy đầy đủ mất 128,7 giây, trong đó quản trị chiếm 79–101 giây |
| E6. Mở rộng | 6 luồng nhanh hơn 1 luồng 1,82 lần |

Cách chạy lại và nơi lưu kết quả: [experiments/README.md](experiments/README.md).

## Hạn chế

- **Lô nhỏ.** Bộ demo chỉ có vài bệnh nhân mỗi đợt gửi, nên nhiều lỗi giá trị và sai đơn vị chưa đủ điều kiện để bị chặn.
- **Chi phí quản trị còn cao** ở quy mô nhỏ, vì mỗi lô cần vài lần gọi API.
- **Quy mô.** Thực nghiệm chạy trên một máy, chưa đo trên cụm nhiều máy hay dữ liệu lớn hơn.
- **Sổ audit** chưa phát hiện được việc xóa các dòng cuối kèm sửa bộ đếm.
- **Quyền ở tầng lưu trữ.** Người có tài khoản quản trị MinIO vẫn mở được tệp trực tiếp, không qua kiểm tra quyền.

Danh sách đầy đủ: [mục 9 của hướng dẫn chi tiết](docs/HUONG_DAN_CHI_TIET.md#9-hạn-chế).

## Dữ liệu

- [eICU-CRD Demo 2.0.1](https://physionet.org/content/eicu-crd-demo/2.0.1/), giấy phép ODbL 1.0.
- [PhysioNet/CinC Challenge 2012](https://physionet.org/content/challenge-2012/1.0.0/), giấy phép ODC-By 1.0.

Cả hai bộ đều đã khử định danh. Dữ liệu không được đưa vào repo.