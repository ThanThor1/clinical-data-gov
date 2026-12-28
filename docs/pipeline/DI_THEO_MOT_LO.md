# Đi theo một lô dữ liệu: pipeline và governance phối hợp thế nào

Tài liệu này đi theo **một lô** từ tầng raw, qua tầng standardized (phần 1), tới các bảng AI-ready (phần 2), và chỉ rõ ở mỗi bước: pipeline làm gì, governance làm gì, ai là bên quyết định.

- **Lô:** một tệp của một bệnh viện trong một đợt gửi, ví dụ `hospital_123/2026-12-27_20-00-00/patient.csv`.
- **Đợt gửi:** các lô cùng viện, cùng thời điểm (patient, vital, lab, apache).
- Các ví dụ có số liệu lấy từ lần chạy demo ngày 27/12/2026 trên máy (4 đơn vị, 48 lô), **không phải số liệu trong báo cáo**. Chỗ nào dùng số của báo cáo thì có ghi rõ "trong báo cáo".

**Phần 1, raw → standardized:** [1. Hai bên](#1-hai-bên-và-cách-nói-chuyện) · [2. Cây tổng thể](#2-cây-tổng-thể) · [Bước 1](#3-bước-1-tệp-đã-báo-gửi-và-còn-nguyên-vẹn-không) · [Bước 2](#4-bước-2-bảng-patient-qua-gate1-rồi-gate2) · [Bước 3](#5-bước-3-các-bảng-còn-lại) · [Bước 4](#6-bước-4-viện-này-có-thay-đổi-không) · [Bước 5](#7-bước-5-làm-sạch-so-đầu-ra-ghi) · [Hai ví dụ thật](#8-hai-ví-dụ-thật) · [Bảng tra](#9-bảng-tra-ai-quyết-định-việc-gì) · [Hỏi đáp](#10-câu-hỏi-dễ-gặp)

**Phần 2, standardized → AI-ready:** [Khác phần 1 ở đâu](#11-đi-tiếp-phần-này-khác-phần-trước-ở-đâu) · [Cây tổng thể](#12-cây-tổng-thể-của-phần-2) · [Bước 6](#13-bước-6-bảng-standardized-có-đúng-do-pipeline-ghi-không) · [Bước 7](#14-bước-7-giả-danh-và-dựng-ba-bảng) · [Bước 8](#15-bước-8-code-đổi-có-làm-đầu-ra-lệch-không) · [Bước 9: gate3](#16-bước-9-gate3) · [Bước 10](#17-bước-10-ghi-và-lưu-sổ) · [Kết thúc](#18-kết-thúc-lần-chạy) · [Hai ví dụ thật](#19-hai-ví-dụ-thật-của-phần-2) · [Bảng tra](#20-bảng-tra-phần-2-ai-quyết-định-việc-gì) · [Hỏi đáp](#21-câu-hỏi-dễ-gặp-ở-phần-2)

---

# Phần 1: từ raw tới standardized

## 1. Hai bên và cách nói chuyện

| | Pipeline | Governance |
|---|---|---|
| Giữ | Dữ liệu bệnh nhân và code xử lý | Luật và sổ sách |
| Thư mục | `pipeline/` | `governance/`, mở ra ngoài qua `governance_api/` |
| Làm | Đọc tệp, lập hồ sơ, làm sạch, ghi bảng | Chấm cổng, lưu vi phạm, phiên bản, lineage, audit |
| Công cụ | Spark, Delta Lake | FastAPI, metadata DB |

Ở giữa là thư viện `governance_client/`. Pipeline gọi một hàm Python bình thường, thư viện đổi thành một lời gọi API:

```
standardize.py            governance_client             governance-api          governance/
check_gate(...)  ───►  goi("gates.check", ...)  ───►  POST /api/v1/        ───►  gates.py
                                                      gates/check
      ◄──────────────────  đạt / không đạt + danh sách lỗi  ◄──────────────────────┘
```

Ba điểm cần nhớ:

1. **Lời gọi mang theo ngữ cảnh.** Mỗi lần gọi kèm mã lần chạy (`X-Run-Id`) và tên lô (`X-Batch`). Nhờ vậy, governance biết vi phạm thuộc lần chạy nào, lô nào.
2. **Các thao tác chấm cổng chỉ dành cho pipeline.** Pipeline dùng token dịch vụ; tài khoản người dùng gọi vào sẽ bị từ chối (mã 403).
3. **Khi chấm lô, governance không đọc tệp dữ liệu.** Pipeline chỉ gửi **hồ sơ**, tức bản tóm tắt thống kê.

Nếu không đặt `GOVERNANCE_API_URL`, API chạy ngay trong tiến trình của pipeline. Các endpoint vẫn giống hệt, chỉ không đi qua mạng.

### Hồ sơ trông như thế nào

Đây là một phần hồ sơ thật của lô patient viện 123, đợt 3:

```json
{
  "so_dong": 10,
  "hop_dong": "raw_patient v1.2",
  "cot": {
    "gender": {"type": "string", "so_rong": 0,
               "vi_pham": {"conformance.allowed_values": [0, []]}},
    "weight": {"type": "float", "null_pct": 20.0, "so_rong": 2, "mean": 90.4}
  }
}
```

Đọc là: lô có 10 dòng; `gender` không có giá trị nào ngoài danh sách; `weight` là số, trống 2 ô, trung bình 90,4. Khi có giá trị sai, hồ sơ kèm tối đa 3 giá trị làm ví dụ.

---

## 2. Cây tổng thể

`[P]` pipeline · `[G]` governance

```
Tệp trong raw
│
├─ ① Đã báo gửi và đúng checksum chưa?   [G đưa danh sách, P so và quyết định]
│   ├─ chưa ─► bỏ qua [P] + lưu cảnh báo [G]
│   └─ rồi ─► lập hồ sơ bằng Spark [P]
│       │
│       └─ ② Bảng patient: gate1 → gate2   [P gửi hồ sơ, G chấm và quyết định]
│           ├─ lỗi ─► lưu vi phạm [G] ─► lô BLOCKED, bảng cùng đợt SKIPPED [P]
│           └─ đạt
│               │
│               └─ ③ vital, lab, apache: gate1 → gate2   [P gửi hồ sơ, G chấm và quyết định]
│                   ├─ bảng lỗi ─► lưu vi phạm [G], loại bảng đó [P]
│                   └─ bảng đạt
│                       │
│                       └─ ④ Viện này có thay đổi không?   [G đưa lịch sử, P so và quyết định]
│                           ├─ không ─► giữ nguyên bảng
│                           └─ có
│                               │
│                               └─ ⑤ Làm sạch [P]
│                                   ─► so đầu ra    [P gửi hồ sơ, G quyết định]
│                                   ─► ghi bảng     [G cho quyền, P ghi]
│                                   ─► lưu phiên bản, danh mục, lineage [G]
```

Bước ①, ②, ③ xét **từng lô**. Bước ④ xét **từng viện**, sau khi mọi lô đã chấm xong. Bước ⑤ xét **từng bảng** standardized. Cây của bước ⑥–⑩ nằm ở mục 12.

Hàm điều khiển toàn bộ là [`_chuan_hoa`](../../pipeline/standardize.py#L734).

---

## 3. Bước 1: Tệp đã báo gửi và còn nguyên vẹn không?

**Mục đích:** không tin mọi tệp nằm trong kho. Chỉ nhận tệp bệnh viện đã gửi chính thức và không bị sửa sau đó.

### Trước khi pipeline chạy: bệnh viện báo gửi

Khi bệnh viện gửi một đợt, governance kiểm tra tài khoản có được ghi vào bảng của viện đó không, tên đợt và đường dẫn có đúng mẫu không. Đạt thì ghi vào bảng `raw_submissions`: đường dẫn, số dòng, checksum, người gửi, thời điểm ([`record_submission`](../../governance/tiep_nhan.py#L66)).

### Diễn biến

| # | Bên | Việc |
|---|---|---|
| 1 | P | Quét tầng raw theo mẫu `hospital_<viện>/<đợt>/<loại>.csv`, đọc dòng tiêu đề, tính SHA-256 |
| 2 | G | Trả về danh sách tệp đã báo gửi kèm checksum mới nhất (`ingest.latest`) |
| 3 | P | So từng tệp: cùng đường dẫn **và** cùng checksum thì nhận, còn lại bỏ qua |
| 4 | G | Lưu cảnh báo `UNSUBMITTED_RAW_FILE` cho tệp bị bỏ qua |
| 5 | G | Trả về các đổi tên cột đã duyệt (`schema.approvals`) |
| 6 | P | Gắn đổi tên vào đúng tệp, ví dụ đọc `weight` như `admissionweight` |
| 7 | G | Ghi lineage từ sổ đăng ký nguồn; cảnh báo nguồn định nghĩa cột khác hợp đồng (`SEMANTIC_MISMATCH`) |
| 8 | G | Kiểm tra pipeline có quyền đọc từng bảng raw không, ghi audit; không có quyền thì dừng |
| 9 | G | Trả về hợp đồng dữ liệu và các hồ sơ đã tính ở lần trước |
| 10 | P | Dùng Spark lập hồ sơ cho tệp mới hoặc bị sửa, rồi gửi lên để governance lưu lại |

**Ai quyết định:** pipeline, dựa trên danh sách của governance.

### Vì sao làm vậy

- **Checksum** là dấu vân tay của tệp. Đổi một ký tự thì checksum khác hẳn.
- **Lưu hồ sơ theo checksum:** tệp không đổi thì không phải tính lại. Tệp có đổi tên cột đã duyệt thì luôn tính lại, vì hồ sơ phụ thuộc cả việc đổi tên.
- **Gom tệp theo dòng tiêu đề:** Spark đọc nhiều CSV một lúc thì khớp cột theo vị trí, không theo tên. Gom các tệp cùng tiêu đề rồi mới nối theo tên thì cột không bị lệch.

Code: [`tim_file_gui`](../../pipeline/standardize.py#L147), [`ap_doi_ten_da_duyet`](../../pipeline/standardize.py#L112), [`lap_ho_so`](../../pipeline/standardize.py#L214), [`doc_csv_spark`](../../pipeline/standardize.py#L191).

---

## 4. Bước 2: Bảng patient qua gate1 rồi gate2

**Mục đích:** kiểm tra bảng bệnh nhân trước, vì sinh hiệu, xét nghiệm và GCS đều phải gắn vào một bệnh nhân.

### Diễn biến

| # | Bên | Việc |
|---|---|---|
| 1 | P | Nếu tệp từng được nhận mà nay checksum khác, báo để governance lưu cảnh báo `RAW_BATCH_MODIFIED` |
| 2 | P | Gửi hồ sơ của lô, yêu cầu chấm gate1 |
| 3 | G | Chấm gate1, lưu phiên bản cấu trúc, vi phạm và audit, trả về đạt hay không |
| 4 | P | Không đạt thì dừng, **không gọi gate2**. Đạt thì gửi tiếp để chấm gate2 |
| 5 | G | Chấm gate2, lưu vi phạm và audit, trả về kết quả |
| 6 | P | Kết luận lô `ACCEPTED` hoặc `BLOCKED`, gửi thông tin lô |
| 7 | G | Lưu lô vào `batch_ingestions`: tệp, checksum, số dòng, phiên bản cấu trúc, hợp đồng, kết quả |
| 8 | P | Nếu patient bị chặn, đánh dấu các bảng cùng đợt là `SKIPPED` |

**Ai quyết định:** governance quyết định đạt hay không. Pipeline thi hành kết quả đó.

### gate1: cấu trúc có đúng không?

Governance so các cột với hai thứ: **lần gửi hợp lệ gần nhất** và **hợp đồng dữ liệu** ([`_gate1`](../../governance/gates.py)).

| Phát hiện | Cột bắt buộc | Cột không bắt buộc |
|---|---|---|
| Đổi tên cột | Chặn | Cảnh báo |
| Xóa cột | Chặn | Cảnh báo |
| Sai kiểu so với hợp đồng | Chặn | Cảnh báo |
| Thêm cột mới | Chỉ ghi nhận | Chỉ ghi nhận |

Cột bắt buộc của bảng patient: `patientunitstayid`, `age`, `gender`, `admissionweight`, `unitdischargestatus`.

**Làm sao biết là đổi tên chứ không phải xóa?** Khi một cột mất và một cột mới xuất hiện, hệ thống ghép thành cặp nếu chúng cùng kiểu và có ít nhất một dấu hiệu: trung bình lệch không quá 20%, tên gần giống nhau, hoặc chỉ có đúng một cột mất và một cột mới ([`schema_registry.py`](../../governance/schema_registry.py#L106)). Đây là **phỏng đoán**, nên phải có kỹ sư duyệt mới áp dụng.

### gate2: giá trị có ổn không?

| Nhóm kiểm tra | Câu hỏi | Khi nào chặn |
|---|---|---|
| Đầy đủ | Cột cấm trống có ô trống không? | Chỉ cần **1 ô** |
| Đầy đủ | Tỷ lệ ô trống có vượt ngưỡng không? | Vượt ngưỡng **và** từ 5 ô trống trở lên |
| Tuân thủ | Có đúng kiểu số, đúng danh sách cho phép không? | Trên 1% số dòng **và** từ 5 dòng lỗi trở lên |
| Hợp lý | Có nằm trong khoảng cho phép không? | Trên 1% số dòng **và** từ 5 dòng lỗi trở lên |

Có lỗi nhưng chưa tới mức chặn thì ghi cảnh báo. Mức "5 dòng" là mặc định, để lô vài bệnh nhân không bị chặn oan vì một hai giá trị.

Một số ngưỡng trong hợp đồng:

| Bảng | Cột | Luật |
|---|---|---|
| patient | `patientunitstayid` | Số nguyên, không được trống |
| patient | `gender` | `Male`, `Female`, `Other`, `Unknown`; trống tối đa 30% |
| patient | `admissionweight` | Từ 20 đến 400 kg; trống tối đa 40% |
| patient | `unitdischargestatus` | `Alive`, `Expired`; trống tối đa 30% |
| vital | `heartrate` | Từ 20 đến 300; trống tối đa 30% |
| vital | `sao2` | Từ 0 đến 100 |
| lab | `labresult` | Phải là số; trống tối đa 30% |
| apache | `gcs` | Từ 3 đến 15 |

### Khi có vi phạm, governance làm thêm gì?

[`report_violation`](../../governance/violation_engine.py#L100):

1. Tra lineage để tìm **bảng AI-ready bị ảnh hưởng**.
2. Lưu vi phạm: loại lỗi, mức độ, viện, bảng, cột, lần chạy, lô.
3. Nếu cảnh báo này đã được kỹ sư chấp nhận rủi ro thì không mở lại.
4. Ghi vào sổ audit.

---

## 5. Bước 3: Các bảng còn lại

**Mục đích:** chấm vital, lab, apache bằng cùng hai cổng, nhưng **mỗi bảng độc lập**.

| Tình huống | Kết quả |
|---|---|
| lab lỗi, vital đạt | Chỉ lab bị loại; patient và vital vẫn dùng |
| Thiếu tệp vital hoặc lab | Đợt bị ghi là chưa đủ; các bảng khác vẫn dùng |
| Thiếu tệp apache | Không sao, bảng này không bắt buộc |
| Tệp chỉ có tiêu đề, 0 dòng | Vẫn qua gate1; gate2 không có gì để kiểm |

**Ai quyết định:** giống bước ②, governance chấm, pipeline thi hành.

Sau bước này, pipeline có danh sách lô được nhận theo từng loại bảng. Mỗi lô có một mã do governance cấp, dùng để truy nguồn gốc về sau.

Code: [`_kiem_tra_mot_dot`](../../pipeline/standardize.py#L504), [`_kiem_tra_cac_lo`](../../pipeline/standardize.py#L539).

---

## 6. Bước 4: Viện này có thay đổi không?

**Mục đích:** không xử lý lại dữ liệu của viện không đổi.

### Diễn biến

| # | Bên | Việc |
|---|---|---|
| 1 | G | Trả về phiên bản gần nhất của mỗi bảng standardized |
| 2 | P | Kiểm tra có phải dựng lại toàn bộ không (bảng bên dưới) |
| 3 | G | Trả về danh sách lô đã tạo ra phiên bản đó |
| 4 | P | So từng viện: tập lô lần này có giống lần trước không |

**Ai quyết định:** pipeline, dựa trên lịch sử của governance.

| Dựng lại **một viện** khi | Dựng lại **toàn bộ** khi |
|---|---|
| Có lô mới | Bảng chưa có phiên bản nào |
| Có lô bị sửa | Code pipeline đổi |
| Có lô vừa bị chặn hoặc vừa hết bị chặn | Hợp đồng dữ liệu đổi |
| Có đổi tên cột vừa được duyệt | Bảng bị ghi ngoài pipeline, đổi nơi lưu hoặc chưa chia theo viện |

Nếu không viện nào đổi, pipeline không đọc raw và không ghi bảng. Governance vẫn lưu một bản ghi của lần chạy này, trỏ tới phiên bản đang có.

**Vì sao làm được theo từng viện?** Kết quả của một viện chỉ phụ thuộc lô của chính viện đó, và bảng được chia phân vùng theo `source_hospital`.

Code: [`vien_can_dung_lai`](../../pipeline/standardize.py#L583).

---

## 7. Bước 5: Làm sạch, so đầu ra, ghi

### 5a. Làm sạch: pipeline tự làm

Governance chỉ cung cấp các ngưỡng trong hợp đồng.

| Dữ liệu gốc | Sau chuẩn hóa |
|---|---|
| `patientunitstayid` | `patient_id` |
| Tuổi `> 89` | `90` |
| `Male` / `Female` / giá trị khác | `M` / `F` / `U` |
| Cân nặng ngoài 20–400 kg | Để trống |
| Nhịp tim ngoài 20–300 | Để trống |
| Nhiệt độ trên 45 | Coi là °F, đổi sang °C; ngoài 30–45 °C thì để trống |
| Nhiều lần đo nhịp tim | Giữ từng lần đo trong bảng vitals, thêm trung bình vào bảng patients |
| Điểm mắt + vận động + lời nói | Cộng thành GCS; nhiều dòng thì lấy điểm thấp nhất |

Giá trị sai bị để trống, **không xóa cả dòng** bệnh nhân.

Kết quả là ba bảng:

| Bảng | Tạo từ | Mỗi dòng là |
|---|---|---|
| `standardized_patients` | patient + nhịp tim từ vital + GCS từ apache | Một lượt nằm ICU |
| `standardized_vitals` | vital | Một lần đo |
| `standardized_labs` | lab | Một kết quả xét nghiệm |

Code: [các phép chuẩn hóa](../../pipeline/standardize.py#L293).

### 5b. So đầu ra: governance quyết định

**Mục đích:** bắt lỗi do **code của nhóm** gây ra, không phải lỗi dữ liệu bệnh viện.

| # | Bên | Việc |
|---|---|---|
| 1 | P | Lập hồ sơ cho cả bảng như sau khi ghi |
| 2 | P | Gửi hồ sơ, danh sách lô đầu vào và mã phiên bản code |
| 3 | G | Tìm phiên bản cũ để so. Code và hợp đồng không đổi thì cho qua |
| 4 | P | Nếu đầu vào cũng đổi, tính riêng hồ sơ các viện có đầu vào giống hệt lần trước để so cho công bằng |
| 5 | G | So và kết luận |

Coi là **lệch** khi thêm, bớt hoặc đổi kiểu cột; trung bình lệch quá 20%; tỷ lệ ô trống tăng hơn 10 điểm phần trăm; hoặc số dòng khác nhau dù cùng đầu vào.

| Tình huống khi lệch | Kết quả |
|---|---|
| Code đổi, so được trên cùng đầu vào | **Chặn**, vì nguyên nhân là code |
| Code và dữ liệu cùng đổi, không tách được | Cảnh báo |
| Chỉ hợp đồng đổi | Cảnh báo |
| Kỹ sư đã duyệt phiên bản code đó | Cho ghi |

Bảng nào bị chặn thì không ghi bảng đó. Riêng `standardized_patients` bị chặn thì **không ghi bảng nào**.

Code: [`_kiem_tra_va_ghi`](../../pipeline/standardize.py#L707), [`pipeline_drift.py`](../../governance/pipeline_drift.py).

### 5c. Ghi và lưu sổ: hai bên nối tiếp

| # | Bên | Việc |
|---|---|---|
| 1 | G | Kiểm tra pipeline có quyền ghi bảng không, ghi audit |
| 2 | P | Ghi Delta Lake, chỉ thay phần của các viện vừa dựng lại |
| 3 | P | Tính checksum và số phiên bản Delta của bảng vừa ghi |
| 4 | G | Lưu phiên bản bảng cùng danh sách lô đầu vào (**provenance**) |
| 5 | G | Cập nhật danh mục dữ liệu: vị trí, số dòng, cột nhạy cảm |
| 6 | P | Bộ theo dõi OpenLineage trong Spark sinh sự kiện của lệnh ghi |
| 7 | G | Đổi sự kiện thành quan hệ giữa các cột (**lineage**); báo `LINEAGE_CHANGED` nếu khác lần trước |

Ghi Delta là một giao dịch: lỗi giữa chừng thì phiên bản cũ vẫn nguyên. Lỗi khi thu lineage không làm dừng pipeline.

Code: [`_ghi_bang_standardized`](../../pipeline/standardize.py#L452).

### Khi cả lần chạy kết thúc

Sau khi làm xong tầng AI-ready, governance chốt trạng thái: `SUCCESS` (không có lỗi chặn), `PARTIAL` (có phần bị chặn), `BLOCKED` (không tạo được bảng nào) hoặc `FAILED` (lỗi vận hành). Các vi phạm cũ đã hết lỗi được tự chuyển sang `RESOLVED`.

---

## 8. Hai ví dụ thật

### Ví dụ 1: viện 123 đổi tên cột cân nặng

**Lần 1, lúc 15:02.** Tệp patient đợt 3 của viện 123 (10 dòng) có cột `admissionweight` bị đổi thành `weight`.

| Bước | Bên | Diễn biến |
|---|---|---|
| ① | P | Tệp đã báo gửi, đúng checksum, được nhận. Spark lập hồ sơ |
| ② | G | Lưu `RAW_BATCH_MODIFIED`: đợt này từng được nhận, nay nội dung khác |
| ② | G | gate1 thấy mất `admissionweight`, có thêm `weight` → `SCHEMA_COLUMN_RENAMED`, **chặn** |
| ② | G | Tra lineage: ảnh hưởng tới `ai_ready_encounters` |
| ② | P | Lô patient `BLOCKED`; vital, lab, apache cùng đợt `SKIPPED` |
| ④ | P | Viện 123 mất một đợt so với lần trước → dựng lại viện này |
| ⑤ | P, G | Ghi bảng mới |

Kết quả: 44 lô được nhận, 1 bị chặn, 3 bị bỏ qua. Bảng patients còn **4.085** dòng, thiếu đúng 10 bệnh nhân của lô bị chặn. Lần chạy là `PARTIAL`. Các viện khác vẫn dùng được bình thường.

**Kỹ sư xử lý.** `engineer_alice` xem sự cố và duyệt "`weight` chính là `admissionweight`".

**Lần 2, lúc 15:03.** Pipeline đọc cột `weight` dưới tên `admissionweight`. Lô qua cả hai cổng, cả 48 lô được nhận, bảng trở lại **4.095** dòng. Sổ ghi rõ `weight -> admissionweight (duyệt #1)`. Sự cố tự chuyển sang `RESOLVED`.

### Ví dụ 2: code đổi cân nặng sang pound

Lần này dữ liệu bệnh viện hoàn toàn đúng, còn code có lỗi giả lập: nhân cân nặng với 2,20462.

| Bước | Bên | Diễn biến |
|---|---|---|
| ①②③ | P, G | Cả 48 lô đạt, vì dữ liệu raw không sai |
| ④ | P | Mã code khác lần trước → dựng lại toàn bộ |
| ⑤a | P | Làm sạch bằng code lỗi |
| ⑤b | G | Cùng đầu vào mà cân nặng trung bình từ **81,5 thành 179,7** (+120%) → `PIPELINE_OUTPUT_DRIFT`, **chặn** |
| ⑤c | – | Không ghi bảng standardized nào, bản cũ còn nguyên. AI-ready lần này được dựng từ bản cũ đúng đó |

Giá trị 179,7 vẫn nằm trong khoảng 20–400 kg, nên luật khoảng giá trị không bắt được. Phải so với phiên bản cũ mới thấy.

---

## 9. Bảng tra: ai quyết định việc gì

| Việc | Ai quyết định | Bên kia góp gì |
|---|---|---|
| Tệp có được nhận vào không (①) | Pipeline | G đưa danh sách đã báo gửi |
| Lô đạt gate1, gate2 không (②③) | **Governance** | P gửi hồ sơ |
| Bỏ qua các bảng cùng đợt khi patient lỗi (②) | Pipeline | G lưu trạng thái |
| Viện nào cần dựng lại (④) | Pipeline | G đưa lịch sử phiên bản và lô |
| Làm sạch thế nào (⑤a) | Pipeline | G đưa ngưỡng trong hợp đồng |
| Đầu ra có bị lệch do code không (⑤b) | **Governance** | P gửi hồ sơ và mã code |
| Có được đọc, ghi bảng không | **Governance** | P xin quyền trước khi làm |
| Trạng thái lần chạy, vi phạm đã hết chưa | **Governance** | P báo kết thúc |
| Duyệt đổi tên cột, duyệt code | **Kỹ sư dữ liệu** | Hai bên áp dụng kết quả |

Xem trên dashboard:

| Muốn xem | Trang |
|---|---|
| Vi phạm và bảng bị ảnh hưởng | Sự cố & vi phạm |
| Lô nào tạo ra phiên bản nào | Lịch sử tạo dữ liệu |
| Cột nào đi vào cột nào | Nguồn gốc |
| Ai đọc, ghi, chấm cổng lúc nào | Nhật ký audit |
| Hợp đồng, nguồn và ánh xạ | Danh mục dữ liệu |

---

## 10. Câu hỏi dễ gặp

**Vì sao không để pipeline tự kiểm tra luôn?**
Tách ra thì luật nằm ở một chỗ, mọi pipeline dùng chung, và người viết code xử lý không tự chấm bài của mình. Đổi ngưỡng trong hợp đồng cũng không phải sửa code pipeline.

**Vì sao governance không đọc thẳng dữ liệu?**
Để dữ liệu bệnh nhân ở lại phía pipeline. Governance chỉ cần các số đếm để chấm, nên cũng không phải tải lại hàng trăm nghìn dòng.

**Hồ sơ có lộ dữ liệu không?**
Hồ sơ chủ yếu là số đếm và trung bình, nhưng có kèm tối đa 3 giá trị sai làm ví dụ cho mỗi luật. Nên nói "chỉ gửi bản tóm tắt", không nên nói "không gửi bất kỳ giá trị nào".

**Hai cổng có bắt hết lỗi không?**
Không. Ví dụ, viện 146 gửi glucose sai đơn vị: vẫn là số nên qua cả gate1 và gate2. Lỗi này được gate3 bắt ở bước tạo AI-ready, vì trung vị của lô là 10,2 trong khi toàn hệ thống là 120.

**Pipeline cố tình không gọi governance thì sao?**
Người có tài khoản quản trị kho vẫn ghi thẳng được vào bảng. Nhưng trước khi tạo AI-ready, hệ thống so checksum của bảng; không khớp phiên bản nào đã ghi thì chặn với lỗi `PROVENANCE_UNVERIFIED`. Nếu bảng bị đưa về đúng một phiên bản cũ hợp lệ thì hệ thống chưa nhận ra.

**Một lô lỗi có làm dừng cả hệ thống không?**
Không. Lô lỗi bị loại, các lô và các viện khác vẫn chạy tiếp. Lần chạy được ghi là `PARTIAL`.

---

## Tóm tắt phần 1 để nói trong một phút

> "Pipeline giữ dữ liệu, governance giữ luật. Khi một lô vào hệ thống, pipeline đối chiếu với danh sách đã báo gửi để chắc rằng tệp chính thức và còn nguyên vẹn. Sau đó, pipeline dùng Spark lập hồ sơ thống kê và gửi sang governance.
>
> Governance chấm gate1 về cấu trúc, rồi gate2 về giá trị. Bảng bệnh nhân được chấm trước, vì các bảng khác phụ thuộc vào nó. Lô lỗi bị loại và lưu thành sự cố, kèm danh sách bảng AI-ready bị ảnh hưởng.
>
> Với các lô đạt, pipeline chỉ dựng lại những viện có thay đổi và làm sạch dữ liệu. Trước khi ghi, governance so với phiên bản cũ để bắt lỗi do code. Ghi xong, governance lưu phiên bản, nguồn gốc và lineage, nên mỗi bảng đều truy ngược được về đúng các lô đã tạo ra nó."

---

# Phần 2: từ standardized lên AI-ready

## 11. Đi tiếp: phần này khác phần trước ở đâu

Các lô đã qua gate1, gate2 giờ nằm trong ba bảng standardized. Phần này biến ba bảng đó thành ba bảng AI-ready để nhóm nghiên cứu dùng.

| | Phần 1: raw → standardized | Phần 2: standardized → AI-ready |
|---|---|---|
| Đơn vị kiểm tra | Từng **lô** | Cả **bảng** |
| Câu hỏi chính | Lô này có đúng cấu trúc và giá trị không? | Cả bộ dữ liệu có che danh tính và dùng tốt cho AI không? |
| Cổng | gate1, gate2 | gate3 |
| Mã bệnh nhân | Còn mã gốc | Đã thay bằng mã giả danh |
| Cách dựng | Chỉ dựng lại viện có thay đổi | Luôn dựng lại cả bảng, vì gate3 cần nhìn toàn bộ dữ liệu |

Ba bảng đầu ra:

| Bảng | Tạo từ | Mỗi dòng là |
|---|---|---|
| `ai_ready_encounters` | `standardized_patients` | Một lượt nằm ICU |
| `ai_ready_vitals` | `standardized_vitals`, lọc theo `standardized_patients` | Một lần đo sinh hiệu |
| `ai_ready_labs` | `standardized_labs`, lọc theo `standardized_patients` | Một kết quả xét nghiệm |

Đây là bảng **tổng quát**: không lọc nhóm bệnh nhân, không gom đặc trưng, không đặt nhãn cho một bài toán cụ thể. Người dùng tự làm các việc đó.

Khớp với báo cáo, mục "Bước 2 – Standardized → AI-ready":

| Trong tài liệu này | Trong báo cáo |
|---|---|
| Bước 6 | Ý 1: xác minh đầu vào |
| Bước 7 | Ý 2 và 3: giả danh hóa, dựng ba bảng |
| Bước 8 và 9 | Ý 4: kiểm tra lệch đầu ra, rồi gate3 |
| Bước 10 | Ý 5: ghi bảng, lập datasheet, thu lineage |

Hàm điều khiển là [`_tao_gold`](../../pipeline/build_ai_ready.py#L219).

---

## 12. Cây tổng thể của phần 2

`[P]` pipeline · `[G]` governance

```
Ba bảng standardized
│
├─ ⑥ Bảng này có đúng do pipeline ghi không?   [P tính checksum, G tra sổ và quyết định]
│   ├─ không ─► lưu PROVENANCE_UNVERIFIED [G] ─► dừng, không dựng bảng AI-ready nào [P]
│   └─ có ─► xin quyền đọc [G cho quyền] ─► đọc bảng [P]
│       │
│       └─ ⑦ Giả danh và dựng bảng AI-ready trong bộ nhớ [P]
│           │
│           │   Từ đây làm lần lượt cho encounters, vitals, labs
│           │
│           └─ ⑧ Code đổi có làm đầu ra lệch không?   [P gửi hồ sơ, G quyết định]
│               ├─ lệch do code ─► lưu vi phạm [G] ─► không ghi bảng này, giữ bản cũ
│               └─ đạt
│                   │
│                   └─ ⑨ gate3: riêng tư + chất lượng cả bộ   [P gửi số liệu, G chấm và quyết định]
│                       ├─ có lỗi chặn ─► lưu vi phạm + báo cáo [G] ─► không ghi bảng này, giữ bản cũ
│                       └─ đạt ─► lưu báo cáo + datasheet [G]
│                           │
│                           └─ ⑩ Ghi bảng   [G cho quyền, P ghi]
│                               ─► lưu phiên bản, danh mục, lineage [G]
│
└─ Kết thúc: tra bảng bị ảnh hưởng, đối chiếu kho, chốt trạng thái lần chạy
```

Bước ⑥ xét **chung cả ba bảng đầu vào**: một bảng không rõ nguồn gốc là dừng hết. Bước ⑧, ⑨, ⑩ xét **riêng từng bảng đầu ra**: labs bị chặn thì encounters và vitals vẫn được ghi.

---

## 13. Bước 6: Bảng standardized có đúng do pipeline ghi không?

**Mục đích:** nếu ai đó sửa thẳng bảng standardized, dữ liệu sẽ không đi qua cổng nào. Bước này chặn trường hợp đó.

### Diễn biến

Làm lần lượt cho patients, vitals, labs:

| # | Bên | Việc |
|---|---|---|
| 1 | P | Kiểm tra bảng có tồn tại không |
| 2 | P | Tính checksum từ các tệp Parquet của phiên bản Delta hiện tại |
| 3 | G | Tìm trong sổ `dataset_versions` xem có phiên bản nào của bảng này mang checksum đó không |
| 4 | G | Có thì trả về mã phiên bản. Không có thì lưu vi phạm `PROVENANCE_UNVERIFIED`, mức chặn |
| 5 | P | Ghi nhớ mã phiên bản làm đầu vào, để sau này truy nguồn gốc |
| 6 | G | Kiểm tra `pipeline_service` có quyền đọc bảng không, ghi audit |
| 7 | P | Đọc bảng bằng Spark |

**Ai quyết định:** governance quyết định bảng có rõ nguồn gốc không. Pipeline dừng lại nếu không.

| Tình huống | Kết quả |
|---|---|
| Thiếu bảng `standardized_patients` | Dừng, vì mọi bảng AI-ready đều cần nó |
| Thiếu `standardized_vitals` hoặc `standardized_labs` | Chỉ không dựng bảng AI-ready tương ứng |
| Một trong ba bảng không khớp checksum | Dừng cả ba bảng AI-ready |

**Giống bước 1:** bước 1 dùng checksum để tin tệp raw, bước 6 dùng checksum để tin bảng standardized.

Code: [`_doc_dau_vao`](../../pipeline/build_ai_ready.py#L201), [`verify_input`](../../governance/provenance.py#L318).

---

## 14. Bước 7: Giả danh và dựng ba bảng

Bước này pipeline tự làm. Governance chỉ cung cấp ngưỡng trong hợp đồng và sổ đăng ký nguồn.

### 7a. Giả danh hóa

```
patient_id  141234  ──►  HMAC-SHA256(khóa bí mật, "141234")  ──►  patient_hash  (64 ký tự)
person_id   ...     ──►  HMAC-SHA256(khóa bí mật, ...)       ──►  person_hash
```

- `patient_hash` là mã của **một lượt nằm ICU**. Cùng một mã gốc luôn ra cùng một mã giả danh, nên ba bảng AI-ready vẫn ghép được với nhau.
- `person_hash` là mã của **một người**. Một người có thể nằm ICU nhiều lượt. Nguồn không ghi mã người (Challenge 2012) thì cột này để trống.

**Vì sao không băm SHA-256 thường?** Mã bệnh nhân chỉ là một số nguyên nhỏ. Ai cũng có thể băm thử hết các số rồi dò ngược. HMAC cần thêm khóa bí mật, không có khóa thì không tính được.

**Khóa nằm ở đâu?** Phía pipeline giữ, governance không có. Khi chạy Spark, khóa được đưa vào qua một bảng một dòng thay vì viết thẳng vào biểu thức, để không hiện trên giao diện Spark UI.

Code: [`pseudonymize_spark`](../../governance_client/gia_danh.py#L44).

### 7b. Dựng từng bảng

**`ai_ready_encounters`:**

| Cột | Lấy từ |
|---|---|
| `patient_hash`, `person_hash` | Giả danh từ `patient_id`, `person_id` |
| `source_system` | Suy từ mã viện: `eicu_demo` hoặc `challenge2012` |
| `age`, `gender`, `weight_kg`, `height_cm`, `gcs`, `icu_los_min` | Giữ nguyên giá trị |
| `bmi` | Cân nặng / (chiều cao tính bằng mét)² |
| `unitdischargestatus`, `hospitaldischargestatus` | Giữ nguyên giá trị |

Cân nặng ngoài 20–300 kg thì không tính BMI. BMI ngoài 10–80 thì để trống.

Các cột **không đưa lên**: `patient_id`, `person_id`, `source_hospital`, `source_batch`, `heartrate_mean`. Nhà nghiên cứu biết dữ liệu thuộc nguồn nào, nhưng không biết thuộc viện nào.

**`ai_ready_vitals`:** `patient_hash`, thời điểm đo, nhịp tim, huyết áp trung bình, độ bão hòa oxy, nhịp thở, nhiệt độ.

**`ai_ready_labs`:** `patient_hash`, thời điểm có kết quả, tên xét nghiệm, giá trị.

Hai bảng sự kiện chỉ giữ dòng của bệnh nhân có trong `standardized_patients`. Kiểu ghép này là `left_semi`: chỉ dùng bảng patients để **lọc**, không lấy thêm cột nào. Nhờ vậy không có "dòng mồ côi", tức lần đo không biết của bệnh nhân nào.

Đến đây bảng mới ở trong bộ nhớ của Spark, **chưa ghi** ra kho.

Code: [`build_encounters`](../../pipeline/build_ai_ready.py#L119), [`build_vitals`](../../pipeline/build_ai_ready.py#L150), [`build_labs`](../../pipeline/build_ai_ready.py#L160).

---

## 15. Bước 8: Code đổi có làm đầu ra lệch không?

**Mục đích:** giống bước 5b, bắt lỗi do code của nhóm, lần này là code dựng bảng AI-ready.

| # | Bên | Việc |
|---|---|---|
| 1 | P | Lập hồ sơ của bảng AI-ready vừa dựng |
| 2 | P | Gửi hồ sơ, mã phiên bản đầu vào và mã code |
| 3 | G | Đi ngược về các lô raw gốc để biết đầu vào có giống lần trước không |
| 4 | G | So với phiên bản cũ và kết luận |

Tiêu chí lệch giống bước 5b: cột thay đổi, trung bình lệch quá 20%, ô trống tăng hơn 10 điểm phần trăm, số dòng khác nhau dù cùng đầu vào.

**Khác bước 5b ở một điểm:** bảng AI-ready không còn cột viện nên không tách được phần của các viện không đổi. Vì vậy, nếu code và dữ liệu cùng đổi thì chỉ **cảnh báo**. Nếu code đổi mà đầu vào giống hệt thì vẫn **chặn**.

**Điểm yếu cần biết:** với cột chữ, bước này chỉ nhìn kiểu dữ liệu và tỷ lệ ô trống. Nếu code đảo `Alive` thành `Expired` thì hai thứ đó không đổi, nên bước này không thấy. Lỗi đó do gate3 bắt.

Bị chặn ở đây thì **không chạy gate3** cho bảng đó, nên cũng không có báo cáo gate3 mới.

Code: [`_kiem_tra_va_ghi`](../../pipeline/build_ai_ready.py#L170), [`pipeline_drift.py`](../../governance/pipeline_drift.py).

---

## 16. Bước 9: gate3

**Mục đích:** bắt những lỗi mà từng dòng nhìn vào đều hợp lệ, phải nhìn cả bộ dữ liệu mới thấy.

### Diễn biến

| # | Bên | Việc |
|---|---|---|
| 1 | P | Dùng Spark tính **số liệu tổng hợp**: danh sách cột, trung vị từng lô, số nhãn, số dòng trùng, số tổ hợp hiếm |
| 2 | P | Gửi số liệu đó sang governance, không gửi dòng dữ liệu nào |
| 3 | G | Chấm từng mục trong bảng dưới, xếp mức chặn hoặc cảnh báo |
| 4 | G | Lưu vi phạm, tra bảng AI-ready bị ảnh hưởng, ghi audit |
| 5 | G | Lưu báo cáo kèm datasheet vào `readiness_reports`, kể cả khi bảng bị chặn |
| 6 | G | Trả về đạt hay không: chỉ cần **một** lỗi mức chặn là không đạt |

**Ai quyết định:** governance.

### Các mục kiểm tra

| Mã | Câu hỏi | Mức khi sai |
|---|---|---|
| A0 | Có cột định danh, hoặc cột không khai báo trong hợp đồng không? | Chặn |
| A1 | Có tổ hợp tuổi + giới + nguồn nào xuất hiện dưới 5 lần không? | Cảnh báo |
| B1 | Có lô nào lệch hẳn so với toàn hệ thống không? | Từ 3 lần: chặn. Từ 2 lần: cảnh báo |
| B2 | Tỷ lệ tử vong có nằm trong khoảng hợp lý không? | Chặn |
| B3 | Có ai tử vong lúc ra ICU mà lại sống lúc ra viện không? | Trên 1% **và** từ 5 dòng: chặn. Ít hơn: cảnh báo |
| B4 | Nhãn thiếu có bị gán bừa thành 0 không? | Như B3, chỉ khi hợp đồng chọn gán 0. Hiện tại nhãn thiếu được để trống |
| B5 | Có dòng nào trùng `patient_hash` không? | Chặn |
| B6 | Có người nào nằm ICU nhiều lượt không? | Cảnh báo |

`ai_ready_encounters` chạy đủ các mục. `ai_ready_vitals` và `ai_ready_labs` chỉ chạy **A0 và B1**, vì hai bảng này không có nhãn, và một bệnh nhân có nhiều dòng là bình thường.

### Giải thích từng mục

**A0. Cột định danh.** Cột được đánh dấu nhạy cảm ở bất kỳ hợp đồng nào thì không được có mặt. Cột lạ chưa khai báo cũng bị chặn, để tầng AI-ready chỉ chứa đúng những gì đã duyệt.

**A1. k-anonymity.** Dù đã giả danh, một cụ 90 tuổi duy nhất trong nguồn vẫn có thể bị nhận ra. Mục này đếm các tổ hợp hiếm như vậy. Chỉ cảnh báo, không tự xóa dòng.

**B1. Phân phối giữa các lô.** Đây là mục bắt sai đơn vị đo, tính theo ba nấc:

```
Mỗi bệnh nhân  ─► trung vị các lần đo của người đó
Mỗi lô         ─► trung vị của các bệnh nhân trong lô
Toàn hệ thống  ─► trung vị của tất cả bệnh nhân
                  So lô với toàn hệ thống: lệch bao nhiêu lần?
```

- Lấy theo bệnh nhân trước, để một người đo quá nhiều lần không kéo lệch cả lô.
- Chỉ xét lô có từ **10 bệnh nhân** có biến đó. Lô nhỏ hơn dễ lệch do ngẫu nhiên.
- Ngưỡng 3 lần nhắm vào lỗi như glucose mg/dL và mmol/L, chênh nhau 18 lần.
- Tính trên bảng standardized, vì ở đó còn cột cho biết dòng thuộc lô nào.
- Bảng labs chỉ so 8 nhóm: creatinine, bun, lactate, wbc, hemoglobin, platelets, bilirubin, glucose.

**B2. Tỷ lệ nhãn.** Tỷ lệ `Expired` phải nằm trong 3–30% cho toàn bảng, 4–15% với eICU, 8–20% với Challenge 2012. Ra ngoài thì nghi code đảo nhãn. Dưới 200 dòng thì bỏ qua vì chưa đủ để đánh giá.

**B6. Một người nhiều lượt.** Nhắc người dùng chia tập huấn luyện và kiểm tra theo `person_hash`. Nếu không, cùng một người có thể nằm ở cả hai tập và kết quả mô hình sẽ đẹp giả.

### Kết quả thật của lần chạy mới nhất

| Mục | `ai_ready_encounters`, 4.095 dòng | Kết quả |
|---|---|---|
| A0 | Không có cột định danh, không có cột lạ | Đạt |
| A1 | 73 dòng (1,8%) thuộc tổ hợp hiếm | Cảnh báo |
| B1 | Tuổi của 3 lô viện 146: trung vị 29, toàn hệ thống 67, lệch 2,3 lần | Cảnh báo |
| B2 | 565/4.095 = 13,8% tử vong, trong khoảng 3–30% | Đạt |
| B2, riêng eICU | Chỉ có 95 dòng, dưới 200 | Bỏ qua |
| B3 | 0 trường hợp mâu thuẫn | Đạt |
| B5 | 0 dòng trùng | Đạt |
| B6 | 17 người nằm nhiều lượt, chiếm 82/95 lượt có mã người | Cảnh báo |

Bảng này có 5 cảnh báo (B1 tính 3, vì có 3 lô), không có lỗi chặn, nên được ghi. `ai_ready_vitals` và `ai_ready_labs` không có cảnh báo nào.

### Datasheet

Là bản mô tả đi kèm bảng, chỉ để đọc chứ không chấm đạt hay trượt: mục đích sử dụng, định nghĩa nhãn, nguồn và giấy phép, thời gian thu thập, hạn chế, từ điển cột. Báo cáo gate3 kèm thêm số dòng và tỷ lệ nhãn theo nguồn, giới, nhóm tuổi.

Code: [`tinh_thong_ke`](../../governance_client/thong_ke_ai.py#L206) ở phía pipeline, [`check_readiness_stats`](../../governance/readiness.py#L388) ở phía governance, luật nằm ở mục `readiness` trong [hợp đồng encounters](../../contracts/ai_ready_encounters.yaml).

---

## 17. Bước 10: Ghi và lưu sổ

| # | Bên | Việc |
|---|---|---|
| 1 | G | Kiểm tra pipeline có quyền ghi bảng AI-ready không, ghi audit |
| 2 | P | Ghi đè cả bảng Delta, tạo một phiên bản mới |
| 3 | P | Tính checksum và số phiên bản Delta của bảng vừa ghi |
| 4 | G | Lưu phiên bản, kèm **mã các phiên bản standardized** đã dùng (provenance) |
| 5 | G | Cập nhật danh mục: vị trí, số dòng, hợp đồng, chủ sở hữu |
| 6 | P | OpenLineage trong Spark sinh sự kiện của lệnh ghi |
| 7 | G | Đổi sự kiện thành quan hệ giữa các cột (lineage) |

**Truy ngược được tới đâu?** Lấy bảng labs của lần chạy mới nhất:

```
ai_ready_labs (phiên bản #44)
├─ standardized_patients (#39)
└─ standardized_labs (#40)
    └─ đi tiếp về raw: tổng cộng 48 lô, mỗi lô có tệp gốc và checksum
```

**Nếu bảng bị chặn ở bước 8 hoặc 9** thì không chạy bước này. Bảng AI-ready trong kho vẫn là phiên bản đúng trước đó, người dùng vẫn đọc bình thường.

Code: [`_kiem_tra_va_ghi`](../../pipeline/build_ai_ready.py#L170), [`write_table_spark`](../../governance_client/kho.py).

---

## 18. Kết thúc lần chạy

| # | Bên | Việc |
|---|---|---|
| 1 | G | Tra lại bảng AI-ready bị ảnh hưởng cho các vi phạm chưa tra được, vì lần chạy đầu tiên chỉ có lineage **sau khi** ghi bảng |
| 2 | G | Đối chiếu kho với danh mục; thứ gì nằm trong kho mà chưa đăng ký thì cảnh báo `UNREGISTERED_DATASET` |
| 3 | P | Báo kết thúc |
| 4 | G | Chốt trạng thái lần chạy và tự đóng các vi phạm đã hết lỗi |

| Trạng thái | Khi nào |
|---|---|
| `SUCCESS` | Có đầu ra, không có lỗi mức chặn |
| `PARTIAL` | Có đầu ra, nhưng có lô hoặc bảng bị chặn |
| `BLOCKED` | Không tạo được phiên bản bảng nào |
| `FAILED` | Chương trình gặp lỗi vận hành |

Sau đó, nhà nghiên cứu chỉ đọc được tầng AI-ready. Họ không có quyền đọc raw và standardized.

Code: [`buoc_hoan_tat`](../../pipeline/run_pipeline.py), [`finish_run`](../../governance/provenance.py#L135).

---

## 19. Hai ví dụ thật của phần 2

### Ví dụ 3: viện 146 gửi glucose sai đơn vị

**Lần 1, lúc 15:05:14.** Tệp lab đợt 3 của viện 146 ghi glucose theo mmol/L thay vì mg/dL.

| Bước | Bên | Diễn biến |
|---|---|---|
| ①–③ | P, G | Cả 48 lô được nhận. Giá trị khoảng 10 vẫn là số hợp lệ nên gate1, gate2 không chặn |
| ④⑤ | P, G | Ghi `standardized_labs`, trong đó **có** giá trị sai |
| ⑥⑦ | P, G | Nguồn gốc hợp lệ, dựng ba bảng AI-ready |
| ⑧ | G | Code không đổi, cho qua |
| ⑨ | G | encounters và vitals đạt. Với labs: trung vị glucose của lô là **10,2**, toàn hệ thống **120**, lệch **11,8 lần** trên 10 bệnh nhân → `DISTRIBUTION_INCONSISTENCY`, **chặn** |
| ⑩ | P | Ghi encounters và vitals. **Không ghi** `ai_ready_labs`, bản đúng trước đó còn nguyên |

Lần chạy là `PARTIAL`. Vi phạm được lưu vào `standardized_labs`, vì đó là nơi chứa dữ liệu sai, và chỉ rõ bảng bị ảnh hưởng là `ai_ready_labs`.

**Lần 2, lúc 15:05:47.** Viện 146 gửi lại tệp đúng đơn vị. gate3 đạt, `ai_ready_labs` có phiên bản mới gồm 245.758 dòng, vi phạm tự chuyển sang `RESOLVED`. Lần chạy là `SUCCESS`.

### Ví dụ 4: có người sửa thẳng bảng standardized

Một job Spark bên ngoài ghi đè `standardized_patients`, chỉ sửa **một ô** cân nặng thành 999.

| Bước | Bên | Diễn biến |
|---|---|---|
| ⑥ | P | Tính checksum của bảng |
| ⑥ | G | Không khớp phiên bản nào trong sổ → `PROVENANCE_UNVERIFIED`, **chặn** |
| ⑦–⑩ | – | Không chạy. Ba bảng AI-ready giữ nguyên bản cũ |

Lần thử này chỉ chạy riêng phần AI-ready và kết thúc với trạng thái `BLOCKED`. Khi chạy lại **cả** pipeline, bước 4 thấy bảng không còn là phiên bản pipeline đã ghi, nên dựng lại toàn bộ từ raw. Dữ liệu trở về đúng, vi phạm được đóng.

---

## 20. Bảng tra phần 2: ai quyết định việc gì

| Việc | Ai quyết định | Bên kia góp gì |
|---|---|---|
| Bảng standardized có rõ nguồn gốc không (⑥) | **Governance** | P tính checksum |
| Dừng cả ba bảng khi đầu vào không rõ nguồn gốc (⑥) | Pipeline | G trả kết quả tra sổ |
| Giả danh thế nào, bảng có những cột nào (⑦) | Pipeline | G đưa hợp đồng, sau đó gate3 kiểm tra lại |
| Đầu ra có lệch do code không (⑧) | **Governance** | P gửi hồ sơ và mã code |
| Bộ dữ liệu có đủ điều kiện lên AI-ready không (⑨) | **Governance** | P tính số liệu bằng Spark |
| Có được đọc, ghi bảng không (⑥⑩) | **Governance** | P xin quyền trước khi làm |
| Chấp nhận rủi ro của một **cảnh báo** | **Kỹ sư dữ liệu** | G lưu lý do; lỗi mức chặn thì không chấp nhận được |

Xem trên dashboard:

| Muốn xem | Trang |
|---|---|
| Kết quả gate3, datasheet, nhãn theo nhóm | Dữ liệu AI-ready |
| Bảng AI-ready tạo từ lô nào | Lịch sử tạo dữ liệu |
| Vi phạm gate3 | Sự cố & vi phạm |
| Thử quyền đọc của từng vai trò | Quyền của tôi |

---

## 21. Câu hỏi dễ gặp ở phần 2

**Đã có gate1, gate2, sao còn cần gate3?**
gate1, gate2 chỉ nhìn một lô. Glucose bằng 10 vẫn là số hợp lệ. Chỉ khi so với các lô khác mới thấy cả lô thấp hơn khoảng 12 lần.

**gate3 có bắt hết lỗi sai đơn vị không?**
Không. Lô dưới 10 bệnh nhân không được so, và lệch dưới 3 lần thì không chặn. Trong thực nghiệm của báo cáo, cả **20/20 lượt sai đơn vị đều lọt**, vì các lô đó quá nhỏ. Khi thử riêng trên lô từ 10 bệnh nhân, gate3 chặn được **cả 2 lượt glucose**; lượt cân nặng theo pound lệch 2,0 lần nên chỉ cảnh báo.

**Sao không hạ ngưỡng 10 bệnh nhân để bắt được nhiều hơn?**
Vì sẽ chặn nhầm. Báo cáo có so với cấu hình Great Expectations thêm kiểm tra phân phối, không yêu cầu số bệnh nhân tối thiểu: bắt được 19/20 lượt sai đơn vị nhưng chặn nhầm 129 lô sạch (6,4%). Hệ thống của nhóm không chặn nhầm lô nào.

**Dữ liệu sai đã nằm trong standardized thì có sao không?**
Có hạn chế: gate3 chặn ở cửa AI-ready, không gỡ dữ liệu sai khỏi standardized. Chuyên viên phân tích đọc tầng standardized vẫn thấy giá trị đó. Vi phạm được gắn vào đúng bảng standardized để người dùng biết.

**Một lô sai mà giữ lại cả bảng labs thì có quá tay không?**
Đây là đánh đổi. Ở bước 2, 3 chỉ lô lỗi bị loại. Ở gate3 thì cả bảng labs không được cập nhật cho tới khi lô sai được sửa. Đổi lại, người dùng không bao giờ đọc phải bảng lẫn đơn vị, và vẫn có bản đúng gần nhất để dùng.

**Giả danh rồi thì có phải ẩn danh hoàn toàn không?**
Không. Người giữ khóa vẫn tính lại được mã, và tổ hợp hiếm vẫn có thể gợi ra danh tính. Vì vậy nên nói "**giả danh hóa**", không nói "ẩn danh hoàn toàn". A1 dùng để cảnh báo phần rủi ro còn lại.

**Code đảo nhãn sống và tử vong thì ai bắt?**
gate3, mục B2. Trong báo cáo, khi đảo nhãn, tỷ lệ tử vong thành 87,8%, nằm ngoài khoảng 3–30% nên bị chặn.

**Mọi luật trong hợp đồng AI-ready đều được chấm chứ?**
Không, đừng nói như vậy. gate3 chấm danh sách cột và mục `readiness`. Các luật từng cột như `max_null_pct` trong hợp đồng AI-ready hiện **không** được dùng để chặn. Ví dụ, `height_cm` đang trống 46,69% trong khi hợp đồng ghi tối đa 40%, bảng vẫn được ghi.

**Có huấn luyện mô hình không?**
Không. Phạm vi đồ án dừng ở bảng AI-ready đã kiểm định và truy được nguồn gốc.

---

## Tóm tắt phần 2 để nói trong một phút

> "Trước khi tạo dữ liệu cho AI, hệ thống kiểm tra checksum để chắc rằng bảng standardized do chính pipeline ghi. Nếu có ai sửa bên ngoài thì dừng ngay.
>
> Sau đó, pipeline thay mã bệnh nhân bằng mã giả danh HMAC và dựng ba bảng: lượt nằm viện, sinh hiệu và xét nghiệm. Khóa giả danh nằm ở phía pipeline, governance không giữ.
>
> Mỗi bảng qua hai lần kiểm tra. Lần một so với phiên bản cũ để bắt lỗi do code. Lần hai là gate3, nhìn cả bộ dữ liệu: có lộ danh tính không, có lô nào lệch đơn vị không, tỷ lệ nhãn có hợp lý không. Pipeline chỉ gửi số liệu tổng hợp, governance chấm.
>
> Bảng không đạt thì không được ghi, người dùng vẫn có phiên bản đúng trước đó. Bảng đạt thì được ghi kèm datasheet, lineage và danh sách phiên bản đầu vào, nên truy ngược được về từng lô gốc."
