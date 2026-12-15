# Tài liệu Lý thuyết Chi tiết: Phần IV – VI

Tài liệu tổng hợp cơ sở lý thuyết, thiết kế kỹ thuật và ánh xạ trực tiếp với mã nguồn của hệ thống cho **Phần IV (Giám sát schema & phiên bản)**, **Phần V (Bảo vệ thông tin người bệnh, phân quyền & nhật ký kiểm toán)** và **Phần VI (Phát hiện vi phạm do thay đổi pipeline & schema)**.

---

## Phần IV: Giám sát thay đổi Schema và Phiên bản

> **Vị trí trong luồng xử lý:** Phần IV diễn ra ở **3 điểm**: (1) **Trước và tại `gate1`** (áp dụng ánh xạ đã duyệt khi đọc file `raw` và kiểm tra cấu trúc từng lô), (2) **Ngoài luồng chạy** (kỹ sư duyệt đổi tên cột trên Dashboard/API), và (3) **Lúc ghi Delta Lake** ở cả tầng `Standardized` và `AI-ready` (lưu 3 loại phiên bản).

### 1. Lý thuyết nền tảng
Trong hệ thống tích hợp dữ liệu đa bệnh viện, cấu trúc tệp nguồn (`raw`) không cố định theo thời gian: bệnh viện có thể đổi tên cột, thêm cột mới, xóa cột hoặc thay đổi kiểu dữ liệu mà không báo trước. Nếu pipeline không kiểm soát **tiến hóa lược đồ (Schema Evolution)**, dữ liệu sai cấu trúc sẽ làm gãy luồng xử lý hoặc âm thầm làm sai lệch đặc trưng huấn luyện AI.

Hệ thống giải quyết bằng hai cơ chế kết hợp:
1. **Schema Registry (Sổ đăng ký cấu trúc):** Lưu vết toàn bộ lịch sử schema của từng bảng (`schema_versions`) và tự động so sánh cấu trúc lô mới với **phiên bản hợp lệ gần nhất (baseline)** của chính bảng/bệnh viện đó.
2. **Quản lý phiên bản đa chiều (Multi-dimensional Versioning):** Không chỉ đánh số phiên bản dữ liệu, hệ thống gắn kết chặt chẽ phiên bản của **mã nguồn pipeline**, **hợp đồng dữ liệu**, và **bảng dữ liệu đầu ra** để đảm bảo tính tái lập (*reproducibility*) và khả năng truy vết.

### 2. Phân loại thay đổi Schema và Heuristic phát hiện đổi tên cột
- **Giai đoạn thực thi:** **Tại `gate1`** (ngay khi kiểm tra từng lô dữ liệu `raw` mới gửi lên, trước khi vào `gate2` kiểm tra giá trị).

Trong [governance/schema_registry.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/schema_registry.py), mỗi lô dữ liệu được trích xuất hồ sơ cột (`type`, `null_pct`, `mean`) và đối chiếu với schema chuẩn theo 4 loại thay đổi:

| Loại thay đổi | Cách phát hiện | Mức độ tại `gate1` ([gates.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/gates.py)) |
|---|---|---|
| `COLUMN_ADDED` | Có ở lô mới, không có ở baseline | `INFO` (cho qua, ghi nhận thông tin) |
| `COLUMN_REMOVED` | Có ở baseline, mất ở lô mới và không ghép được đổi tên | `BREAKING` (chặn) nếu cột `required: true`; `WARNING` nếu không bắt buộc |
| `COLUMN_RENAMED` | Một cột mất + một cột mới thỏa điều kiện ghép cặp | `BREAKING` (chặn) nếu cột gốc `required: true`; `WARNING` nếu không bắt buộc |
| `TYPE_CHANGED` | Tên cột giữ nguyên nhưng kiểu logic đổi | `BREAKING` nếu sai kiểu hợp đồng & cột bắt buộc; `WARNING` nếu không bắt buộc hoặc cột ngoài hợp đồng |

**Heuristic ghép cặp đổi tên cột (`_tim_cot_doi_ten`):**
Một cột biến mất và một cột mới xuất hiện được nhận diện là **đổi tên** khi **cùng họ kiểu dữ liệu** (`int` và `float` cùng họ `number`) và thỏa mãn ít nhất một trong ba điều kiện:
1. **Phân phối giá trị gần giống:** Với cột số, độ lệch giá trị trung bình không vượt quá `20%` (`NGUONG_LECH_TRUNG_BINH = 0.20`).
2. **Tên cột gần giống:** Tỉ lệ tương đồng chuỗi theo `difflib.SequenceMatcher` $\ge 0.5$ (`NGUONG_GIONG_TEN = 0.5`).
3. **Cặp 1–1 duy nhất:** Chỉ có đúng 1 cột bị mất và 1 cột mới xuất hiện cùng họ kiểu.

### 3. Quy trình xử lý ngoại lệ: Đổi tên cột vs. Mất cột
Hệ thống phân biệt rạch ròi giữa lỗi **chỉ khác tên** và lỗi **thiếu/sai dữ liệu thực sự**:

- **Trường hợp đổi tên cột hợp lệ (ví dụ `admissionweight` $\rightarrow$ `weight`):**
  1. **Tại `gate1`:** Lô bị chặn và ghi vi phạm `SCHEMA_COLUMN_RENAMED`.
  2. **Ngoài luồng chạy (vận hành trên Dashboard/API):** Kỹ sư dữ liệu (có quyền ghi) kiểm tra và duyệt 1 lần qua `approve_rename()` ([schema_registry.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/schema_registry.py#L300-L329), giao diện tại [su_co.py](file:///home/duongdz/Downloads/clinical-data-gov/dashboard/app_pages/su_co.py#L215)), lưu ánh xạ vào bảng `schema_approvals` và ghi nhật ký kiểm toán.
  3. **Trước `gate1` ở lần chạy tiếp theo:** Pipeline tự động đổi tên cột ngay lúc đọc file `raw` ([standardize.py](file:///home/duongdz/Downloads/clinical-data-gov/pipeline/standardize.py#L112-L120)): lô đi qua cổng bình thường mà **bệnh viện không phải gửi lại file**, đồng thời vi phạm cũ tự chuyển sang trạng thái `RESOLVED`.
- **Trường hợp mất cột bắt buộc (`COLUMN_REMOVED` / `MISSING_REQUIRED_COLUMN`) hoặc lỗi `BREAKING` khác:**
  - **Không thể duyệt cho qua:** Hàm `acknowledge_violations()` từ chối chấp nhận rủi ro với mọi lỗi `BREAKING` / `CRITICAL` ([violation_engine.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/violation_engine.py#L222-L224)).
  - **Bắt buộc xử lý ở gốc:** Bệnh viện phải gửi lại lô dữ liệu đủ cột/đúng kiểu, hoặc kỹ sư phải cập nhật hợp đồng (`contracts/*.yaml`) nếu nghiệp vụ thực sự loại bỏ cột đó.
- **Trường hợp mất cột không bắt buộc (`required: false`):**
  - Mức độ chỉ là `WARNING` (lô vẫn qua cổng). Kỹ sư có thể dùng `acknowledge_violations()` (kèm lý do) để đóng cảnh báo sang trạng thái `ACKNOWLEDGED`.

### 4. Ba loại phiên bản tạo ra dữ liệu
- **Giai đoạn thực thi:** **Lúc ghi Delta Lake** (cuối giai đoạn `Chuẩn hóa` cho tầng `Standardized` và cuối giai đoạn `Tạo AI-ready` cho tầng `AI-ready`). Ngoài ra, `code_version` và `config_version` còn được kiểm tra từ **đầu lần chạy** ([run_pipeline.py](file:///home/duongdz/Downloads/clinical-data-gov/pipeline/run_pipeline.py#L75-L84)) để quyết định có cần dựng lại bảng hay không.

Mỗi bản ghi đầu ra trong bảng `dataset_versions` ([provenance.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/provenance.py#L260-L269)) lưu đồng thời cả 3 loại phiên bản:

1. **Phiên bản Code pipeline (`code_version`):**
   - Kết hợp `git describe` với mã băm SHA-256 (12 ký tự đầu) nội dung các tệp quyết định đầu ra (`pipeline/*.py`, `governance/*.py`, `governance_client/*.py`, `sources/*.yaml`) ([phien_ban_code.py](file:///home/duongdz/Downloads/clinical-data-gov/governance_client/phien_ban_code.py#L15-L52)).
   - Việc băm nội dung đảm bảo mọi chỉnh sửa code chưa commit vẫn tạo ra `code_version` khác biệt, làm căn cứ kích hoạt bộ kiểm tra lệch đầu ra ở Phần VI.
2. **Phiên bản Hợp đồng (`config_version`):**
   - Mã băm SHA-256 (12 ký tự đầu) toàn bộ nội dung `contracts/*.yaml` ([contracts.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/contracts.py#L158)).
   - Được tách riêng khỏi `code_version` vì sửa hợp đồng là thay đổi nghiệp vụ **có chủ đích**. Khi `config_version` đổi, pipeline tự phát hiện để dựng lại bảng theo luật mới ([run_pipeline.py](file:///home/duongdz/Downloads/clinical-data-gov/pipeline/run_pipeline.py#L78-L84), [standardize.py](file:///home/duongdz/Downloads/clinical-data-gov/pipeline/standardize.py#L562)), và bộ so lệch chỉ ghi cảnh báo (`WARNING`) thay vì chặn cứng.
3. **Phiên bản Bảng dữ liệu (`table_version` trên Delta Lake):**
   - Các bảng `standardized` và `ai_ready` được lưu dưới định dạng **Delta Lake**. Mỗi lần ghi tạo một phiên bản mới trong `_delta_log` kèm checksum các tệp Parquet của đúng phiên bản đó.
   - Cho phép **Time Travel** (`versionAsOf` trong Spark hoặc `DeltaTable(..., version=...)` qua `deltalake`) ([standardize.py](file:///home/duongdz/Downloads/clinical-data-gov/pipeline/standardize.py#L660), [lake/__init__.py](file:///home/duongdz/Downloads/clinical-data-gov/lake/__init__.py#L89-L92)) để mở lại đúng trạng thái dữ liệu cũ khi cần kiểm tra provenance hoặc tái lập mô hình AI.

---

## Phần V: Bảo vệ thông tin người bệnh, Phân quyền và Nhật ký kiểm toán

> **Vị trí trong luồng xử lý:** Phần V trải dài qua **4 giai đoạn**: (1) **Chuẩn hóa `Raw` $\rightarrow$ `Standardized`** (gộp tuổi), (2) **Tạo `AI-ready` & tại `gate3`** (giả danh hóa, tối thiểu hóa cột, *k*-anonymity), (3) **Mọi thao tác Đọc/Ghi ở cả 3 tầng** (RBAC & ẩn cột động lúc đọc), và (4) **Xuyên suốt mọi giai đoạn** (Audit Log).

### 1. Bốn lớp bảo vệ thông tin người bệnh (Data Privacy)
Dữ liệu y tế nhạy cảm được bảo vệ theo mô hình **phòng thủ nhiều lớp (Defense in Depth)** từ khâu tạo bảng đến khâu truy vấn:

1. **Lớp 1 — Giả danh hóa bằng HMAC-SHA256 (`Pseudonymization`):**
   - **Giai đoạn thực thi:** **Giai đoạn Tạo bảng `AI-ready`** (`Standardized` $\rightarrow$ `AI-ready`, chạy trước khi vào `gate3` trong [build_ai_ready.py](file:///home/duongdz/Downloads/clinical-data-gov/pipeline/build_ai_ready.py#L94-L95)).
   - Mã định danh gốc (`patient_id`, `person_id`) được chuyển thành `patient_hash`, `person_hash` bằng công thức:
     $$\text{hash} = \text{HMAC-SHA256}(K_{\text{hospital}}, \text{id})$$
   - **Vì sao không dùng SHA-256 thông thường?** Không gian mã bệnh nhân ICU chỉ gồm các số nguyên vài trăm nghìn giá trị. Kẻ tấn công có thể băm thử toàn bộ dãy số để dò ngược ra mã gốc trong chưa tới 1 giây. Với HMAC, khóa bí mật $K_{\text{hospital}}$ nằm ở phía bệnh viện (`PATIENT_HASH_SECRET` hoặc `.secrets/patient_hash.key`, xem [privacy.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/privacy.py#L4-L13)) nên nền tảng quản trị và người dùng AI không thể tính ngược lại mã gốc.
2. **Lớp 2 — Tối thiểu hóa dữ liệu (`Data Minimization`):**
   - **Giai đoạn thực thi:** **Tại `gate3`** (kiểm tra cả bộ dữ liệu ngay trước khi ghi xuống Delta Lake tầng `AI-ready` trong [build_ai_ready.py](file:///home/duongdz/Downloads/clinical-data-gov/pipeline/build_ai_ready.py#L214)).
   - Theo nguyên tắc tối thiểu hóa của GDPR/HIPAA, bảng tầng `ai_ready` chỉ được phép chứa các cột đã khai báo trong hợp đồng tương ứng.
   - Hàm `check_privacy()` ([privacy.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/privacy.py#L40-L70)) chặn ở mức `BREAKING` nếu phát hiện:
     - `PRIVACY_SENSITIVE_COLUMN`: Tồn tại cột định danh (`sensitive: true` ở bất kỳ hợp đồng nào).
     - `PRIVACY_UNDECLARED_COLUMN`: Tồn tại cột lạ chưa khai báo trong hợp đồng AI-ready.
3. **Lớp 3 — Ẩn danh hóa *k*-anonymity (`k_min = 5`):**
   - **Giai đoạn thực thi:** **Tại `gate3`** ([readiness.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/readiness.py#L203-L215)); riêng bước tổng quát hóa tuổi > 89 thành `90` cho nguồn eICU diễn ra ở **Giai đoạn Chuẩn hóa (`Raw` $\rightarrow$ `Standardized`)** ([standardize.py](file:///home/duongdz/Downloads/clinical-data-gov/pipeline/standardize.py#L297-L298)), còn Challenge 2012 đã gộp sẵn từ nguồn ([challenge2012.yaml](file:///home/duongdz/Downloads/clinical-data-gov/sources/challenge2012.yaml#L26)).
   - Khái niệm **Quasi-identifiers (cột gần định danh):** Dù đã xóa/băm mã bệnh nhân, tổ hợp các thuộc tính nhân khẩu học hiếm (ví dụ bệnh nhân rất cao tuổi + giới tính cụ thể tại một nguồn) vẫn có nguy cơ tái định danh (*re-identification*).
   - `gate3` đếm tần suất các tổ hợp quasi-identifiers; nếu có nhóm xuất hiện dưới `k_min = 5` lần, hệ thống ghi cảnh báo `REIDENTIFICATION_RISK` (`WARNING`).
   - *Cấu hình thực tế theo từng bảng AI-ready:*
     - [ai_ready_icu_mortality.yaml](file:///home/duongdz/Downloads/clinical-data-gov/contracts/ai_ready_icu_mortality.yaml#L117): `[age, gender]`, `k_min: 5`.
     - [ai_ready_encounters.yaml](file:///home/duongdz/Downloads/clinical-data-gov/contracts/ai_ready_encounters.yaml#L145): `[age, gender, source_system]`, `k_min: 5`.
     - [ai_ready_mortality_24h.yaml](file:///home/duongdz/Downloads/clinical-data-gov/contracts/ai_ready_mortality_24h.yaml#L294): `[age, male_sex, source_system]`, `k_min: 5`.
4. **Lớp 4 — Ẩn cột động khi đọc (`Dynamic Column Masking`):**
   - **Giai đoạn thực thi:** **Giai đoạn Đọc / Truy vấn dữ liệu** (khi `analyst` hoặc `researcher` gọi đọc bảng).
   - Khi người dùng đọc bảng qua [data_access.py](file:///home/duongdz/Downloads/clinical-data-gov/catalog_access/data_access.py#L84-L89), nếu vai trò không có quyền `can_view_sensitive: true`, các cột nhạy cảm được tự động loại bỏ khỏi DataFrame trả về và ghi thêm một dòng audit `mask:<danh_sách_cột>`.

### 2. Kiểm soát truy cập theo vai trò (RBAC)
- **Giai đoạn thực thi:** **Trước mọi thao tác Ghi và Đọc** ở cả 3 tầng (`Raw`, `Standardized`, `AI-ready`), bao gồm lúc bệnh viện nộp file `raw`, lúc pipeline đọc/ghi giữa các tầng, và lúc người dùng/Dashboard truy vấn dữ liệu (`require_access`).
Hệ thống áp dụng hai nguyên tắc bảo mật chuẩn trong [catalog_access/access.py](file:///home/duongdz/Downloads/clinical-data-gov/catalog_access/access.py) và [catalog_access/policies.yaml](file:///home/duongdz/Downloads/clinical-data-gov/catalog_access/policies.yaml):
- **Default-Deny (Mặc định từ chối):** Tài khoản không được khai báo trong `users` hoặc `user_patterns` sẽ rơi về `default_role: guest` (chỉ xem được danh bạ `catalog`, không đọc/ghi được bất kỳ tầng dữ liệu nào).
- **Least Privilege (Đặc quyền tối thiểu):** Mỗi vai trò chỉ được cấp quyền đúng với phạm vi công việc:

| Vai trò (`policies.yaml`) | Raw | Standardized | AI-ready | Cột nhạy cảm | Ghi chú đặc biệt |
|---|---|---|---|---|---|
| `data_engineer` (Kỹ sư dữ liệu) | Đọc + Ghi | Đọc + Ghi | Đọc + Ghi | Thấy | Toàn quyền vận hành pipeline & xem audit |
| `analyst` (Chuyên viên phân tích) | — | Đọc | Đọc | Ẩn | Bị loại cột `sensitive` khi đọc |
| `researcher` (Nhà nghiên cứu) | — | — | Đọc | Ẩn | Chỉ đọc dữ liệu AI-ready đã ẩn danh |
| `hospital_submitter` (`benh_vien_*`) | Ghi viện mình | — | — | — | Bị khóa theo `own_hospital_only: true` |
| `guest` (Khách) | — | — | — | — | Chỉ xem metadata trong `catalog` |

Ngoài ra, hàm `resolve_role()` chỉ ánh xạ theo danh sách tài khoản thực (`users` / `user_patterns`), ngăn chặn lỗi gõ tên vai trò (như `"data_engineer"`) để chiếm quyền trái phép.

### 3. Nhật ký kiểm toán chống giả mạo (Tamper-Evident Audit Log)
- **Giai đoạn thực thi:** **Xuyên suốt mọi giai đoạn** (mỗi khi đọc/ghi dữ liệu, kiểm tra `gate1`–`gate3`, kiểm tra drift, duyệt đổi tên, chấp nhận rủi ro, hoặc từ chối truy cập).

Mọi thao tác đều đi qua `log_event()` trong [catalog_access/audit.py](file:///home/duongdz/Downloads/clinical-data-gov/catalog_access/audit.py) và ghi đủ 5 trường cốt lõi (`thoi_gian`, `ai`, `lam_gi`, `bang_nao`, `ket_qua`) kèm `run_id`.

**Cơ chế chuỗi băm toàn vẹn (Hash Chain):**
Mỗi dòng nhật ký lưu kèm `prev_hash` (mã băm của dòng liền trước; dòng đầu tiên nối vào gốc `0`×64) và tính:
$$\text{row\_hash} = \text{HMAC-SHA256}\big(K_{\text{audit}},\ [\text{prev\_hash}, \text{id}, \text{thoi\_gian}, \text{ai}, \text{lam\_gi}, \text{bang\_nao}, \text{ket\_qua}, \text{run\_id}]\big)$$

Nhờ cơ chế này kết hợp với kiểm tra `sqlite_sequence` (`id_lon_nhat_tung_cap`), hàm `verify_audit_chain()` phát hiện chính xác cả 4 hình thức can thiệp:
1. **Sửa nội dung một dòng bất kỳ:** `row_hash` tính lại không khớp.
2. **Xóa một dòng ở giữa:** `prev_hash` của dòng sau bị đứt gãy.
3. **Chèn dòng giả:** Kẻ tấn công không có khóa $K_{\text{audit}}$ (`AUDIT_LOG_SECRET` / `.secrets/audit_log.key`) nên không thể tạo `row_hash` hợp lệ.
4. **Xóa các dòng cuối sổ:** `id` mới cấp kế tiếp từ `sqlite_sequence` để lại khoảng trống chỉ số so với dòng cuối còn lại.

---

## Phần VI: Phát hiện vi phạm do thay đổi Pipeline và Schema

> **Vị trí trong luồng xử lý:** Phần VI hoạt động tại **2 vị trí**: (1) **Sau bước biến đổi, TRƯỚC khi ghi Delta Lake** ở cả tầng `Standardized` và `AI-ready` (so lệch đầu ra `check_pipeline_drift`), và (2) **Xuyên suốt mọi giai đoạn** (bộ máy `Violation Engine` ghi nhận vi phạm từ `gate1`–`gate3` / drift và cập nhật vòng đời sự cố ở cuối mỗi lần chạy).

### 1. Bài toán "Silent Data Corruption"
Hợp đồng dữ liệu (`gate1`–`gate3`) chỉ bắt được các lỗi làm giá trị vi phạm ràng buộc tĩnh (sai kiểu, ngoài khoảng `[min, max]`, thiếu cột). Tuy nhiên, lỗi lập trình trong code pipeline vẫn có thể tạo ra dữ liệu **"đúng hợp đồng nhưng sai ngữ nghĩa"** — ví dụ:
- Nhân cân nặng từ kg sang pound (`70 kg` $\rightarrow$ `154`, vẫn nằm trong khoảng hợp lý `[20, 400]`).
- Đảo ngược nhãn tử vong `0` $\leftrightarrow$ `1` (vẫn thuộc tập `{0, 1}`).

### 2. Cơ chế phát hiện lệch đầu ra (`Pipeline Output Drift`)
- **Giai đoạn thực thi:** Chạy **sau khi Spark tính xong bảng mới trong bộ nhớ, nhưng TRƯỚC khi ghi xuống Delta Lake**, tại cả hai bước:
  - Bước **Chuẩn hóa (`Standardized`)** ([standardize.py](file:///home/duongdz/Downloads/clinical-data-gov/pipeline/standardize.py#L410)).
  - Bước **Tạo bảng `AI-ready`** (chạy ngay trước `gate3` trong [build_ai_ready.py](file:///home/duongdz/Downloads/clinical-data-gov/pipeline/build_ai_ready.py#L209)).

Module [governance/pipeline_drift.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/pipeline_drift.py) lưu hồ sơ thống kê đầu ra (`so_dong`, kiểu cột, `null_pct`, `mean`) của từng `dataset_version` và thực hiện kiểm tra trước khi ghi phiên bản mới dựa trên **ma trận 2×2 (Đầu vào $\times$ Code)**:

| | Code giữ nguyên | Code đổi (`code_version` mới) |
|---|---|---|
| **Đầu vào giống** (`input_fingerprint` trùng) | **Không cần kiểm** (chạy lại, kết quả đã được chấp nhận) | So với bản cũ cùng đầu vào; **nếu lệch $\Rightarrow$ chắc chắn do code $\Rightarrow$ `BREAKING` (chặn ghi)** |
| **Đầu vào khác** (có lô mới / sửa) | Dữ liệu mới (3 cổng `gate1`–`gate3` đã kiểm tra) | **Tách phần đầu vào không đổi** (ví dụ các bệnh viện không có lô mới ở tầng `standardized`) để so như *"cùng đầu vào"*: lệch $\Rightarrow$ `BREAKING` (chặn). Nếu không tách được (mọi viện đều đổi hoặc bảng `ai_ready`) $\Rightarrow$ so cả bảng, lệch ghi `WARNING` |

**Ngưỡng phát hiện lệch (`compare_outputs`):**
- Số dòng thay đổi (khi cùng đầu vào).
- Cột bị thêm / bớt / đổi kiểu.
- Tỉ lệ ô trống (`null_pct`) tăng $> 10$ điểm phần trăm (`NGUONG_TANG_O_TRONG = 10.0`).
- Giá trị trung bình (`mean`) cột số lệch $> 20\%$ (`NGUONG_LECH_TRUNG_BINH = 0.20`). Ví dụ đổi kg sang pound khiến trung bình tăng $+120\%$ ($> 20\%$) $\rightarrow$ bị chặn ngay trước khi ghi.

**Trường hợp đổi hợp đồng (`config_version` đổi nhưng `code_version` giữ nguyên):**
Đầu ra lệch khi cùng đầu vào được nhận diện là thay đổi có chủ đích, hệ thống chỉ ghi `WARNING` kèm tên tệp hợp đồng đã thay đổi thay vì chặn. Nếu kỹ sư xác nhận thay đổi code/hợp đồng là cố ý, có thể duyệt trước bằng `approve_code_version()` hoặc `approve_config_version()`.

### 3. Quy trình xử lý sau phát hiện và Truy vết ảnh hưởng
- **Giai đoạn thực thi:** **Xuyên suốt mọi giai đoạn kiểm tra** (`gate1`, `gate2`, `gate3`, `check_pipeline_drift`) để ghi nhận sự cố ngay khi phát sinh, và **cuối mỗi lần chạy pipeline** (`update_statuses_after_run`) để tự động đóng hoặc cập nhật trạng thái vi phạm.

Mọi vi phạm từ 3 cổng kiểm soát và bộ phát hiện lệch đầu ra đều đi qua [governance/violation_engine.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/violation_engine.py) theo 4 bước:
1. **Phát hiện:** Từ `gate1`, `gate2`, `gate3` hoặc `check_pipeline_drift`.
2. **Ghi sổ sự cố (`violations`):** Lưu loại lỗi, mức độ (`BREAKING` / `WARNING`), bệnh viện suy diễn, lô dữ liệu (`batch`), `run_id` và chữ ký lỗi (`signature = table|batch|error_type|key`).
3. **Tra Lineage ảnh hưởng:** Gọi `get_affected_ai_tables()` và `get_impact_paths()` ([lineage.py](file:///home/duongdz/Downloads/clinical-data-gov/governance/lineage.py)) để chỉ rõ các bảng `ai_ready` nào bị ảnh hưởng ở hạ nguồn.
4. **Đóng sự cố (`update_statuses_after_run`):**
   - `RESOLVED`: Lần chạy sau lô/bảng đó qua cổng thành công (nhờ bệnh viện gửi lại dữ liệu sạch hoặc kỹ sư đã `approve_rename`).
   - `ACKNOWLEDGED`: Kỹ sư chấp nhận rủi ro cho lỗi `WARNING`/`INFO` (có ghi lý do).
   - `SUPERSEDED`: Lần chạy sau ghi đè bằng bản ghi vi phạm mới hơn của cùng lỗi đó.

---

## Phụ lục: Câu hỏi phản biện nhanh (Q&A cho Phần IV–VI)

1. **Hỏi: Nếu bệnh viện gửi thiếu hẳn một cột bắt buộc chứ không phải đổi tên thì kỹ sư có duyệt cho qua được không?**
   - **Đáp:** Không. `approve_rename()` chỉ dùng cho đổi tên cột (`COLUMN_RENAMED`) vì dữ liệu thực tế vẫn còn, chỉ khác tên. Với mất cột bắt buộc (`COLUMN_REMOVED` / `MISSING_REQUIRED_COLUMN`), `gate1` gắn mức `BREAKING`, `acknowledge_violations()` cũng từ chối đóng lỗi này; bắt buộc bệnh viện phải gửi lại lô đủ cột hoặc kỹ sư phải sửa hợp đồng nếu bỏ yêu cầu cột đó.
2. **Hỏi: Vì sao phải dùng HMAC-SHA256 để giả danh mã bệnh nhân thay vì SHA-256 thường?**
   - **Đáp:** Vì ID bệnh nhân ICU là số nguyên trong khoảng nhỏ (vài trăm nghìn). Với SHA-256 thường, bất kỳ ai cũng có thể băm thử toàn bộ dãy số để đối chiếu ngược trong chưa tới 1 giây. HMAC yêu cầu khóa bí mật của bệnh viện nên bên ngoài không thể dò ngược.
3. **Hỏi: Đổi hợp đồng (sửa ngưỡng trong YAML) có bị bộ phát hiện lệch đầu ra ở Phần VI chặn nhầm không?**
   - **Đáp:** Không. Hệ thống tách riêng `config_version` (băm `contracts/*.yaml`) khỏi `code_version`. Khi chỉ `config_version` đổi, bộ kiểm tra chỉ ghi `WARNING` kèm tên hợp đồng đã sửa để người dùng AI-ready biết nguyên nhân, không chặn luồng chạy.
4. **Hỏi: Nếu vừa có dữ liệu mới từ một số bệnh viện, vừa sửa code pipeline lỗi (ví dụ đổi kg sang pound) thì hệ thống có bắt được không?**
   - **Đáp:** Có. Ở tầng `standardized`, mỗi bệnh viện độc lập với nhau nên hệ thống tự tách riêng phần dữ liệu của các bệnh viện **không có lô mới** để so bản cũ và bản mới như trường hợp *"cùng đầu vào"*; vì đầu vào phần đó không đổi mà đầu ra lệch nên khẳng định chắc chắn lỗi do code và chặn (`BREAKING`).
