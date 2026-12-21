# Governance – Cổng kiểm tra, phát hiện vi phạm, lineage

> **Vị trí trong kiến trúc.** `governance/` (cùng `catalog_access/`) là phần lõi của NỀN TẢNG QUẢN TRỊ: chỉ chạy bên
> trong `governance-api` (`governance_api/`), đọc / ghi metadata DB (PostgreSQL hoặc SQLite). Pipeline và dashboard
> KHÔNG import các module này: chúng gọi API qua `governance_client/` (SDK), gửi hồ sơ / số liệu tổng hợp thay vì dữ
> liệu bệnh nhân. Hợp đồng, sổ nguồn, phân quyền đọc từ kho cấu hình có phiên bản `config_store.py` (YAML trong repo
> chỉ để nạp lần đầu).

## 1. Engine hoạt động thế nào

Cổng kiểm tra không đọc thẳng dữ liệu mà đọc **hồ sơ dữ liệu** (`profiling.py`): số dòng, kiểu, số ô trống,
số dòng sai kiểu / ngoài khoảng / ngoài tập giá trị của từng cột. Hồ sơ tính được bằng hai cách, luật giống nhau:

- `check_gate(ten_bang, df_pandas, cong)` → tự tính hồ sơ bằng pandas (test, demo nhỏ).
- `check_gate(ten_bang, ho_so, cong)` → hồ sơ đã tính bằng Spark: pipeline tính hồ sơ cho **mọi lô của
  một loại dữ liệu trong một job** (`profile_spark(..., nhom="_file")`, 558 lô / job với 186 viện).
  Hồ sơ được lưu theo checksum file (`batch_profiles`) nên lần chạy sau chỉ tính cho file mới / bị sửa.

```
Pipeline gọi check_gate(ten_bang, df | ho_so, "gate1" | "gate2")   - CHỈ cho lô raw (bảng tầng khác -> ValueError)
   │
   ├─ contracts.find_contract(ten_bang)        tìm file contracts/*.yaml khớp tên bảng (hỗ trợ mẫu *)
   ├─ profiling.profile_pandas(df)             (nếu truyền DataFrame) hồ sơ dữ liệu
   │
   ├─ gate1 (cấu trúc: schema + hợp đồng)
   │    ├─ schema_registry.register_schema()   lưu schema_versions, so với phiên bản HỢP LỆ gần nhất
   │    │                                      → COLUMN_RENAMED / REMOVED / TYPE_CHANGED / ADDED
   │    └─ đối chiếu hợp đồng                  cột bắt buộc có mặt? đúng kiểu?
   ├─ gate2 (giá trị – khung Kahn)
   │    ├─ Conformance   đúng kiểu số, giá trị thuộc allowed_values, khớp pattern
   │    ├─ Completeness  % ô trống <= max_null_pct, cột nullable:false không trống
   │    └─ Plausibility  giá trị trong [min, max]
   │
   ├─ mỗi lỗi BREAKING/WARNING → violation_engine.report_violation()
   │    ├─ suy ra bệnh viện từ tên bảng (…_hospital_B → "Bệnh viện B")
   │    ├─ lineage.get_affected_ai_tables(bảng, cột)  → bảng AI-ready bị ảnh hưởng
   │    ├─ INSERT violations (action "đã chặn" / "cảnh báo", kèm run_id và lô đang xử lý)
   │    └─ log_event("violation_engine", loại_lỗi, bảng, BLOCKED | SUCCESS)
   │
   └─ log_event("governance_gate", cong, bảng, BLOCKED | SUCCESS)  → trả về (đạt?, [lỗi])
```

**Ai quyết định mức độ?** Schema registry chỉ *phát hiện* thay đổi; **hợp đồng** quyết định
mức độ: cột *bắt buộc* bị đổi tên/xóa/sai kiểu → BREAKING; cột ngoài hợp đồng → WARNING.
Một lô lỗi bị chặn được lưu lại (is_breaking = 1) nhưng **không trở thành chuẩn** cho lô sau.

**Duyệt thay đổi schema:** đổi tên cột là hợp lệ (nội dung không đổi) thì kỹ sư dữ liệu gọi
`schema_registry.approve_rename(người_duyệt, bảng, cột_mới, cột_hợp_đồng, lý_do)` (hoặc bấm trên dashboard):
cần vai trò `data_engineer` VÀ quyền ghi bảng đó (bệnh viện ghi được raw của mình nhưng không tự duyệt được; duyệt
phiên bản code / cấu hình, chấp nhận rủi ro cũng chỉ `data_engineer`), có ghi audit, lưu ở `schema_approvals`. Pipeline đổi tên khi đọc file của bảng đó nên lô
qua cổng, provenance của lô ghi ánh xạ đã áp, lineage có thêm cạnh từ cột mới.

**Vòng đời vi phạm:** khi một lần chạy kết thúc (`provenance.finish_run` → `violation_engine.update_statuses_after_run`),
vi phạm OPEN của các lần chạy trước chuyển **RESOLVED** nếu lô / bảng đó được kiểm tra lại và qua cổng, hoặc
**SUPERSEDED** nếu lần chạy này ghi lại đúng lỗi đó (cùng bảng, lô, loại lỗi).

**Chấp nhận rủi ro:** mỗi vi phạm có một chữ ký `bảng | lô | loại lỗi | khóa`. Kỹ sư dữ liệu xem xét một CẢNH BÁO và
gọi `violation_engine.acknowledge_violations(người, [id], lý_do)` (hoặc bấm trên dashboard): cảnh báo chuyển
**ACKNOWLEDGED**, ghi audit, lưu ở `violation_acknowledgements`; lần chạy sau gặp lại đúng chữ ký đó thì vi phạm mới
tự nhận ACKNOWLEDGED. Lỗi BREAKING không chấp nhận được. `revoke_acknowledgement` để bỏ chấp nhận.

## 1b. Vi phạm do pipeline đổi code (`pipeline_drift.py`)

Hợp đồng chỉ bắt giá trị sai luật. Lỗi code có thể cho ra dữ liệu đúng luật nhưng sai nghĩa (cân nặng đổi sang
pound vẫn nằm trong [20, 400]; nhãn tử vong bị đảo vẫn là 0/1). Mỗi phiên bản bảng đầu ra lưu phiên bản code
(git + băm nội dung mã nguồn), dấu vân tay đầu vào (theo checksum các lô raw gốc) và hồ sơ đầu ra. Trước khi ghi
phiên bản mới, nếu code đã đổi: so hồ sơ với phiên bản trước (cột thêm / bớt / đổi kiểu, trung bình lệch > 20%,
% trống tăng > 10 điểm, số dòng khác) → **cùng đầu vào: BREAKING, chặn**. Code đổi CÙNG LÚC với lô mới (đầu vào cả
bảng khác): bảng standardized tách các viện có đầu vào y hệt phiên bản trước (kết quả một viện chỉ phụ thuộc lô của
viện đó), so phần đó ở bản cũ (Delta time travel) và bản mới như cùng đầu vào → lệch là do code → **vẫn chặn**; chỉ
khi không tách được (mọi viện đều đổi, hoặc bảng AI-ready) mới so cả bảng và chỉ WARNING. Không so khi
code không đổi, khi đã có phiên bản do chính code này tạo từ cùng đầu vào, hoặc khi phiên bản code đã được duyệt
(`approve_code_version`, thay đổi đầu ra là cố ý).

Hợp đồng cũng là "code": phiên bản cấu hình = SHA-256 (12 ký tự) nội dung `contracts/*.yaml`
(`contracts.config_version`), lưu cạnh phiên bản code trong `pipeline_runs` / `batch_ingestions` / `dataset_versions`.
Phiên bản pipeline là **cặp (code, cấu hình)**: chỉ hợp đồng đổi (ví dụ sửa `cohort.min_age`) mà cùng đầu vào, đầu ra
lệch → **WARNING** kèm tên hợp đồng đã đổi, không chặn (đổi hợp đồng là cố ý); duyệt bằng `approve_config_version`
(CLI `--duyet-cau-hinh`). Code cũng đổi thì xử lý như đổi code (BREAKING nếu cùng đầu vào). Bản ghi cũ chưa có
phiên bản cấu hình (`''`) coi như cùng cấu hình. `pipeline/run_pipeline.ly_do_can_chay` chạy lại khi phiên bản cấu
hình đổi, lý do "hợp đồng dữ liệu đổi: <tệp>".

Ngưỡng biến đổi (cohort, cửa sổ, khoảng cân nặng khi tính BMI, ngưỡng °F) đọc từ hợp đồng bằng
`contracts.contract_rule(bảng, "cohort.min_age", mặc_định)`; mô tả lineage có số dùng mẫu `{hd:<bảng>:<đường.dẫn>}`
(`contracts.fill_contract_values`).

## 1c. Nguồn không đồng nhất (`sources.py`)

Sổ đăng ký `sources/*.yaml` mô tả từng hệ thống nguồn và ánh xạ về schema chuẩn (= các hợp đồng `raw_*`). Từ đó:
lineage từ **tham số gốc** của nguồn (`nguon_challenge2012.Weight → raw_patient_hospital_c2012.admissionweight`),
và cảnh báo `SEMANTIC_MISMATCH` khi `semantics` của nguồn khác `semantics` của cột trong hợp đồng.

## 1d. gate3 – AI readiness (`readiness.py`)

Cổng duy nhất của tầng AI-ready, chạy khi tạo bảng AI-ready (sau kiểm tra lệch đầu ra), trên cả bộ dữ liệu, cho hai
mục tiêu: **che danh tính** (luật quyền riêng tư `privacy.check_privacy()`: không cột định danh / cột ngoài hợp đồng;
k-anonymity trên các cột gần định danh; mã bệnh nhân / mã người đã giả danh) và **dùng tốt cho học máy** (phân phối nhất quán giữa các lô gửi, tỷ lệ nhãn, nhãn mâu thuẫn / thiếu, trùng
bản ghi, một người nhiều lượt). Cấu hình ở mục `readiness` của hợp đồng `ai_ready_*`. Phát hiện của dữ liệu nguồn
ghi vào bảng standardized một lần mỗi lần chạy; báo cáo + datasheet lưu ở `readiness_reports`.

## 1e. Lineage tự động bằng OpenLineage (`openlineage_ingest.py`)

Cạnh lineage giữa các tầng raw → standardized → ai_ready **không còn viết tay**: Spark có gắn listener OpenLineage
(`io.openlineage:openlineage-spark_2.13:1.55.0`, cấu hình ở `pipeline/spark_session.py`). Mỗi lệnh ghi bảng Delta sinh
một sự kiện JSON mang facet `columnLineage` (cột đích ← các cột nguồn, kèm loại phép), ghi vào `.lineage/` cạnh
gửi tới governance-api: có `GOVERNANCE_API_URL` thì Spark gửi http thẳng tới `POST /api/v1/lineage` (như gửi
Marquez); không có thì ghi tệp ở `.lineage/` và pipeline chuyển tiếp lên API. Nền tảng lưu sự kiện vào bảng
`openlineage_events`, rồi dựng cạnh khi pipeline báo đã ghi xong bảng (`lineage.ingest`).

```
standardize.py / build_ai_ready.py
   moc = openlineage_ingest.vi_tri(spark)                 mốc tệp sự kiện TRƯỚC lệnh ghi
   write_table_spark(...)                                  Spark ghi Delta; listener gửi sự kiện bất đồng bộ
   openlineage_ingest.thu_lineage(spark, bảng, đường dẫn, cột thật, moc)
     ├─ chờ sự kiện COMPLETE của đúng lệnh ghi (tối đa OPENLINEAGE_CHO_GIAY, mặc định 60 giây)
     ├─ mỗi inputField → một cạnh qua record_lineage(..., kind, origin="openlineage")
     │     DIRECT → kind 'direct'; chỉ INDIRECT (lọc, nối, gom nhóm, rẽ nhánh) → kind 'indirect'
     │     .../hospital_<mã>/<đợt>/vitalPeriodic.csv → raw_vital_hospital_<mã>  (apacheApsVar → apache)
     │     .../hospital_<mã>/<đợt> (input gộp theo thư mục) → loại file trong thư mục có cột đó
     │     đường dẫn bảng Delta → tên bảng theo datasets.file_path; cột _metadata → '_file'
     │     mô tả: description của sự kiện → lineage_descriptions.yaml ("bảng.cột") → "tự động (OpenLineage): <type>/<subtype>"
     ├─ THAY THẾ: xóa cạnh origin 'openlineage' / 'manual' đi vào bảng rồi ghi tập mới;
     │     khác lần trước → log_event + INFO LINEAGE_CHANGED (cạnh thêm / bớt, gộp theo công thức và theo viện)
     ├─ kiểm tra độ đầy đủ: cột thật không có cạnh đi vào → WARNING LINEAGE_INCOMPLETE;
     │     cạnh trỏ tới cột không còn → WARNING LINEAGE_STALE
     └─ không có OpenLineage / hết giờ chờ / sự kiện hỏng → danh sách viết tay (record_sample_lineage, origin
           'manual') cho bảng đó + cảnh báo + WARNING LINEAGE_FALLBACK; pipeline không dừng vì lineage
```

Cột `lineage_edges.origin`: `openlineage` (Spark tự thu) · `source_registry` (tham số gốc → raw, từ `sources/*.yaml`;
bộ chuyển Challenge 2012 không chạy trong Spark nên vẫn sinh từ sổ nguồn) · `manual` (viết tay, chỉ còn là dự phòng
và dùng trong test). Cạnh đã có chỉ bị ghi đè bởi nguồn tin cậy bằng hoặc hơn (`manual` < `source_registry` <
`openlineage`). Cột bệnh viện gửi dưới tên mới đã được duyệt (vd. `weight` = `admissionweight`) KHÔNG có cạnh riêng:
cạnh ghi theo tên hợp đồng, đổi tên nằm ở provenance của lô (`batch_ingestions.mapping`).

**Thứ tự:** gate1 / gate2 chạy TRƯỚC khi ghi bảng, nên ở lần chạy đầu chưa có cạnh tự động. (a) Bảng
`raw_<loại>_hospital_X` chưa có cạnh đi ra → tra tác động theo một bảng `raw_<loại>_hospital_*` khác (mọi viện đi qua
cùng code chuẩn hóa; đường đi vẫn ghi tên bảng thật). (b) Bước 3 của `run_pipeline.chay_mot_lan` (sau khi tạo xong tầng AI-ready),
`violation_engine.update_affected_ai_tables` tra lại "bảng AI-ready bị ảnh hưởng" cho các vi phạm của lần chạy đang
có danh sách rỗng.

**Hạn chế đã biết của OpenLineage 1.55** (đo trên dữ liệu thật, xem docs/HUONG_DAN_CHI_TIET.md mục 8):
- Khóa nối là biểu thức (`try_cast(patientunitstayid)`) thì phụ thuộc vào khóa nối bị gắn DIRECT thay vì
  INDIRECT/JOIN, nên mọi cột của `standardized_patients` có cạnh `direct` từ `patientunitstayid`. Tra tác động không
  sai (dùng cả hai loại cạnh); chỉ nhãn loại cạnh chưa chính xác.
- Cột tạo từ hằng số (vd. `F.when(gender == "Male", "M")`) chỉ có cạnh `indirect` (CONDITIONAL) từ cột điều kiện.
- Khóa giả danh đi vào job qua một DataFrame dựng từ dữ liệu cục bộ (không phải dataset) nên không có cạnh, và không
  xuất hiện trong tệp sự kiện (các facet chép kế hoạch truy vấn đã tắt).

## 2. Loại lỗi và mức độ

| Loại lỗi | Khi nào | Mức độ |
|---|---|---|
| `SCHEMA_COLUMN_RENAMED` | cột mất + cột mới cùng kiểu, phân phối/tên gần giống | BREAKING nếu cột bắt buộc, không thì WARNING |
| `SCHEMA_COLUMN_REMOVED` | cột biến mất | như trên |
| `SCHEMA_TYPE_CHANGED` | kiểu thực tế không hợp kiểu hợp đồng (vd float → chuỗi) | như trên |
| `MISSING_REQUIRED_COLUMN` | thiếu cột bắt buộc (khi chưa có schema trước để so) | BREAKING |
| `COMPLETENESS` | % ô trống > `max_null_pct` | BREAKING nếu ≥ `min_bad_rows` ô trống (mặc định 5), không thì WARNING |
| `CONFORMANCE` | sai định dạng số / giá trị ngoài `allowed_values` / không khớp `pattern` | BREAKING nếu > 1% dòng **và** ≥ `min_bad_rows` dòng, không thì WARNING |
| `PLAUSIBILITY` | giá trị ngoài `[min, max]` | như trên; giá trị ngoài khoảng được để trống khi chuẩn hóa |
| `NO_CONTRACT` | bảng chưa có hợp đồng | WARNING (vẫn đạt) |
| `PRIVACY_SENSITIVE_COLUMN` | bảng tầng ai_ready có cột định danh (cột `sensitive: true` ở bất kỳ hợp đồng nào) | BREAKING |
| `PRIVACY_UNDECLARED_COLUMN` | bảng tầng ai_ready có cột không khai báo trong hợp đồng | BREAKING |
| `PROVENANCE_UNVERIFIED` | file đầu vào không khớp checksum với phiên bản nào pipeline đã ghi (`provenance.verify_input`) | BREAKING |
| `PIPELINE_OUTPUT_DRIFT` | code pipeline (hoặc chỉ hợp đồng) đổi mà đầu ra lệch so với phiên bản trước (`pipeline_drift.check_pipeline_drift`) | code đổi: BREAKING nếu cùng đầu vào hoặc phần cùng đầu vào (các viện không đổi) lệch, không thì WARNING; chỉ hợp đồng đổi: WARNING |
| `RAW_BATCH_MODIFIED` | file raw đã được nhận ở lần chạy trước bị gửi đè với nội dung khác (`pipeline/standardize.bao_file_da_nhan_bi_sua`); lô vẫn qua gate1 / gate2 như lô mới | WARNING |
| `SEMANTIC_MISMATCH` | nguồn định nghĩa một cột khác hợp đồng (`sources.check_source_semantics`) | WARNING |
| `DISTRIBUTION_INCONSISTENCY` | gate3: trung vị một biến trong lô gửi lệch so với toàn hệ thống | BREAKING nếu ≥ 3 lần (nghi sai đơn vị), WARNING nếu ≥ 2 lần |
| `LABEL_INTEGRITY` | gate3: tỷ lệ nhãn ngoài khoảng tham chiếu / nhãn mâu thuẫn / nhãn thiếu bị gán 0 | BREAKING với tỷ lệ nhãn; hai loại sau theo luật > 1% và ≥ `min_bad_rows` |
| `DUPLICATE_RECORD` | gate3: `patient_hash` lặp | BREAKING |
| `MULTIPLE_STAYS` | gate3: một người nằm ICU nhiều lượt (chia train / test theo `person_hash`) | WARNING |
| `LINEAGE_CHANGED` | tập cạnh lineage tự động của bảng khác lần ghi trước (code biến đổi hoặc tập viện đổi) | INFO |
| `LINEAGE_INCOMPLETE` | cột thật của bảng không có cạnh lineage nào đi vào | WARNING |
| `LINEAGE_STALE` | cạnh lineage trỏ tới cột không còn trong bảng | WARNING |
| `LINEAGE_FALLBACK` | không thu được lineage tự động, dùng danh sách viết tay | WARNING |
| `UNREGISTERED_DATASET` | bảng / thư mục có trong kho (raw, standardized, ai_ready) nhưng không có trong catalog (`catalog_reconcile.py`) | WARNING |
| `REIDENTIFICATION_RISK` | gate3: tổ hợp cột gần định danh xuất hiện dưới `k_min` lần | WARNING |

**Vì sao có `min_bad_rows`:** chia 186 viện thành 3 đợt thì trung vị chỉ 4 bệnh nhân / lô. Lô 4 bệnh nhân thiếu
2 cân nặng đã là 50% > 40% → không có luật này thì 20 lô patient của dữ liệu thật bị chặn chỉ vì 1–3 ô lỗi.
Có luật này, trên dữ liệu thật chỉ còn 6 lô vital bị chặn, đều có nhiều dòng lỗi (viện 246 thiếu 64–100% nhịp tim;
3 lô có > 1% và ≥ 5 dòng nhịp tim < 20, phần lớn bằng 0).

`check_gate` trả `False` khi có ít nhất một lỗi BREAKING. Thêm cột mới chỉ là INFO (không ghi violations).

## 3. Pipeline gọi thế nào

Từ pipeline (phía hệ sinh thái) – qua governance-api, không mở metadata DB:

```python
from governance_client.cong import check_gate          # tính hồ sơ của lô tại chỗ, gửi hồ sơ lên API
from governance_client.lineage import record_lineage

df = pd.read_csv(".../hospital_B/<snapshot>/patient.csv")
dat, loi = check_gate("raw_patient_hospital_B", df, "gate1")      # schema + hợp đồng
if dat:
    dat, loi = check_gate("raw_patient_hospital_B", df, "gate2")  # chất lượng
if not dat:
    print("Bị chặn:", *loi, sep="\n  ")       # KHÔNG đưa lên tầng standardized
else:
    ... # ghi dữ liệu lên tầng trên

# Lineage giữa các tầng do OpenLineage thu khi ghi bảng bằng Spark (mục 1e), không cần khai báo.
# Biến đổi KHÔNG chạy trong Spark thì khai báo tay (gọi lại nhiều lần không bị trùng); kind / origin là tùy chọn:
record_lineage("raw_patient_hospital_B", "standardized_patients",
               {"admissionweight": "weight_kg", "patientunitstayid": "patient_id"})
record_lineage("standardized_patients", "ai_ready_encounters",
               {"weight_kg": "weight_kg"}, transformation="ép số thực", kind="direct", origin="manual")
```

Bên trong nền tảng (governance-api, kiểm thử) gọi thẳng `governance.gates.check_gate` / `governance.lineage`; mọi hàm
nhận thêm `db_path=None` (mặc định `CLINICAL_GOV_DB`). Muốn báo cáo chi tiết thì dùng
`check_gate_detailed(...)` (trả list dict: rule, column, severity, message, observed, expected) –
mỗi lô chỉ gọi **một trong hai** hàm vì cả hai đều ghi schema/violations.

## 4. Chạy

```bash
pytest governance/tests -q                       # 2 test dùng dữ liệu thật, tự skip nếu thiếu
python -m governance.demo_governance --reset     # demo, ghi vào metadata.db cho dashboard
python -m governance.demo_governance --fake --db /tmp/x.db   # demo bằng dữ liệu giả
python -m governance.violation_engine            # thống kê vi phạm trong metadata.db
```

Module: `config_store.py` (kho cấu hình có phiên bản trong metadata DB) · `contracts.py` (hợp đồng, phiên bản cấu
hình, ngưỡng biến đổi) · `schema_registry.py` (+ duyệt đổi tên cột) · `lineage.py` ·
`openlineage_ingest.py` (lineage tự động từ Spark, mô tả phép biến đổi ở `lineage_descriptions.yaml`) · `provenance.py`
(lần chạy, lô, phiên bản, checksum, phiên bản code) · `pipeline_drift.py` · `sources.py` (sổ đăng ký nguồn) ·
`privacy.py` (giả danh HMAC, luật tầng AI-ready) · `violation_engine.py` (+ vòng đời vi phạm, chấp nhận rủi ro) ·
`readiness.py` (gate3 + datasheet) · `gates.py` ·
`catalog_reconcile.py` (đối chiếu catalog với kho) · `sample_data.py` (dữ liệu giả, kể cả nguồn giả dạng Challenge 2012) · `demo_governance.py`.
