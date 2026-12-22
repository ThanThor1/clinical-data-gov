# lineage_chuan.csv: quy ước và điểm cần tác giả quyết

**Đã được tác giả soát tay với code và chốt ngày 2026-12-21** (xem "Quyết định" bên dưới). Soạn bằng cách đọc code biến đổi (`pipeline/standardize.py`,
`pipeline/build_ai_ready.py`, `governance_client/gia_danh.py`, `pipeline/source_adapters.py`) và `sources/challenge2012.yaml`
ở commit 870c243. Không đọc, không đối chiếu với danh sách lineage của hệ thống (`governance/lineage.py`,
`governance/lineage_descriptions.yaml`, `governance/openlineage_ingest.py`) hay kết quả hệ thống sinh ra. Tệp được soạn xong
trước khi viết phần so sánh. Sửa chuẩn thì sửa vì đọc lại code, không sửa cho khớp hệ thống.

## Quy ước
1. Một cạnh = (bang_nguon, cot_nguon, bang_dich, cot_dich), mỗi cạnh một dòng. Cột vừa góp giá trị vừa quyết định nhánh
   (vd. `age`: so với "> 89" rồi ép số) ghi `truc_tiep`.
2. `truc_tiep`: giá trị cột đích tính từ giá trị cột nguồn (chép, ép kiểu, làm sạch theo khoảng, công thức, gom nhóm, HMAC).
3. `gian_tiep`: cột nguồn chỉ chọn nhánh ra hằng số, lọc dòng, làm khóa nối hoặc khóa gom nhóm.
4. Viện được gộp: `raw_patient_hospital_*`, `raw_vital_hospital_*`, `raw_lab_hospital_*`, `raw_apache_hospital_*`.
5. `_file` là đường dẫn tệp raw (`_metadata.file_path`), không phải cột của hợp đồng raw.
6. `challenge2012` là nguồn gốc; "cột" của nó là tên tham số (`HR`, `Weight`, `Creatinine` ...), cộng `Time`, `RecordID` và cột
   `In-hospital_death` của tệp kết quả điều trị.
7. Không tính là lineage mức cột: hằng số và ngưỡng trong hợp đồng, khóa bí mật HMAC, cổng chất lượng (chặn cả lô), việc chia
   3 đợt gửi (chỉ chia dòng), tham số lỗi giả lập (`loi_pipeline`), thứ tự dòng.
8. `can_cu` là `tệp:dòng` hoặc `tệp:dòng-dòng`, nhiều chỗ cách nhau bằng `; `.

## Phạm vi
Tệp chứa mọi cột của 3 bảng standardized và 3 bảng AI-ready. Riêng `standardized_patients.heartrate_mean`, `source_batch` (3 bảng)
và `source_hospital` của vitals / labs không đi tiếp vào cột AI-ready nào; vẫn ghi vì chúng nằm trong bảng trung gian, bỏ ra thì
cạnh đúng của hệ thống bị tính oan là thừa. 

## Các điểm tranh cãi đã nêu khi soạn
| # | Câu hỏi | Bản nháp chọn | Nếu chọn ngược lại |
|---|---|---|---|
| 1 | Khóa nối `left_semi` (`patient_id`) có là cạnh gián tiếp tới MỌI cột của vitals / labs? | Có: khóa quyết định dòng nào tồn tại (20 cạnh) | bỏ 20 cạnh `gian_tiep` tới ai_ready_vitals / ai_ready_labs |
| 2 | Khóa nối TRÁI ở `standardize.py:650, 656` có ảnh hưởng mọi cột của standardized_patients? | Không: nối trái với bảng một dòng mỗi khóa không thêm, bớt hay đổi các cột khác; chỉ tính cho `heartrate_mean`, `gcs` | thêm cạnh khóa nối tới 11 cột còn lại |
| 3 | `patient_id` đi vào `patient_hash` qua HMAC là trực tiếp? | Có, tính từ giá trị dù không dò ngược được | đổi 4 cạnh thành `gian_tiep` |
| 4 | Đổi mã theo bảng tra ra hằng (`gender` → M/F/U, `Gender` 0/1 → Female/Male, `In-hospital_death` → Alive/Expired) | `gian_tiep`, vì cột nguồn chỉ chọn nhánh (4 cạnh) | đổi thành `truc_tiep` (đổi nhãn một-một gần như chép giá trị) |
| 5 | `source_hospital` → `source_system` | `gian_tiep` (`isin` chọn hằng) | đổi thành `truc_tiep` |
| 6 | `_file` → `source_hospital`, `source_batch` có tính là lineage cột (6 cạnh)? | Có, trực tiếp: cắt chuỗi từ đường dẫn | bỏ 6 cạnh, hoặc tách thành chỉ số riêng |
| 7 | Tên tham số xét nghiệm → `labname` (21 cạnh) | `gian_tiep`: TÊN tham số chọn tên chuẩn, giá trị đo không đi vào `labname` | gộp thành một cạnh `Parameter` → `labname`, hoặc bỏ |
| 8 | `Time`, `RecordID` làm khóa gom / sắp thứ tự khi chuyển Challenge 2012 (23 cạnh) | Có, `gian_tiep`, cùng quy ước với `gcs`, `heartrate_mean` | bỏ, chỉ giữ ánh xạ khai báo trong `sources/challenge2012.yaml` |
| 9 | Lượt không có GCS bị bỏ khỏi bảng APACHE (`source_adapters.py:139`) | 2 cạnh `gian_tiep` `GCS`, `Time` → `patientunitstayid`, vì là phép lọc dòng tường minh | bỏ 2 cạnh |
| 10 | Dòng của `raw_vital` tồn tại khi có ít nhất một trong 5 tham số ở thời điểm đó (`source_adapters.py:117`) | Không ghi: không có phép lọc tường minh, ghi ra là 30 cạnh ít ý nghĩa | thêm 30 cạnh |
| 11 | Nguồn eICU → raw (`split_hospitals`) | Không ghi: chỉ chia dòng theo viện, tên cột giữ nguyên | thêm ánh xạ một-một |

## Quyết định (chốt ngày 2026-12-21, TRƯỚC khi so với cạnh hệ thống thu được)
Tác giả đã soát tệp CSV với `standardize.py`, `build_ai_ready.py`, `source_adapters.py`, `challenge2012.yaml`: không thấy cạnh sai hay thiếu. Lúc chốt, E3 chưa chạy
lần nào và chưa có phép so nào giữa chuẩn và hệ thống.

**Lý do chung:** theo định nghĩa DIRECT / INDIRECT của đặc tả OpenLineage. Băm, che giá trị là DIRECT; cột chỉ nằm trong điều kiện, khóa nối, khóa gom nhóm, phép lọc là INDIRECT.

| Điểm | Quyết định |
|---|---|
| 1 | giữ: khóa `left_semi` là gián tiếp tới mọi cột vitals / labs |
| 2 | giữ như nháp: không ghi khóa nối trái cho các cột khác |
| 3 | giữ `truc_tiep`: HMAC là che giá trị |
| 4, 5 | giữ `gian_tiep`: cột nguồn chỉ chọn nhánh |
| 6 | giữ, chấm riêng (L3): đường dẫn tệp là siêu dữ liệu, không phải cột dữ liệu |
| 7, 8, 9 | giữ, chỉ liệt kê (L4): bộ chuyển chạy ngoài Spark, OpenLineage không quan sát được |
| 10, 11 | không ghi |

**Các phép đo, KHÔNG gộp thành một con số** (cột `pham_vi` của CSV):

| Phép đo | Cạnh chuẩn | Báo |
|---|---|---|
| L1 (chính) | 47 cạnh trực tiếp raw → standardized → AI-ready, không gồm `_file` | precision, recall, cạnh thừa / thiếu |
| L2 | 26 cạnh gián tiếp trong pipeline Spark | precision, recall |
| L3 | 6 cạnh `_file` → `source_hospital` / `source_batch` | n/6 |
| L4 | 36 cạnh trực tiếp Challenge 2012 → raw, so với sổ nguồn | precision, recall |
| L4_liet_ke | 48 cạnh gián tiếp của bộ chuyển | chỉ liệt kê, không tính vào tỷ lệ |
| L5 | 23 cột AI-ready | % cột đi về được ít nhất một cột nguồn, chỉ qua cạnh trực tiếp |

Cách chấm, cũng chốt trước khi so:
- Cạnh hệ thống xếp vào L1 / L2 theo loại hệ thống tự ghi. Khác loại với chuẩn thì là thiếu ở phép đo này và thừa ở phép đo kia, có ghi chú riêng.
- Sổ nguồn không ghi loại cạnh. Cạnh của sổ nguồn trùng một cạnh `L4_liet_ke` (đổi mã `Gender`, `In-hospital_death`) không tính đúng, cũng không tính thừa.
- L5 tính trên cả 23 cột. Chính đồ thị chuẩn chỉ đạt 21/23: `gender` và `source_system` về nguồn bằng cạnh gián tiếp (điểm 4, 5).

**Không sửa cạnh nào của chuẩn sau khi đã thấy kết quả hệ thống.** Nếu phát hiện chuẩn sai thì báo tác giả kèm dòng code làm căn cứ, và ghi lại ở đây.
