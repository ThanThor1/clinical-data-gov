# Kết quả thực nghiệm E2

Máy: AMD Ryzen 5 6600H with Radeon Graphics, 12 luồng, RAM 14.3 GB, Ubuntu 26.04 LTS (7.0.0-48-generic). Spark 4.2.0, Delta 4.4.1, Python 3.13.13. Metadata DB SQLite, governance-api trong tiến trình (TestClient). Code 80004f2 (80004f26fe).

Phần bị loại vì THAT_BAI: 0.

Đối chiếu lô với E1: 2244/2244 lô trùng tên và checksum.

GX đã kiểm 170/170 lượt dữ liệu của E1 (tiêm lại trên bộ nhớ, 0 lượt có số dòng / số ô sửa khác E1) và 2026/2026 lô sạch.

## So sánh

| hệ thống | lượt đã đo | recall cấu trúc | recall giá trị | recall sai đơn vị | recall lỗi code | FPR (theo lô, mức chặn) | Contam đo thật | Contam quy theo lượt | chỉ ra lô gây lỗi | phát hiện lỗi code |
|---|---|---|---|---|---|---|---|---|---|---|
| B0 không quản trị | 174/174 | 0/30 = 0.0% [0.0%, 11.4%] | 0/120 = 0.0% [0.0%, 3.1%] | 0/20 = 0.0% [0.0%, 16.1%] | 0/4 = 0.0% [0.0%, 49.0%] | 0/2026 = 0.0% [0.0%, 0.2%] | - | 209547 | không | 0/4 |
| GX (chỉ hợp đồng) | 174/174 | 30/30 = 100.0% [88.6%, 100.0%] | 82/120 = 68.3% [59.6%, 76.0%] | 0/20 = 0.0% [0.0%, 16.1%] | 0/4 = 0.0% [0.0%, 49.0%] | 0/2026 = 0.0% [0.0%, 0.2%] | - | 92630 | có (mỗi lô kiểm riêng); lỗi code thì chỉ ra bảng và cột | 0/4 |
| GX (hợp đồng + phân phối) | 174/174 | 30/30 = 100.0% [88.6%, 100.0%] | 82/120 = 68.3% [59.6%, 76.0%] | 19/20 = 95.0% [76.4%, 99.1%] | 2/4 = 50.0% [15.0%, 85.0%] | 129/2026 = 6.4% [5.4%, 7.5%] | - | 72670 | có (mỗi lô kiểm riêng); lỗi code thì chỉ ra bảng và cột | 2/4 |
| Bỏ gate3 | 174/174 | 30/30 = 100.0% [88.6%, 100.0%] | 48/120 = 40.0% [31.7%, 48.9%] (+54 cảnh báo) | 0/20 = 0.0% [0.0%, 16.1%] | 2/4 = 50.0% [15.0%, 85.0%] | 0/2026 = 0.0% [0.0%, 0.2%] | - | 79714 | có, 132/132 lượt dữ liệu bắt được | 2/4 |
| Bỏ bộ so lệch | 174/174 | 30/30 = 100.0% [88.6%, 100.0%] | 48/120 = 40.0% [31.7%, 48.9%] (+54 cảnh báo) | 0/20 = 0.0% [0.0%, 16.1%] | 2/4 = 50.0% [15.0%, 85.0%] | 0/2026 = 0.0% [0.0%, 0.2%] | - | 79714 | có, 132/132 lượt dữ liệu bắt được | 2/4 |
| Đầy đủ | 174/174 | 30/30 = 100.0% [88.6%, 100.0%] | 48/120 = 40.0% [31.7%, 48.9%] (+54 cảnh báo) | 0/20 = 0.0% [0.0%, 16.1%] | 4/4 = 100.0% [51.0%, 100.0%] | 0/2026 = 0.0% [0.0%, 0.2%] | 66,674 | 66674 | có, 132/132 lượt dữ liệu bắt được | 4/4 |

recall = tỷ lệ lượt bị CHẶN [KTC 95% Wilson]; số lượt chỉ cảnh báo ghi trong ngoặc. Lượt kiểm tra là tất định nên các lần lặp không độc lập (xem E1).

- **B0** không đo: suy ra theo định nghĩa. Không có cổng nào thì mọi dòng của mọi lô bị tiêm và mọi dòng bảng AI-ready bị lỗi code đều lên AI-ready, và không lô sạch nào bị chặn.
- **Contam quy theo lượt** = tổng số dòng các lượt không bị chặn, cùng cách tính cho mọi hệ. **Contam đo thật** (chỉ có ở E1) có thể nhỏ hơn vì gate3 chặn cả bảng khi một lượt khác cùng lần chạy sai.
- **GX**: kỳ vọng mức warning trượt tính là cảnh báo, còn lại là chặn. Khoảng phân phối lấy từ [p1, p99] của chính các lô sạch đợt 1-2, nên theo cách dựng đã có khoảng 2% lô nằm ngoài ở mỗi cột.
- **Bỏ gate3 / bỏ bộ so lệch** suy từ log E1, là cận dưới (cổng đứng sau có thể bắt được nhưng chưa có dịp chạy).

## E1b: chỉ các lô đủ điều kiện gate3 (tách riêng)

| hệ thống | recall glucose_mmol | recall can_nang_pound_nguon | FPR (theo lô, mức chặn) | Contam quy theo lượt |
|---|---|---|---|---|
| B0 không quản trị | 0/2 = 0.0% [0.0%, 65.8%] | 0/1 = 0.0% [0.0%, 79.3%] | 0/2026 = 0.0% [0.0%, 0.2%] | 81386 |
| GX (chỉ hợp đồng) | 0/2 = 0.0% [0.0%, 65.8%] | 0/1 = 0.0% [0.0%, 79.3%] | 0/2026 = 0.0% [0.0%, 0.2%] | 81386 |
| GX (hợp đồng + phân phối) | 1/2 = 50.0% [9.5%, 90.5%] | 1/1 = 100.0% [20.7%, 100.0%] | 129/2026 = 6.4% [5.4%, 7.5%] | 79159 |
| Bỏ gate3 | 0/2 = 0.0% [0.0%, 65.8%] | 0/1 = 0.0% [0.0%, 79.3%] (+1 cảnh báo) | 0/2026 = 0.0% [0.0%, 0.2%] | 81386 |
| Đầy đủ | 2/2 = 100.0% [34.2%, 100.0%] | 0/1 = 0.0% [0.0%, 79.3%] (+1 cảnh báo) | 0/2026 = 0.0% [0.0%, 0.2%] | 1333 |

n = glucose_mmol: 2, can_nang_pound_nguon: 1 (mọi viện đủ điều kiện, nhiều nhất 10 mỗi lỗi). Không gộp vào bảng trên. FPR là cùng số đo như bảng trên, đặt cạnh để thấy cái giá của mỗi cách phát hiện.

## GX trên lô sạch

| lô sạch | GX (chỉ hợp đồng) | GX (hợp đồng + phân phối) |
|---|---|---|
| đợt 1-2 (dùng để lấy khoảng phân phối) | 0/1363 = 0.0% [0.0%, 0.3%] | 70/1363 = 5.1% [4.1%, 6.4%] |
| đợt 3 (chưa thấy) | 0/663 = 0.0% [0.0%, 0.6%] | 59/663 = 8.9% [7.0%, 11.3%] |

**Lưu ý khi đọc FPR của GX.** Lô bất thường tự nhiên bị loại khỏi mẫu âm theo kết luận của CHÍNH hệ thống đang so, nên suite sinh từ cùng hợp đồng gần như không thể báo oan trên phần còn lại. Trên các lô bị loại, GX có thể chặn cả lô mà hệ thống chỉ cảnh báo (GX không có luật ít nhất 5 dòng lỗi):

| mức của hệ thống ở lần tham chiếu | số lô | GX (chỉ hợp đồng) chặn | GX (hợp đồng + phân phối) chặn |
|---|---|---|---|
| CANH_BAO | 212 | 20 | 49 |
| CHAN | 6 | 6 | 6 |

Kỳ vọng làm trượt lô sạch:

| bảng | kỳ vọng | số lô |
|---|---|---|
| patient | expect_column_mean_to_be_between(admissionweight) | 21 |
| vital | expect_column_mean_to_be_between(respiration) | 17 |
| lab | expect_column_mean_to_be_between(labresult) | 14 |
| patient | expect_column_mean_to_be_between(unitdischargeoffset) | 13 |
| patient | expect_column_mean_to_be_between(admissionheight) | 13 |
| lab | expect_column_mean_to_be_between(labresultoffset) | 13 |
| vital | expect_column_mean_to_be_between(heartrate) | 11 |
| vital | expect_column_mean_to_be_between(observationoffset) | 10 |
| vital | expect_column_mean_to_be_between(sao2) | 9 |
| apache | expect_column_mean_to_be_between(eyes) | 7 |
| apache | expect_column_mean_to_be_between(motor) | 6 |
| vital | expect_column_mean_to_be_between(systemicmean) | 5 |
| apache | expect_column_mean_to_be_between(verbal) | 4 |
| vital | expect_column_mean_to_be_between(temperature) | 4 |

Thời gian GX mỗi lô (giây, chỉ phần kiểm định, không tính đọc tệp):

| bảng | số lô | trung vị | p95 | tổng |
|---|---|---|---|---|
| apache | 561 | 0.0566 | 0.0588 | 33.32 |
| lab | 493 | 0.0425 | 0.04524 | 21.47 |
| patient | 538 | 0.08315 | 0.0873 | 45.73 |
| vital | 434 | 0.0573 | 0.0639 | 25.48 |

## Lỗi code khi tắt bộ so lệch (đo thật)

| lỗi code | đầy đủ (E1) | bỏ so lệch, suy từ log | bỏ so lệch, ĐO THẬT | AI-ready bị ghi | dòng AI-ready sai | GX kỳ vọng trượt mới | sửa code thì sạch lại |
|---|---|---|---|---|---|---|---|
| can_nang_pound | CHAN | LOT | LOT (none) | True | 6024/6520 | standardized_patients: expect_column_mean_to_be_between(weight_kg); ai_ready_encounters: expect_column_mean_to_be_between(weight_kg) | True |
| dao_nhan_ra_vien | CHAN | CHAN | CHAN (gate3) | False | 0/6520 | không có | True |

Cột "suy từ log" là cận dưới. Ở đây số đo thật trùng với số suy từ log.

Với dao_nhan_ra_vien, tắt bộ so lệch rồi gate3 VẪN chặn nên bảng AI-ready sai không được ghi; GX kiểm bảng sai dựng trong bộ nhớ bằng đúng hàm build_encounters.
