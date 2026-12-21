# Kết quả thực nghiệm E5

Máy: 11th Gen Intel(R) Core(TM) i5-11400H @ 2.70GHz, 12 luồng, RAM 22.7 GB, Ubuntu 26.04.1 LTS (7.0.0-48-generic). Spark 4.2.0, Delta 4.4.1, Python 3.14.4. Metadata DB PostgreSQL, governance-api tiến trình riêng, gọi qua HTTP (127.0.0.1). Code d60beb1 (d60beb1bd6).

Phần bị loại vì THAT_BAI: 0.

Dữ liệu: 187 viện, 2,558,219 dòng raw, 130.77 MB. Mỗi số đo chỉ có 2–3 lần chạy: báo từng số, trung bình và min–max, **không** tính khoảng tin cậy hay kiểm định thống kê. Lần khởi động (KD) có trong CSV nhưng không tính.

## Tổng quan

| Đại lượng | Chạy đầy đủ: từng lần | Chạy đầy đủ: TB (min–max) | Tăng dần 1 viện: từng lần | Tăng dần 1 viện: TB (min–max) |
|---|---|---|---|---|
| Tổng thời gian (s) | 131.8 / 128.1 / 126.3 | 128.7 (126.3–131.8, n=3) | 99.6 / 94.6 / 92.2 | 95.4 (92.2–99.6, n=3) |
| T_gov: trong lời gọi API (s) | 38.0 / 37.2 / 36.5 | 37.2 (36.5–38.0, n=3) | 32.3 / 30.4 / 30.6 | 31.1 (30.4–32.3, n=3) |
| T_proc: phần còn lại (s) | 93.8 / 91.0 / 89.8 | 91.5 (89.8–93.8, n=3) | 67.3 / 64.2 / 61.6 | 64.4 (61.6–67.3, n=3) |
| T_gov / T_proc | 0.405 / 0.408 / 0.407 | 0.407 (0.405–0.408, n=3) | 0.479 / 0.474 / 0.496 | 0.483 (0.474–0.496, n=3) |
| Quản trị phía pipeline, cận dưới (s) | 43.2 / 41.8 / 41.6 | 42.2 (41.6–43.2, n=3) | 22.3 / 20.9 / 18.6 | 20.6 (18.6–22.3, n=3) |
| Quản trị phía pipeline, cận trên (s) | 65.4 / 63.3 / 62.2 | 63.6 (62.2–65.4, n=3) | 42.8 / 40.9 / 38.5 | 40.7 (38.5–42.8, n=3) |
| Ghi sổ kiểm toán, nằm trong T_gov (s) | 5.74 / 5.63 / 5.52 | 5.63 (5.52–5.74, n=3) | 6.09 / 5.74 / 5.86 | 5.90 (5.74–6.09, n=3) |
| Số dòng kiểm toán | 5,486 / 5,486 / 5,486 | 5,486 (5,486–5,486, n=3) | 5,520 / 5,520 / 5,520 | 5,520 (5,520–5,520, n=3) |
| Số lời gọi API | 9,819 / 9,819 / 9,818 | 9,819 (9,818–9,819, n=3) | 9,824 / 9,824 / 9,821 | 9,823 (9,821–9,824, n=3) |

**T_gov KHÔNG phải toàn bộ chi phí quản trị.** Phía pipeline còn lập hồ sơ, tính thống kê gate 3, checksum, chờ lineage. *Cận dưới* chỉ tính các bước thuần quản trị; *cận trên* cộng thêm các bước lẫn, trong đó có cả việc xử lý dữ liệu mà không có quản trị vẫn phải làm. Chi phí quản trị toàn phần nằm giữa T_gov + cận dưới và T_gov + cận trên. T_gov cũng không gồm CPU mà API / PostgreSQL chiếm của Spark khi chạy chung một máy. API gọi qua HTTP trên 127.0.0.1: không có độ trễ của mạng giữa hai máy.

## Thời gian theo bước

**Cách đọc.** Thời gian độc quyền: mỗi khoảnh khắc thuộc đúng một bước nên tổng các bước = tổng thời gian. Spark lười,
phép tính rơi vào bước chứa *action* đầu tiên:

- *Hồ sơ đầu ra standardized / AI-ready* là bước **lẫn**: `collect()` của `profile_spark` là action đầu tiên trên bảng đã
  `cache()`, nên gồm cả đọc CSV, chuẩn hóa, join, giả danh HMAC. Không tách được nếu không thêm action vào pipeline.
- *Chuẩn hóa*, *Dựng AI-ready* chỉ còn dựng kế hoạch, ghi Delta (đọc từ cache), đếm ô làm sạch: **nhỏ hơn** công thật.
- *Gate 3* gồm mọi job Spark tính thống kê phía pipeline. *Lineage* gồm cả thời gian chờ sự kiện OpenLineage tới API.
- *Kiểm toán* xảy ra trong API, bên trong lời gọi của các bước khác: báo riêng, **không** cộng thêm vào tổng.

![E5_thoi_gian_theo_buoc](E5_thoi_gian_theo_buoc.png)

### Chạy đầy đủ

| Bước | Loại | Từng lần (s) | Trung bình (s) | Min–max (s) | % tổng | Trong lời gọi API (s) | Ngoài API (s) |
|---|---|---|---|---|---|---|---|
| Lập hồ sơ lô raw | quản trị | 22.6 / 21.2 / 22.1 | 21.97 | 21.2–22.6 | 17.1 | 0.4 | 21.57 |
| Gate 1 + 2 | quản trị | 17.0 / 15.9 / 16.0 | 16.28 | 15.9–17.0 | 12.6 | 15.74 | 0.54 |
| Chuẩn hóa (kế hoạch + ghi Delta) | dữ liệu | 8.7 / 7.8 / 7.7 | 8.06 | 7.7–8.7 | 6.3 | 0 | 8.06 |
| Hồ sơ đầu ra standardized + tính lười của chuẩn hóa | lẫn | 10.4 / 9.9 / 9.3 | 9.85 | 9.3–10.4 | 7.6 | 0 | 9.85 |
| Dựng AI-ready (kế hoạch + ghi Delta) | dữ liệu | 9.0 / 8.9 / 8.9 | 8.9 | 8.9–9.0 | 6.9 | 0 | 8.9 |
| Hồ sơ đầu ra AI-ready + tính lười của dựng bảng | lẫn | 11.8 / 11.6 / 11.3 | 11.59 | 11.3–11.8 | 9 | 0 | 11.59 |
| Gate 3 (kể cả thống kê bằng Spark) | quản trị | 7.1 / 7.1 / 7.1 | 7.09 | 7.1–7.1 | 5.5 | 0.29 | 6.8 |
| So lệch đầu ra | quản trị | 2.9 / 2.7 / 2.7 | 2.78 | 2.7–2.9 | 2.2 | 2.77 | 0 |
| Provenance (kể cả checksum) | quản trị | 16.1 / 15.8 / 15.6 | 15.84 | 15.6–16.1 | 12.3 | 6.21 | 9.63 |
| Lineage (kể cả chờ sự kiện) | quản trị | 11.9 / 12.2 / 11.0 | 11.69 | 11.0–12.2 | 9.1 | 8.09 | 3.6 |
| Catalog, quyền, hợp đồng | quản trị | 3.6 / 4.0 / 3.7 | 3.76 | 3.6–4.0 | 2.9 | 3.72 | 0.04 |
| Phần khác | dữ liệu | 10.8 / 11.0 / 11.0 | 10.94 | 10.8–11.0 | 8.5 | 0 | 10.94 |

![E5_quan_tri_day_du](E5_quan_tri_day_du.png)

Lời gọi API (trung bình mỗi lần chạy, 12 thao tác tốn thời gian nhất trong 28):

| Thao tác | Số lời gọi | Giây | ms / lời gọi | KB gửi | KB nhận | Lời gọi lỗi |
|---|---|---|---|---|---|---|
| gates.check | 4,488 | 12.56 | 2.8 | 9,582 | 176.2 | 0 |
| lineage.ingest | 6 | 6.3 | 1,050 | 4.9 | 840 | 0 |
| provenance.record_batch | 2,244 | 3.55 | 1.6 | 857.3 | 62.5 | 0 |
| schema.latest | 2,244 | 3.17 | 1.4 | 85.8 | 2,627 | 0 |
| provenance.record_version | 6 | 2.56 | 426.3 | 48.6 | 0.2 | 0 |
| access.decide | 757 | 2.2 | 2.9 | 60 | 86.7 | 0 |
| drift.check | 6 | 2.13 | 355.6 | 47.4 | 0.2 | 0 |
| catalog.reconcile | 1 | 1.37 | 1,371 | 0.1 | 0 | 0 |
| lineage.find_event | 12.7 | 1 | 78.6 | 1 | 13,467 | 0 |
| violations.update_affected_ai_tables | 1 | 0.7 | 698.9 | 0.1 | 0 | 0 |
| drift.previous_for_subset | 3 | 0.64 | 213.1 | 39.8 | 0.1 | 0 |
| profiles.save | 4 | 0.38 | 93.9 | 4,802 | 0.1 | 0 |

### Tăng dần 1 viện

| Bước | Loại | Từng lần (s) | Trung bình (s) | Min–max (s) | % tổng | Trong lời gọi API (s) | Ngoài API (s) |
|---|---|---|---|---|---|---|---|
| Lập hồ sơ lô raw | quản trị | 4.3 / 4.5 / 2.1 | 3.64 | 2.1–4.5 | 3.8 | 0.73 | 2.91 |
| Gate 1 + 2 | quản trị | 18.3 / 16.8 / 17.1 | 17.38 | 16.8–18.3 | 18.2 | 16.81 | 0.57 |
| Chuẩn hóa (kế hoạch + ghi Delta) | dữ liệu | 1.4 / 1.3 / 1.2 | 1.28 | 1.2–1.4 | 1.3 | 0 | 1.28 |
| Hồ sơ đầu ra standardized + tính lười của chuẩn hóa | lẫn | 9.0 / 8.7 / 8.7 | 8.83 | 8.7–9.0 | 9.2 | 0 | 8.83 |
| Dựng AI-ready (kế hoạch + ghi Delta) | dữ liệu | 12.3 / 12.1 / 12.0 | 12.15 | 12.0–12.3 | 12.7 | 0 | 12.15 |
| Hồ sơ đầu ra AI-ready + tính lười của dựng bảng | lẫn | 11.5 / 11.3 / 11.2 | 11.34 | 11.2–11.5 | 11.9 | 0 | 11.34 |
| Gate 3 (kể cả thống kê bằng Spark) | quản trị | 7.4 / 7.1 / 6.9 | 7.15 | 6.9–7.4 | 7.5 | 0.27 | 6.88 |
| So lệch đầu ra | quản trị | 3.0 / 2.9 / 2.8 | 2.9 | 2.8–3.0 | 3 | 2.89 | 0 |
| Provenance (kể cả checksum) | quản trị | 17.2 / 15.8 / 15.9 | 16.3 | 15.8–17.2 | 17.1 | 6.34 | 9.97 |
| Lineage (kể cả chờ sự kiện) | quản trị | 0.5 / 0.5 / 0.6 | 0.5 | 0.5–0.6 | 0.5 | 0.29 | 0.21 |
| Catalog, quyền, hợp đồng | quản trị | 3.9 / 3.7 / 3.8 | 3.79 | 3.7–3.9 | 4 | 3.75 | 0.04 |
| Phần khác | dữ liệu | 10.9 / 9.8 / 9.9 | 10.19 | 9.8–10.9 | 10.7 | 0 | 10.19 |

![E5_quan_tri_tang_dan](E5_quan_tri_tang_dan.png)

Lời gọi API (trung bình mỗi lần chạy, 12 thao tác tốn thời gian nhất trong 32):

| Thao tác | Số lời gọi | Giây | ms / lời gọi | KB gửi | KB nhận | Lời gọi lỗi |
|---|---|---|---|---|---|---|
| gates.check | 4,488 | 13.49 | 3 | 9,582 | 181.6 | 0 |
| provenance.record_batch | 2,244 | 3.67 | 1.6 | 857.3 | 63.6 | 0 |
| schema.latest | 2,244 | 3.28 | 1.5 | 85.8 | 2,627 | 0 |
| provenance.record_version | 6 | 2.38 | 397 | 49.9 | 0.2 | 0 |
| access.decide | 757 | 2.32 | 3.1 | 60 | 87 | 0 |
| drift.check | 6 | 2.19 | 364.5 | 48.7 | 0.2 | 0 |
| catalog.reconcile | 1 | 1.18 | 1,181 | 0.1 | 0 | 0 |
| drift.previous_for_subset | 3 | 0.7 | 234.9 | 41.2 | 0.1 | 0 |
| profiles.load | 4 | 0.59 | 147.6 | 154.9 | 4,787 | 0 |
| readiness.check | 3 | 0.27 | 90.1 | 1,041 | 12.8 | 0 |
| lineage.ingest | 6 | 0.24 | 39.6 | 4.9 | 0.6 | 0 |
| sources.check_semantics | 1 | 0.16 | 157.9 | 1.1 | 2.3 | 0 |

## Dữ liệu gửi lên nền tảng so với dữ liệu raw

| Loại | Raw cả kho (MB) | Raw mới trong lần chạy (MB) | Pipeline gửi API (MB) | Spark gửi OpenLineage (MB) | Tổng gửi (MB) | API trả về (MB) | Gửi / raw cả kho (%) | Gửi / raw mới (%) |
|---|---|---|---|---|---|---|---|---|
| Chạy đầy đủ | 130.8 | 130.8 | 16.34 | 31.35 | 47.69 | 17.53 | 36.47 | 36.47 |
| Tăng dần 1 viện | 130.8 | 0.36 | 11.68 | 0.31 | 11.99 | 11.42 | 9.169 | 3,354 |

Byte gửi API = thân yêu cầu (không tính header). Byte OpenLineage = độ dài payload JSON lưu trong bảng `openlineage_events` (API ghi lại JSON nên lệch nhẹ so với byte trên đường truyền). Không có dòng dữ liệu bệnh nhân nào trong các thao tác này; hồ sơ có kèm tối đa 3 giá trị ví dụ mỗi luật bị vi phạm.

## Dung lượng metadata DB

`pg_database_size` trước và sau mỗi lần chạy; trước lần chạy đầy đủ, DB chỉ có cấu hình và đăng ký tầng raw.

### Chạy đầy đủ: tăng 12.58 (12.56–12.59, n=3) MB mỗi lần chạy

| Bảng | Tăng TB (MB) | Sau khi chạy (MB) |
|---|---|---|
| lineage_edges | 3.406 | 3.438 |
| batch_profiles | 2.336 | 2.352 |
| schema_versions | 1.867 | 1.891 |
| openlineage_events | 1.773 | 1.805 |
| audit_log | 1.555 | 1.805 |
| batch_ingestions | 0.883 | 0.906 |

### Tăng dần 1 viện: tăng 3.31 (3.18–3.44, n=3) MB mỗi lần chạy

| Bảng | Tăng TB (MB) | Sau khi chạy (MB) |
|---|---|---|
| audit_log | 1.562 | 4.938 |
| batch_ingestions | 0.826 | 2.557 |
| schema_versions | 0.38 | 2.557 |
| dataset_version_inputs | 0.224 | 0.727 |
| violations | 0.154 | 0.641 |
| openlineage_events | 0.062 | 1.93 |
