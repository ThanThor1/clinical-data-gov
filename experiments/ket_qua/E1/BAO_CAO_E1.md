# Kết quả thực nghiệm E1

Máy: AMD Ryzen 5 6600H with Radeon Graphics, 12 luồng, RAM 14.3 GB, Ubuntu 26.04 LTS (7.0.0-48-generic). Spark 4.2.0, Delta 4.4.1, Python 3.13.13. Metadata DB SQLite, governance-api trong tiến trình (TestClient). Code ea69c1e-dirty (ea69c1efb8).

Phần bị loại vì THAT_BAI: 0.
Các lần khởi động trước dùng code khác: 2026-12-21 14:42:14 ade3e98; 2026-12-21 15:02:35 c0fc070-dirty.

Lượt trong thiết kế: 174; đã đo 174; bị loại vì lần chạy THAT_BAI: 0; chưa chạy: 0.

## Hiệu chỉnh

Chạy đầy đủ (tham chiếu): 298.9 s. Tăng dần, 1 viện đổi: trung bình 171.7 s (3 lần). Lô bất thường tự nhiên của dữ liệu thật: 218/2244 (không bị tiêm, không là mẫu âm): CANH_BAO 212, CHAN 6.

## Phát hiện theo loại lỗi

| loại lỗi | n | chặn | cảnh báo | lọt | recall (chặn) [KTC 95%] | recall (chặn + cảnh báo) [KTC 95%] | cổng bắt | dòng lọt AI-ready |
|---|---|---|---|---|---|---|---|---|
| doi_ten | 10 | 10 | 0 | 0 | 10/10 = 100.0% [72.2%, 100.0%] | 10/10 = 100.0% [72.2%, 100.0%] | gate1 (10) | 0 |
| doi_kieu | 10 | 10 | 0 | 0 | 10/10 = 100.0% [72.2%, 100.0%] | 10/10 = 100.0% [72.2%, 100.0%] | gate1 (10) | 0 |
| xoa_cot | 10 | 10 | 0 | 0 | 10/10 = 100.0% [72.2%, 100.0%] | 10/10 = 100.0% [72.2%, 100.0%] | gate1 (10) | 0 |
| nhip_tim_500 | 60 | 40 | 20 | 0 | 40/60 = 66.7% [54.1%, 77.3%] | 60/60 = 100.0% [94.0%, 100.0%] | gate2 (60) | 58318 |
| thieu_can_nang | 60 | 8 | 34 | 18 | 8/60 = 13.3% [6.9%, 24.2%] | 42/60 = 70.0% [57.5%, 80.1%] | gate2 (42) | 194 |
| glucose_mmol | 10 | 0 | 0 | 10 | 0/10 = 0.0% [0.0%, 27.8%] | 0/10 = 0.0% [0.0%, 27.8%] | - | 8123 |
| can_nang_pound_nguon | 10 | 0 | 0 | 10 | 0/10 = 0.0% [0.0%, 27.8%] | 0/10 = 0.0% [0.0%, 27.8%] | - | 39 |
| can_nang_pound | 2 | 2 | 0 | 0 | 2/2 = 100.0% [34.2%, 100.0%] | 2/2 = 100.0% [34.2%, 100.0%] | drift (2) | 0 |
| dao_nhan_ra_vien | 2 | 2 | 0 | 0 | 2/2 = 100.0% [34.2%, 100.0%] | 2/2 = 100.0% [34.2%, 100.0%] | gate3 (2) | 0 |

![E1_recall_theo_loai](E1_recall_theo_loai.png)

## Theo nhóm lỗi

| nhóm | n | chặn | cảnh báo | lọt | recall (chặn) [KTC 95%] | recall (chặn + cảnh báo) [KTC 95%] | cổng bắt | dòng lọt AI-ready |
|---|---|---|---|---|---|---|---|---|
| cấu trúc | 30 | 30 | 0 | 0 | 30/30 = 100.0% [88.6%, 100.0%] | 30/30 = 100.0% [88.6%, 100.0%] | gate1 (30) | 0 |
| giá trị | 120 | 48 | 54 | 18 | 48/120 = 40.0% [31.7%, 48.9%] | 102/120 = 85.0% [77.5%, 90.3%] | gate2 (102) | 58512 |
| sai đơn vị | 20 | 0 | 0 | 20 | 0/20 = 0.0% [0.0%, 16.1%] | 0/20 = 0.0% [0.0%, 16.1%] | - | 8162 |
| lỗi code | 4 | 4 | 0 | 0 | 4/4 = 100.0% [51.0%, 100.0%] | 4/4 = 100.0% [51.0%, 100.0%] | drift (2), gate3 (2) | 0 |

## Theo cường độ (lỗi giá trị)

| loại / cường độ | n | chặn | cảnh báo | lọt | recall (chặn) [KTC 95%] | recall (chặn + cảnh báo) [KTC 95%] | cổng bắt | dòng lọt AI-ready |
|---|---|---|---|---|---|---|---|---|
| nhip_tim_500 / dưới ngưỡng | 20 | 0 | 20 | 0 | 0/20 = 0.0% [0.0%, 16.1%] | 20/20 = 100.0% [83.9%, 100.0%] | gate2 (20) | 58318 |
| nhip_tim_500 / vừa vượt | 20 | 20 | 0 | 0 | 20/20 = 100.0% [83.9%, 100.0%] | 20/20 = 100.0% [83.9%, 100.0%] | gate2 (20) | 0 |
| nhip_tim_500 / vượt xa | 20 | 20 | 0 | 0 | 20/20 = 100.0% [83.9%, 100.0%] | 20/20 = 100.0% [83.9%, 100.0%] | gate2 (20) | 0 |
| thieu_can_nang / dưới ngưỡng | 20 | 0 | 2 | 18 | 0/20 = 0.0% [0.0%, 16.1%] | 2/20 = 10.0% [2.8%, 30.1%] | gate2 (2) | 78 |
| thieu_can_nang / vừa vượt | 20 | 4 | 16 | 0 | 4/20 = 20.0% [8.1%, 41.6%] | 20/20 = 100.0% [83.9%, 100.0%] | gate2 (20) | 58 |
| thieu_can_nang / vượt xa | 20 | 4 | 16 | 0 | 4/20 = 20.0% [8.1%, 41.6%] | 20/20 = 100.0% [83.9%, 100.0%] | gate2 (20) | 58 |

![E1_recall_theo_cuong_do](E1_recall_theo_cuong_do.png)

Không kể cường độ "dưới ngưỡng" (đúng luật thì KHÔNG bị chặn): lỗi giá trị 48/80 = 60.0% [49.0%, 70.0%]; mọi lỗi dữ liệu 78/130 = 60.0% [51.4%, 68.0%]; kể cả lỗi code 82/134 = 61.2% [52.7%, 69.0%].

## Theo nhóm viện (lỗi dữ liệu)

| nhóm viện | n | chặn | cảnh báo | lọt | recall (chặn) [KTC 95%] | recall (chặn + cảnh báo) [KTC 95%] | cổng bắt | dòng lọt AI-ready |
|---|---|---|---|---|---|---|---|---|
| nhỏ | 51 | 21 | 18 | 12 | 21/51 = 41.2% [28.8%, 54.8%] | 39/51 = 76.5% [63.2%, 86.0%] | gate2 (30), gate1 (9) | 5800 |
| vừa | 68 | 28 | 26 | 14 | 28/68 = 41.2% [30.3%, 53.0%] | 54/68 = 79.4% [68.4%, 87.3%] | gate2 (42), gate1 (12) | 38505 |
| lớn | 51 | 29 | 10 | 12 | 29/51 = 56.9% [43.3%, 69.5%] | 39/51 = 76.5% [63.2%, 86.0%] | gate2 (30), gate1 (9) | 22369 |

## Lỗi code

| lỗi / điều kiện | n | chặn | cảnh báo | lọt | recall (chặn) [KTC 95%] | recall (chặn + cảnh báo) [KTC 95%] | cổng bắt | dòng lọt AI-ready |
|---|---|---|---|---|---|---|---|---|
| can_nang_pound / chỉ code đổi | 1 | 1 | 0 | 0 | 1/1 = 100.0% [20.7%, 100.0%] | 1/1 = 100.0% [20.7%, 100.0%] | drift (1) | 0 |
| can_nang_pound / code đổi + 1 viện gửi lại | 1 | 1 | 0 | 0 | 1/1 = 100.0% [20.7%, 100.0%] | 1/1 = 100.0% [20.7%, 100.0%] | drift (1) | 0 |
| dao_nhan_ra_vien / chỉ code đổi | 1 | 1 | 0 | 0 | 1/1 = 100.0% [20.7%, 100.0%] | 1/1 = 100.0% [20.7%, 100.0%] | gate3 (1) | 0 |
| dao_nhan_ra_vien / code đổi + 1 viện gửi lại | 1 | 1 | 0 | 0 | 1/1 = 100.0% [20.7%, 100.0%] | 1/1 = 100.0% [20.7%, 100.0%] | gate3 (1) | 0 |

Mỗi (lỗi x điều kiện) chạy một lần: lỗi giả lập là tất định. Code đã sửa chỉ chạy khi bảng sai được ghi (lọt), ở đơn vị cuối của mỗi loại lỗi, hoặc khi có viện gửi lại (thiet_ke.md, "Lỗi code").

| đơn vị | lỗi | điều kiện | viện gửi lại | kết quả | số vi phạm | bảng sai được ghi | chạy code đã sửa | lý do |
|---|---|---|---|---|---|---|---|---|
| C01 | can_nang_pound | chi_code |  | CHAN | 1 | False | False | bị chặn (bảng sai không được ghi), không phải đơn vị cuối, không có viện gửi lại: trạng thái vẫn sạch |
| C02 | can_nang_pound | code_va_du_lieu | 428 | CHAN | 1 | False | True | đơn vị cuối của loại lỗi: kiểm vòng đời vi phạm; viện 428 gửi lại đã khôi phục: đầu ra phải khớp raw gốc |
| C03 | dao_nhan_ra_vien | chi_code |  | CHAN | 3 | False | False | bị chặn (bảng sai không được ghi), không phải đơn vị cuối, không có viện gửi lại: trạng thái vẫn sạch |
| C04 | dao_nhan_ra_vien | code_va_du_lieu | 95 | CHAN | 3 | False | True | đơn vị cuối của loại lỗi: kiểm vòng đời vi phạm; viện 95 gửi lại đã khôi phục: đầu ra phải khớp raw gốc |

Vòng đời vi phạm, kiểm sau lần chạy code đã sửa ở đơn vị cuối của mỗi loại (vi phạm của đơn vị trước có thể SUPERSEDED vì lần lỗi sau ghi lại đúng lỗi đó):

- can_nang_pound (sau C02): 2 vi phạm, trạng thái {"RESOLVED": 1, "SUPERSEDED": 1}, còn OPEN 0; đã đóng hết (RESOLVED / SUPERSEDED)
- dao_nhan_ra_vien (sau C04): 6 vi phạm, trạng thái {"RESOLVED": 3, "SUPERSEDED": 3}, còn OPEN 0; đã đóng hết (RESOLVED / SUPERSEDED)

## Toàn cục

| cách tính | TP | FN | FP | TN | precision | recall | F1 | FPR (lần chạy x lô) |
|---|---|---|---|---|---|---|---|---|
| lỗi dữ liệu, bắt = chặn | 78 | 92 | 0 | 88860 | 78/78 = 100.0% [95.3%, 100.0%] | 78/170 = 45.9% [38.6%, 53.4%] | 62.9% | 0/88860 = 0.0% [0.0%, 0.0%] |
| lỗi dữ liệu, bắt = chặn hoặc cảnh báo | 132 | 38 | 1584 | 87276 | 132/1716 = 7.7% [6.5%, 9.0%] | 132/170 = 77.6% [70.8%, 83.3%] | 14.0% | 1584/88860 = 1.8% [1.7%, 1.9%] |
| mọi lỗi, bắt = chặn | 82 | 92 | 0 | 88860 | 82/82 = 100.0% [95.5%, 100.0%] | 82/174 = 47.1% [39.9%, 54.5%] | 64.1% | 0/88860 = 0.0% [0.0%, 0.0%] |
| mọi lỗi, bắt = chặn hoặc cảnh báo | 136 | 38 | 1584 | 87276 | 136/1720 = 7.9% [6.7%, 9.3%] | 136/174 = 78.2% [71.5%, 83.7%] | 14.4% | 1584/88860 = 1.8% [1.7%, 1.9%] |

FPR theo LÔ (mỗi lô sạch đếm một lần, báo oan nếu bị ở ít nhất một lần chạy): chặn 0/2026 = 0.0% [0.0%, 0.2%]; chặn hoặc cảnh báo 36/2026 = 1.8% [1.3%, 2.5%].

FPR theo (lần chạy x lô) gộp 44 lần chạy. Phép kiểm là TẤT ĐỊNH: cùng lô, cùng luật cho cùng kết quả ở mọi lần chạy, nên các lần lặp không độc lập và khoảng tin cậy theo (lần chạy x lô) hẹp giả tạo; dùng số theo lô để kết luận. Cùng lý do, hai seed trên một viện cũng không phải mẫu độc lập.

Vi phạm mới trên lô sạch:

| bảng | loại | mức | cột | số lần | số lô |
|---|---|---|---|---|---|
| lab | SCHEMA_TYPE_CHANGED | WARNING | labresulttext | 1584 | 36 |

`SCHEMA_TYPE_CHANGED` ở đợt 1 xuất hiện từ lần chạy thứ hai: chạy lại thì đợt 1 bị so với schema của đợt 3 lần trước (cột kết quả dạng chữ lúc đọc ra số lúc ra chuỗi), lần tham chiếu đầu tiên chưa có gì để so. Vẫn tính là cảnh báo oan.

## Dữ liệu lỗi lọt vào AI-ready

Contam = 66,674 dòng (lỗi dữ liệu 66,674), đếm mọi dòng của lô bị tiêm có mặt ở bảng AI-ready do lần chạy đó ghi (truy qua provenance). 92 lượt không bị chặn, trong đó 0 lượt vẫn 0 dòng vì cả bảng AI-ready bị chặn bởi một lượt KHÁC cùng lần chạy (may mắn của cách xếp lượt, không tính là bắt được). Lô sạch bị bỏ qua do bảng patient cùng đợt bị chặn (kéo theo, không tính vào FPR): 114.

Bảng AI-ready bị ảnh hưởng chỉ ra đúng (lineage): 132/132 lượt dữ liệu có vi phạm.

## Mọi ca LỌT / CẢNH BÁO

| loại lỗi | kết quả | nguyên nhân | số lượt |
|---|---|---|---|
| nhip_tim_500 | CANH_BAO | dưới ngưỡng % | 20 |
| thieu_can_nang | LOT | dưới ngưỡng % | 18 |
| thieu_can_nang | CANH_BAO | chưa đủ 5 dòng lỗi | 34 |
| glucose_mmol | LOT | lô dưới 10 bệnh nhân | 10 |
| can_nang_pound_nguon | LOT | lô dưới 10 bệnh nhân | 10 |

| lần chạy | loại lỗi | cường độ | seed | viện | nhóm | kết quả | cổng | dòng của lô | ô sửa | dòng lọt | nguyên nhân |
|---|---|---|---|---|---|---|---|---|---|---|---|
| T002 | nhip_tim_500 | dưới ngưỡng | 42 | 95 | vua | CANH_BAO | gate2 | 1254 | 6 | 1254 | dưới ngưỡng %: 6/1254 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T006 | nhip_tim_500 | dưới ngưỡng | 43 | 337 | nho | CANH_BAO | gate2 | 903 | 4 | 903 | dưới ngưỡng %: 4/903 dòng nhịp tim 500 = 0.4%, luật chặn khi > 1% |
| T007 | nhip_tim_500 | dưới ngưỡng | 42 | 403 | vua | CANH_BAO | gate2 | 2706 | 13 | 2706 | dưới ngưỡng %: 13/2706 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T008 | nhip_tim_500 | dưới ngưỡng | 42 | 281 | vua | CANH_BAO | gate2 | 7571 | 37 | 7571 | dưới ngưỡng %: 37/7571 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T011 | nhip_tim_500 | dưới ngưỡng | 42 | 183 | lon | CANH_BAO | gate2 | 1566 | 7 | 1566 | dưới ngưỡng %: 7/1566 dòng nhịp tim 500 = 0.4%, luật chặn khi > 1% |
| T011 | nhip_tim_500 | dưới ngưỡng | 43 | 206 | vua | CANH_BAO | gate2 | 5750 | 28 | 5750 | dưới ngưỡng %: 28/5750 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T012 | nhip_tim_500 | dưới ngưỡng | 43 | 197 | lon | CANH_BAO | gate2 | 3880 | 19 | 3880 | dưới ngưỡng %: 19/3880 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T014 | nhip_tim_500 | dưới ngưỡng | 43 | 95 | vua | CANH_BAO | gate2 | 1254 | 6 | 1254 | dưới ngưỡng %: 6/1254 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T016 | nhip_tim_500 | dưới ngưỡng | 42 | 197 | lon | CANH_BAO | gate2 | 3880 | 19 | 3880 | dưới ngưỡng %: 19/3880 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T017 | nhip_tim_500 | dưới ngưỡng | 43 | 428 | nho | CANH_BAO | gate2 | 827 | 4 | 827 | dưới ngưỡng %: 4/827 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T017 | nhip_tim_500 | dưới ngưỡng | 43 | 383 | nho | CANH_BAO | gate2 | 574 | 2 | 574 | dưới ngưỡng %: 2/574 dòng nhịp tim 500 = 0.3%, luật chặn khi > 1% |
| T019 | nhip_tim_500 | dưới ngưỡng | 42 | 428 | nho | CANH_BAO | gate2 | 827 | 4 | 827 | dưới ngưỡng %: 4/827 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T019 | nhip_tim_500 | dưới ngưỡng | 42 | 383 | nho | CANH_BAO | gate2 | 574 | 2 | 574 | dưới ngưỡng %: 2/574 dòng nhịp tim 500 = 0.3%, luật chặn khi > 1% |
| T021 | nhip_tim_500 | dưới ngưỡng | 43 | 183 | lon | CANH_BAO | gate2 | 1566 | 7 | 1566 | dưới ngưỡng %: 7/1566 dòng nhịp tim 500 = 0.4%, luật chặn khi > 1% |
| T024 | nhip_tim_500 | dưới ngưỡng | 42 | 337 | nho | CANH_BAO | gate2 | 903 | 4 | 903 | dưới ngưỡng %: 4/903 dòng nhịp tim 500 = 0.4%, luật chặn khi > 1% |
| T024 | nhip_tim_500 | dưới ngưỡng | 43 | 181 | lon | CANH_BAO | gate2 | 4128 | 20 | 4128 | dưới ngưỡng %: 20/4128 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T024 | nhip_tim_500 | dưới ngưỡng | 43 | 281 | vua | CANH_BAO | gate2 | 7571 | 37 | 7571 | dưới ngưỡng %: 37/7571 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T027 | nhip_tim_500 | dưới ngưỡng | 42 | 206 | vua | CANH_BAO | gate2 | 5750 | 28 | 5750 | dưới ngưỡng %: 28/5750 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T029 | nhip_tim_500 | dưới ngưỡng | 43 | 403 | vua | CANH_BAO | gate2 | 2706 | 13 | 2706 | dưới ngưỡng %: 13/2706 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T034 | nhip_tim_500 | dưới ngưỡng | 42 | 181 | lon | CANH_BAO | gate2 | 4128 | 20 | 4128 | dưới ngưỡng %: 20/4128 dòng nhịp tim 500 = 0.5%, luật chặn khi > 1% |
| T001 | thieu_can_nang | dưới ngưỡng | 43 | 428 | nho | LOT | none | 3 | 1 | 3 | dưới ngưỡng %: 1/3 ô cân nặng trống = 33.3%, luật chặn khi > 40% |
| T002 | thieu_can_nang | dưới ngưỡng | 42 | 281 | vua | LOT | none | 4 | 1 | 4 | dưới ngưỡng %: 1/4 ô cân nặng trống = 25.0%, luật chặn khi > 40% |
| T004 | thieu_can_nang | dưới ngưỡng | 42 | 95 | vua | LOT | none | 4 | 1 | 4 | dưới ngưỡng %: 1/4 ô cân nặng trống = 25.0%, luật chặn khi > 40% |
| T010 | thieu_can_nang | dưới ngưỡng | 42 | 197 | lon | LOT | none | 4 | 1 | 4 | dưới ngưỡng %: 1/4 ô cân nặng trống = 25.0%, luật chặn khi > 40% |
| T012 | thieu_can_nang | dưới ngưỡng | 43 | 181 | lon | LOT | none | 5 | 1 | 5 | dưới ngưỡng %: 1/5 ô cân nặng trống = 20.0%, luật chặn khi > 40% |
| T013 | thieu_can_nang | dưới ngưỡng | 42 | 206 | vua | LOT | none | 4 | 1 | 4 | dưới ngưỡng %: 1/4 ô cân nặng trống = 25.0%, luật chặn khi > 40% |
| T015 | thieu_can_nang | dưới ngưỡng | 43 | 206 | vua | LOT | none | 4 | 1 | 4 | dưới ngưỡng %: 1/4 ô cân nặng trống = 25.0%, luật chặn khi > 40% |
| T015 | thieu_can_nang | dưới ngưỡng | 43 | 403 | vua | CANH_BAO | gate2 | 4 | 1 | 4 | chưa đủ 5 dòng lỗi: 2/4 ô cân nặng trống = 50.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T016 | thieu_can_nang | dưới ngưỡng | 43 | 95 | vua | LOT | none | 4 | 1 | 4 | dưới ngưỡng %: 1/4 ô cân nặng trống = 25.0%, luật chặn khi > 40% |
| T016 | thieu_can_nang | dưới ngưỡng | 43 | 337 | nho | LOT | none | 3 | 1 | 3 | dưới ngưỡng %: 1/3 ô cân nặng trống = 33.3%, luật chặn khi > 40% |
| T018 | thieu_can_nang | dưới ngưỡng | 42 | 337 | nho | LOT | none | 3 | 1 | 3 | dưới ngưỡng %: 1/3 ô cân nặng trống = 33.3%, luật chặn khi > 40% |
| T018 | thieu_can_nang | dưới ngưỡng | 42 | 181 | lon | LOT | none | 5 | 1 | 5 | dưới ngưỡng %: 1/5 ô cân nặng trống = 20.0%, luật chặn khi > 40% |
| T019 | thieu_can_nang | dưới ngưỡng | 42 | 183 | lon | LOT | none | 5 | 1 | 5 | dưới ngưỡng %: 1/5 ô cân nặng trống = 20.0%, luật chặn khi > 40% |
| T021 | thieu_can_nang | dưới ngưỡng | 42 | 403 | vua | CANH_BAO | gate2 | 4 | 1 | 4 | chưa đủ 5 dòng lỗi: 2/4 ô cân nặng trống = 50.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T022 | thieu_can_nang | dưới ngưỡng | 43 | 197 | lon | LOT | none | 4 | 1 | 4 | dưới ngưỡng %: 1/4 ô cân nặng trống = 25.0%, luật chặn khi > 40% |
| T025 | thieu_can_nang | dưới ngưỡng | 42 | 383 | nho | LOT | none | 3 | 1 | 3 | dưới ngưỡng %: 1/3 ô cân nặng trống = 33.3%, luật chặn khi > 40% |
| T026 | thieu_can_nang | dưới ngưỡng | 43 | 281 | vua | LOT | none | 4 | 1 | 4 | dưới ngưỡng %: 1/4 ô cân nặng trống = 25.0%, luật chặn khi > 40% |
| T029 | thieu_can_nang | dưới ngưỡng | 42 | 428 | nho | LOT | none | 3 | 1 | 3 | dưới ngưỡng %: 1/3 ô cân nặng trống = 33.3%, luật chặn khi > 40% |
| T029 | thieu_can_nang | dưới ngưỡng | 43 | 383 | nho | LOT | none | 3 | 1 | 3 | dưới ngưỡng %: 1/3 ô cân nặng trống = 33.3%, luật chặn khi > 40% |
| T031 | thieu_can_nang | dưới ngưỡng | 43 | 183 | lon | LOT | none | 5 | 1 | 5 | dưới ngưỡng %: 1/5 ô cân nặng trống = 20.0%, luật chặn khi > 40% |
| T001 | thieu_can_nang | vừa vượt | 43 | 383 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T003 | thieu_can_nang | vừa vượt | 42 | 428 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T010 | thieu_can_nang | vừa vượt | 42 | 281 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T013 | thieu_can_nang | vừa vượt | 43 | 403 | vua | CANH_BAO | gate2 | 4 | 3 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T014 | thieu_can_nang | vừa vượt | 42 | 197 | lon | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T021 | thieu_can_nang | vừa vượt | 42 | 206 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T021 | thieu_can_nang | vừa vượt | 42 | 383 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T022 | thieu_can_nang | vừa vượt | 43 | 281 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T023 | thieu_can_nang | vừa vượt | 42 | 403 | vua | CANH_BAO | gate2 | 4 | 3 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T025 | thieu_can_nang | vừa vượt | 43 | 428 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T026 | thieu_can_nang | vừa vượt | 43 | 197 | lon | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T026 | thieu_can_nang | vừa vượt | 43 | 95 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T028 | thieu_can_nang | vừa vượt | 43 | 337 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T029 | thieu_can_nang | vừa vượt | 43 | 206 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T030 | thieu_can_nang | vừa vượt | 42 | 95 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T034 | thieu_can_nang | vừa vượt | 42 | 337 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T005 | thieu_can_nang | vượt xa | 43 | 428 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T007 | thieu_can_nang | vượt xa | 43 | 206 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T007 | thieu_can_nang | vượt xa | 43 | 383 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T011 | thieu_can_nang | vượt xa | 42 | 383 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T011 | thieu_can_nang | vượt xa | 42 | 403 | vua | CANH_BAO | gate2 | 4 | 3 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T012 | thieu_can_nang | vượt xa | 42 | 337 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T013 | thieu_can_nang | vượt xa | 42 | 428 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T016 | thieu_can_nang | vượt xa | 42 | 281 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T017 | thieu_can_nang | vượt xa | 43 | 403 | vua | CANH_BAO | gate2 | 4 | 3 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T018 | thieu_can_nang | vượt xa | 43 | 281 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T020 | thieu_can_nang | vượt xa | 43 | 197 | lon | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T024 | thieu_can_nang | vượt xa | 42 | 95 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T030 | thieu_can_nang | vượt xa | 42 | 197 | lon | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T032 | thieu_can_nang | vượt xa | 43 | 337 | nho | CANH_BAO | gate2 | 3 | 3 | 3 | chưa đủ 5 dòng lỗi: 3/3 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T032 | thieu_can_nang | vượt xa | 43 | 95 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T033 | thieu_can_nang | vượt xa | 42 | 206 | vua | CANH_BAO | gate2 | 4 | 4 | 4 | chưa đủ 5 dòng lỗi: 4/4 ô cân nặng trống = 100.0%, vượt 40% nhưng luật cần ít nhất 5 dòng |
| T001 | glucose_mmol | - | 42 | 206 | vua | LOT | none | 1343 | 200 | 1343 | lô dưới 10 bệnh nhân: 4 bệnh nhân có glucose, gate3 không so phân phối của lô nhỏ hơn 10 |
| T002 | glucose_mmol | - | 42 | 197 | lon | LOT | none | 1340 | 215 | 1340 | lô dưới 10 bệnh nhân: 4 bệnh nhân có glucose, gate3 không so phân phối của lô nhỏ hơn 10 |
| T003 | glucose_mmol | - | 42 | 403 | vua | LOT | none | 1037 | 141 | 1037 | lô dưới 10 bệnh nhân: 4 bệnh nhân có glucose, gate3 không so phân phối của lô nhỏ hơn 10 |
| T004 | glucose_mmol | - | 42 | 281 | vua | LOT | none | 1242 | 119 | 1242 | lô dưới 10 bệnh nhân: 4 bệnh nhân có glucose, gate3 không so phân phối của lô nhỏ hơn 10 |
| T005 | glucose_mmol | - | 42 | 383 | nho | LOT | none | 451 | 42 | 451 | lô dưới 10 bệnh nhân: 3 bệnh nhân có glucose, gate3 không so phân phối của lô nhỏ hơn 10 |
| T006 | glucose_mmol | - | 42 | 95 | vua | LOT | none | 209 | 7 | 209 | lô dưới 10 bệnh nhân: 4 bệnh nhân có glucose, gate3 không so phân phối của lô nhỏ hơn 10 |
| T007 | glucose_mmol | - | 42 | 183 | lon | LOT | none | 443 | 56 | 443 | lô dưới 10 bệnh nhân: 4 bệnh nhân có glucose, gate3 không so phân phối của lô nhỏ hơn 10 |
| T008 | glucose_mmol | - | 42 | 181 | lon | LOT | none | 1380 | 192 | 1380 | lô dưới 10 bệnh nhân: 5 bệnh nhân có glucose, gate3 không so phân phối của lô nhỏ hơn 10 |
| T009 | glucose_mmol | - | 42 | 428 | nho | LOT | none | 397 | 47 | 397 | lô dưới 10 bệnh nhân: 3 bệnh nhân có glucose, gate3 không so phân phối của lô nhỏ hơn 10 |
| T010 | glucose_mmol | - | 42 | 337 | nho | LOT | none | 281 | 18 | 281 | lô dưới 10 bệnh nhân: 3 bệnh nhân có glucose, gate3 không so phân phối của lô nhỏ hơn 10 |
| T001 | can_nang_pound_nguon | - | 42 | 403 | vua | LOT | none | 4 | 3 | 4 | lô dưới 10 bệnh nhân: 3 bệnh nhân có weight_kg, gate3 không so phân phối của lô nhỏ hơn 10 |
| T002 | can_nang_pound_nguon | - | 42 | 337 | nho | LOT | none | 3 | 3 | 3 | lô dưới 10 bệnh nhân: 3 bệnh nhân có weight_kg, gate3 không so phân phối của lô nhỏ hơn 10 |
| T003 | can_nang_pound_nguon | - | 42 | 183 | lon | LOT | none | 5 | 5 | 5 | lô dưới 10 bệnh nhân: 5 bệnh nhân có weight_kg, gate3 không so phân phối của lô nhỏ hơn 10 |
| T004 | can_nang_pound_nguon | - | 42 | 181 | lon | LOT | none | 5 | 5 | 5 | lô dưới 10 bệnh nhân: 5 bệnh nhân có weight_kg, gate3 không so phân phối của lô nhỏ hơn 10 |
| T005 | can_nang_pound_nguon | - | 42 | 206 | vua | LOT | none | 4 | 4 | 4 | lô dưới 10 bệnh nhân: 4 bệnh nhân có weight_kg, gate3 không so phân phối của lô nhỏ hơn 10 |
| T006 | can_nang_pound_nguon | - | 42 | 281 | vua | LOT | none | 4 | 4 | 4 | lô dưới 10 bệnh nhân: 4 bệnh nhân có weight_kg, gate3 không so phân phối của lô nhỏ hơn 10 |
| T007 | can_nang_pound_nguon | - | 42 | 428 | nho | LOT | none | 3 | 3 | 3 | lô dưới 10 bệnh nhân: 3 bệnh nhân có weight_kg, gate3 không so phân phối của lô nhỏ hơn 10 |
| T008 | can_nang_pound_nguon | - | 42 | 197 | lon | LOT | none | 4 | 4 | 4 | lô dưới 10 bệnh nhân: 4 bệnh nhân có weight_kg, gate3 không so phân phối của lô nhỏ hơn 10 |
| T009 | can_nang_pound_nguon | - | 42 | 383 | nho | LOT | none | 3 | 3 | 3 | lô dưới 10 bệnh nhân: 3 bệnh nhân có weight_kg, gate3 không so phân phối của lô nhỏ hơn 10 |
| T010 | can_nang_pound_nguon | - | 42 | 95 | vua | LOT | none | 4 | 4 | 4 | lô dưới 10 bệnh nhân: 4 bệnh nhân có weight_kg, gate3 không so phân phối của lô nhỏ hơn 10 |

## Cỡ lô đợt 3 và ngưỡng 10 bệnh nhân của gate3

| nhóm viện | số người đếm theo | số viện | min | p25 | trung vị | p75 | max | lô dưới 10 người | tỷ lệ |
|---|---|---|---|---|---|---|---|---|---|
| mọi viện | bệnh nhân | 187 | 3 | 3 | 4 | 4.5 | 1333 | 184 | 98.4% |
| mọi viện | có cân nặng | 187 | 1 | 3 | 4 | 4 | 1226 | 186 | 99.5% |
| mọi viện | có glucose | 187 | 1 | 3 | 4 | 4 | 1287 | 185 | 98.9% |
| nguồn challenge2012 | bệnh nhân | 1 | 1333 | 1,333 | 1,333 | 1,333 | 1333 | 0 | 0.0% |
| nguồn challenge2012 | có cân nặng | 1 | 1226 | 1,226 | 1,226 | 1,226 | 1226 | 0 | 0.0% |
| nguồn challenge2012 | có glucose | 1 | 1287 | 1,287 | 1,287 | 1,287 | 1287 | 0 | 0.0% |
| nguồn eicu_demo | bệnh nhân | 186 | 3 | 3 | 4 | 4 | 13 | 184 | 98.9% |
| nguồn eicu_demo | có cân nặng | 186 | 1 | 3 | 4 | 4 | 9 | 186 | 100.0% |
| nguồn eicu_demo | có glucose | 186 | 1 | 3 | 4 | 4 | 10 | 185 | 99.5% |
| các viện được tiêm ở nhóm chính | bệnh nhân | 10 | 3 | 3.25 | 4 | 4 | 5 | 10 | 100.0% |
| các viện được tiêm ở nhóm chính | có cân nặng | 10 | 3 | 3 | 4 | 4 | 5 | 10 | 100.0% |
| các viện được tiêm ở nhóm chính | có glucose | 10 | 3 | 3.25 | 4 | 4 | 5 | 10 | 100.0% |

gate3 (B1) chỉ so phân phối của lô có ít nhất 10 bệnh nhân CÓ biến đó. Lô dưới ngưỡng thì sai đơn vị không có cơ hội bị gate3 thấy, dù lệch bao nhiêu lần: đó là giới hạn của luật với cỡ lô này, không phải lỗi ngẫu nhiên.

![E1_phan_bo_dot3](E1_phan_bo_dot3.png)

## E1b: nhóm đủ điều kiện gate3 (tách riêng)

Tiêm vào đợt 3 của mọi viện có ít nhất 10 bệnh nhân có biến đó (nhiều nhất 10 viện mỗi lỗi, seed 42). Mỗi lần chạy một lượt. **Không gộp** vào recall, precision, FPR hay Contam của nhóm chính. Lý do và thời điểm quyết định: `experiments/e1/thiet_ke.md`.

| loại lỗi | viện đủ điều kiện | đã đo (n) | chặn | cảnh báo | lọt | recall (chặn) [KTC 95%] | recall (chặn + cảnh báo) [KTC 95%] |
|---|---|---|---|---|---|---|---|
| glucose_mmol | 2 | 2 | 2 | 0 | 0 | 2/2 = 100.0% [34.2%, 100.0%] | 2/2 = 100.0% [34.2%, 100.0%] |
| can_nang_pound_nguon | 1 | 1 | 0 | 1 | 0 | 0/1 = 0.0% [0.0%, 79.3%] | 1/1 = 100.0% [20.7%, 100.0%] |

**Cỡ mẫu nhỏ: glucose_mmol n = 2, can_nang_pound_nguon n = 1.** Đó là toàn bộ viện đủ điều kiện của bộ dữ liệu, không phải mẫu rút ra. Kết quả chỉ cho biết gate3 CÓ hoạt động ở các lô này hay không, không ước lượng được tỷ lệ phát hiện.

| lần chạy | loại lỗi | viện | bệnh nhân có biến | kết quả | cổng | chỉ đúng bảng AI-ready | dòng lọt AI-ready | nguyên nhân / nội dung |
|---|---|---|---|---|---|---|---|---|
| G001 | glucose_mmol | 146 | 10 | CHAN | gate3 | True | 0 | Lô hospital_146/2026-01-05_20-00-00: trung vị 'glucose' theo bệnh nhân = 10.2, toàn hệ thống = 120 (lệch 11.8 lần, 10 bệnh nhân) - nghi sai đơn vị đo / mã hóa khác |
| G002 | glucose_mmol | c2012 | 1287 | CHAN | gate3 | True | 0 | Lô hospital_c2012/2026-01-05_20-00-00: trung vị 'glucose' theo bệnh nhân = 6.6, toàn hệ thống = 111 (lệch 16.8 lần, 1287 bệnh nhân) - nghi sai đơn vị đo / mã hóa khác |
| G003 | can_nang_pound_nguon | c2012 | 1226 | CANH_BAO | gate2\|gate3 | True | 1333 | lệch < 3 lần: trung vị weight_kg của lô lệch 2.0 lần so với toàn hệ thống, gate3 chỉ chặn từ 3 lần |

## Sửa harness

### Code dùng cho từng phần

| Phần | Code | Ghi chú |
|---|---|---|
| Hiệu chỉnh (HC_day_du, HC_tang_dan_1..3), T001–T018 | `c0fc070` (phần `experiments/` giống hệt `ade3e98`) | thiết kế lỗi code cũ: 12 đơn vị C, chưa đơn vị nào chạy |
| T019 trở đi, C01–C04, E1b | `ea69c1e` | thiết kế lỗi code mới: 4 đơn vị C |

### Sửa ở `ea69c1e` (quyết định 2026-12-21 16:01, trước khi đơn vị C nào chạy)

Đổi thiết kế lỗi code, không sửa code hệ thống (chỉ `experiments/`). Lý do và quy tắc ở `experiments/e1/thiet_ke.md`, mục "Lỗi code: một lần mỗi tổ hợp".

- Mỗi (can_nang_pound, dao_nhan_ra_vien) x (chỉ code đổi, code đổi + 1 viện gửi lại) chạy 1 lần: C01–C04 thay cho C01–C12. Lỗi giả lập là tất định.
- "Code đã sửa" chỉ chạy khi bảng sai được ghi (lọt), ở đơn vị cuối của mỗi loại lỗi (kèm kiểm vòng đời vi phạm của cả loại), hoặc khi có viện gửi lại
  (viện được khôi phục raw ngay sau lần chạy lỗi). Mỗi đơn vị ghi lý do vào `E1_loi_code.csv`.
- Khi khởi động lại, harness đổi `thiet_ke.csv` (bản cũ: `thiet_ke_truoc_doi_loi_code.csv`), bỏ C05–C12 khỏi kế hoạch trong `tien_do.json`, ghi `doi_loi_code` vào
  `tham_so_thiet_ke.json`. Các lượt T và E1b không đổi.
- Báo cáo: thêm mục này (`sua_harness.md`) và dòng "các lần khởi động trước dùng code khác" ở đầu BAO_CAO.

### Các đơn vị đã xong không bị ảnh hưởng

Harness bỏ qua mọi đơn vị đã XONG khi chạy tiếp; phần đổi thiết kế chỉ thay các dòng lỗi code (chưa chạy) và kế hoạch của chúng. Thiết kế 170 lượt T giữ nguyên
từng dòng.

### Sự cố khi dừng để áp dụng

- 14:42: lần chạy đầu bị dừng theo yêu cầu, khi HC_day_du chưa xong (không có đơn vị nào XONG). 15:02 chạy lại từ hiệu chỉnh.
- 16:04:46: dừng bằng SIGINT ngay sau khi T016 XONG. Tín hiệu rơi vào lúc đang đọc S3, thành `RuntimeError: release unlocked lock` trong T017, nên harness
  coi là lỗi của lần thử 1 của T017, khôi phục các viện và chạy lần thử 2 (XONG). Lần thử 1 không để lại dòng kết quả nào. Đây là lỗi do cách dừng, không phải
  lỗi của hệ thống được đo.
- 16:10:47: dừng bằng SIGTERM ngay sau khi T018 XONG. Khởi động lại bằng đúng lệnh cũ `python -m experiments.chay --tn E1`.
- 17:00:17: dừng bằng SIGTERM ngay sau khi T034 XONG (người dùng tắt máy). Mọi đơn vị T đã xong; còn C01–C04 và E1b. Chạy tiếp bằng đúng lệnh cũ.
- 17:49:30: chạy tiếp sau khi máy khởi động lại (dịch vụ thực nghiệm bật lại bằng docker compose up, dữ liệu MinIO / PostgreSQL giữ nguyên), code `ea69c1e`, bắt đầu từ C01.
- 18:52: sửa một câu cũ trong báo cáo (`phan_tich.py`: "ba lần lặp lỗi code" không còn đúng) rồi chạy lại phân tích; không đổi số liệu.
