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
