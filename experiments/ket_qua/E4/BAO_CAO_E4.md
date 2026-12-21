# Kết quả thực nghiệm E4

Máy: 12th Gen Intel(R) Core(TM) i5-12500H, 16 luồng, RAM 14.8 GB, Ubuntu 26.04 LTS (7.0.0-48-generic). Spark 4.2.0, Delta 4.4.1, Python 3.14.4. Metadata DB SQLite, governance-api trong tiến trình (TestClient). Code 2e119c1 (2e119c143e).

Phần bị loại vì THAT_BAI: 0.

Quyết định phân quyền đúng 100.00% của 792 tổ hợp.

## Phân quyền: ma trận đầy đủ so với oracle độc lập

18 tài khoản (5 vai trò) x 22 bảng x (đọc, ghi) = 792 tổ hợp.

| Phép kiểm | Đúng |
|---|---|
| Quyết định cho phép / từ chối | 792/792 = 100.0% [99.5%, 100.0%] |
| Tập cột phải ẩn (mọi lần đọc được phép) | 109/109 = 100.0% [96.6%, 100.0%] |
| Cột ẩn thật sự vắng mặt, cột khác còn đủ (đọc thật) | 31/31 = 100.0% [89.0%, 100.0%] |
| Đúng số dòng và nội dung kiểm toán | 792/792 = 100.0% [99.5%, 100.0%] |

Cho phép sai: 0; từ chối sai: 0.

### Theo vai trò

| vai_tro | tang | hanh_dong | so_to_hop | dung | duoc_phep |
|---|---|---|---|---|---|
| data_engineer | raw | read | 64 | 64 | 64 |
| data_engineer | raw | write | 64 | 64 | 64 |
| data_engineer | standardized | read | 12 | 12 | 12 |
| data_engineer | standardized | write | 12 | 12 | 12 |
| data_engineer | ai_ready | read | 12 | 12 | 12 |
| data_engineer | ai_ready | write | 12 | 12 | 12 |
| analyst | raw | read | 32 | 32 | 0 |
| analyst | raw | write | 32 | 32 | 0 |
| analyst | standardized | read | 6 | 6 | 6 |
| analyst | standardized | write | 6 | 6 | 0 |
| analyst | ai_ready | read | 6 | 6 | 6 |
| analyst | ai_ready | write | 6 | 6 | 0 |
| researcher | raw | read | 48 | 48 | 0 |
| researcher | raw | write | 48 | 48 | 0 |
| researcher | standardized | read | 9 | 9 | 0 |
| researcher | standardized | write | 9 | 9 | 0 |
| researcher | ai_ready | read | 9 | 9 | 9 |
| researcher | ai_ready | write | 9 | 9 | 0 |
| guest | raw | read | 80 | 80 | 0 |
| guest | raw | write | 80 | 80 | 0 |
| guest | standardized | read | 15 | 15 | 0 |
| guest | standardized | write | 15 | 15 | 0 |
| guest | ai_ready | read | 15 | 15 | 0 |
| guest | ai_ready | write | 15 | 15 | 0 |
| hospital_submitter | raw | read | 64 | 64 | 0 |
| hospital_submitter | raw | write | 64 | 64 | 16 |
| hospital_submitter | standardized | read | 12 | 12 | 0 |
| hospital_submitter | standardized | write | 12 | 12 | 0 |
| hospital_submitter | ai_ready | read | 12 | 12 | 0 |
| hospital_submitter | ai_ready | write | 12 | 12 | 0 |

### Mọi tổ hợp sai

Không có.

## Sổ kiểm toán gốc

| luc | toan_ven | so_dong | ly_do |
|---|---|---|---|
| trước khi can thiệp | True | 7030 | Chuỗi băm toàn vẹn |
| cuối thực nghiệm | True | 10090 | Chuỗi băm toàn vẹn |

## Sổ kiểm toán: can thiệp trên bản sao DB

| Kiểu can thiệp | Phát hiện | Chỉ đúng dòng |
|---|---|---|
| sửa 1 dòng | 5/5 = 100.0% [56.6%, 100.0%] | 5/5 = 100.0% [56.6%, 100.0%] |
| xóa 1 dòng giữa | 5/5 = 100.0% [56.6%, 100.0%] | 5/5 = 100.0% [56.6%, 100.0%] |
| chèn 1 dòng giả | 5/5 = 100.0% [56.6%, 100.0%] | 5/5 = 100.0% [56.6%, 100.0%] |
| đổi thứ tự 2 dòng | 5/5 = 100.0% [56.6%, 100.0%] | 5/5 = 100.0% [56.6%, 100.0%] |
| xóa N dòng cuối | 5/5 = 100.0% [56.6%, 100.0%] | 5/5 = 100.0% [56.6%, 100.0%] |
| xóa N dòng cuối và hạ sqlite_sequence | 0/5 = 0.0% [0.0%, 43.4%] | 0/5 = 0.0% [0.0%, 43.4%] |

Dòng đúng: dòng bị sửa; dòng ngay sau chỗ bị xóa (nơi chuỗi đứt); dòng giả; dòng đứng trước trong hai dòng bị đổi chỗ; id đầu tiên bị mất ở cuối sổ.

**Hạn chế:** kẻ ghi được vào DB xóa các dòng cuối rồi hạ sqlite_sequence cho khớp thì không bị phát hiện (5/5 lần). Phần còn lại của chuỗi băm vẫn hợp lệ, vì băm cuối không được neo ra ngoài DB. Chỉ phát hiện được nếu định kỳ lưu băm cuối ở nơi kẻ đó không ghi được.

![E4_so_can_thiep](E4_so_can_thiep.png)

## Độ trễ một lần hỏi quyền (gồm cả ghi sổ kiểm toán; đã bỏ các lần làm nóng)

| Cách gọi | Số lần | Trung bình (ms) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|---|---|
| gọi hàm thẳng | 1000 | 3.28 | 2.881 | 4.118 | 10.37 |
| API trong tiến trình | 1000 | 11.61 | 9.935 | 24.61 | 26.65 |
| API qua HTTP (127.0.0.1) | 1000 | 18.84 | 18.74 | 22.33 | 27.48 |

![E4_do_tre](E4_do_tre.png)


## Sửa harness

- `experiments/docker-compose.yml` (commit `1359143`): đổi image dịch vụ `minio` từ `minio/minio:RELEASE.2024-06-13T22-53-53Z` sang `ghcr.io/coollabsio/minio:latest` do Docker Hub trả lỗi `pull access denied for minio/minio, repository does not exist` và máy đã có sẵn `ghcr.io/coollabsio/minio:latest`.
