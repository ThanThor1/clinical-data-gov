# Thực nghiệm của báo cáo (D, E1–E6)

Harness chạy trên máy thật, nối tới MinIO và PostgreSQL RIÊNG (cổng 9100, 55432), không đụng dữ liệu demo (`s3://lakehouse`,
`metadata.db`, `data/02_staging`).

## Chuẩn bị (một lần)
```bash
git fetch --tags && git switch thuc-nghiem
pip install -r requirements.txt -r experiments/requirements.txt
docker compose -f experiments/docker-compose.yml up -d --wait
python -m experiments.kiem_tra
```

## Chạy
```bash
python -m experiments.chay --tn E1              # bị ngắt thì chạy lại đúng lệnh này: chạy tiếp phần còn thiếu
python -m experiments.chay --tn E1 --tien-do    # xem tiến độ (cửa sổ khác)
python -m experiments.phan_tich --tn E1         # bảng, hình, BAO_CAO_E1.md
python -m experiments.luu --tn E1               # commit + push experiments/ket_qua/E1
```
Thêm `--thu-nhanh` để chạy thử 3 viện (ghi vào `ket_qua/_thu_nhanh/`). Không chạy hai thực nghiệm cùng lúc trên một máy.

## Các thực nghiệm

Chạy theo thứ tự trong bảng. E2 đọc kết quả của E1 nên phải chạy sau E1; các thực nghiệm khác độc lập với nhau.

| TN | Đo gì | Metadata DB | Thử nhanh (đo được) | Đầy đủ (ước tính) |
|---|---|---|---|---|
| D | Mô tả dữ liệu theo nguồn: quy mô, ô trống, nhãn, lô bị chặn tự nhiên, số dòng AI-ready | SQLite | 1,5 phút | ~10 phút |
| E1 | Phát hiện và chặn lô lỗi: hiệu chỉnh, tiêm lỗi dữ liệu (34 lần T…), lỗi code (4 đơn vị C…, mỗi tổ hợp một lần), nhóm đủ điều kiện gate3 (E1b, G…) | SQLite | 7 phút | ~3,5–4 giờ |
| E2 | So với không quản trị, Great Expectations, bỏ gate3, bỏ bộ so lệch, trên đúng các lượt của E1 | SQLite | 3 phút | ~45 phút |
| E3 | Lineage so với đồ thị chuẩn (`e34/lineage_chuan.csv`), provenance khi ghi ngoài pipeline / sửa raw, đối chiếu catalog | SQLite | 5 phút | ~45–60 phút |
| E4 | Phân quyền (ma trận đầy đủ so với oracle), sổ kiểm toán khi bị can thiệp, độ trễ hỏi quyền | SQLite | 1 phút | ~10 phút |
| E5 | Chi phí quản trị theo bước và theo lời gọi API: 3 lần đầy đủ + 3 lần tăng dần (1 viện gửi lại đợt 3) | PostgreSQL + API qua HTTP | 2 phút | ~35 phút |
| E6 | Strong scaling: dữ liệu gốc 187 viện, Spark `local[1]`, `local[2]`, `local[4]`, `local[6]`, 2 lần mỗi mức, ghi đỉnh RAM | PostgreSQL + API qua HTTP | 4 phút | ~1–1,5 giờ |

Tổng chạy đầy đủ khoảng 7–8 giờ, phần lớn là E1.

**Dịch vụ.** Mọi thực nghiệm dùng MinIO riêng (cổng 9100, bucket `cdg-thuc-nghiem`), kể cả D–E4. E5, E6 dùng thêm PostgreSQL riêng
(cổng 55432): mỗi môi trường một database `cdg_tn_<tên>`, governance-api chạy thành tiến trình riêng, pipeline gọi qua HTTP. Không cần
dừng các dịch vụ khác đang chạy trên máy, nhưng chúng chia CPU / RAM với Spark nên làm thời gian đo của E5, E6 kém ổn định hơn.
Cần ít nhất 20 GB đĩa trống (`TN_E6_DIA_TOI_THIEU_GB` đổi ngưỡng của E6).

**Cách ước tính.** Trên máy 6 nhân / 12 luồng, 14 GB RAM, đo trực tiếp với 187 viện (`local[*]`): một lần chạy pipeline đầy đủ 311 s, một lần chạy
tăng dần (1 viện) 178 s, dựng raw lần đầu 78 s. Thử nhanh (3 viện) nhanh hơn khoảng 6 lần. E1 tự ước tính sau phần hiệu chỉnh, ghi vào
`nhat_ky.md`, và tự giảm số viện nếu vượt 6 giờ. Riêng E6 khó đoán nhất: `local[6]` gần với 311 s, `local[1]` có thể tới 10–15 phút
mỗi lần. Trong lúc chạy, `--tien-do` cho ước tính còn lại theo thời gian thật.

**E6: mức tùy chọn.** Mặc định chỉ đo `core1,core2,core4,core6` (mức vượt số luồng của máy bị bỏ, có ghi nhật ký). Các mức nhân bản
dữ liệu (`x5`, `v372`, …) và chạy tăng dần (`td1`, `td10`, …) vẫn còn nhưng phải gọi rõ bằng `--muc`; chạy tăng dần đã đo ở E5.
Nhân bản làm lô lớn lên nên gate3 có thể chặn bảng AI-ready: báo cáo ghi rõ bảng nào bị chặn và coi thời gian đó là cận dưới.

## Đầu ra

Mỗi thực nghiệm ghi vào `experiments/ket_qua/<TN>/` (thử nhanh: `ket_qua/_thu_nhanh/<TN>/`):

- `<TN>_*.csv`: số liệu thô, một dòng mỗi lần đo; `tien_do.json`: phần nào đã XONG / THAT_BAI (chạy lại cùng lệnh thì bỏ qua phần đã xong).
- `nhat_ky.md`: các quyết định trong lúc chạy (lỗi, khôi phục, bỏ qua mức); `chay.log`: toàn bộ chữ in của pipeline.
- `moi_truong.json`: máy, phiên bản Spark / Delta / Python, mã nguồn (commit).
- Sau `phan_tich`: `BAO_CAO_<TN>.md` (bảng + giải thích cách đọc), hình `.png`, `ket_qua_chinh.json` (các số chính để đưa vào báo cáo).

Thư mục làm việc của từng môi trường (staging, lineage, khóa, metadata SQLite) nằm ở `experiments/_lam_viec/`, không commit.
