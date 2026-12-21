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

<!-- Bước C điền: mô tả từng thực nghiệm, thứ tự, dịch vụ, thời gian ước tính, đầu ra -->
