# Kết quả thực nghiệm E6

Máy: 11th Gen Intel(R) Core(TM) i5-11400H @ 2.70GHz, 12 luồng, RAM 22.7 GB, Ubuntu 26.04.1 LTS (7.0.0-48-generic). Spark 4.2.0, Delta 4.4.1, Python 3.14.4. Metadata DB PostgreSQL, governance-api tiến trình riêng, gọi qua HTTP (127.0.0.1). Code d60beb1 (d60beb1bd6).

Phần bị loại vì THAT_BAI: 0.

Mỗi số đo chỉ có 2–3 lần chạy: báo từng số, trung bình và min–max, **không** tính khoảng tin cậy hay kiểm định thống kê. core*, x*, v*: mỗi lần một tiến trình, JVM **lạnh** (gồm cả thời gian JIT, như nhau ở mọi mức); td*: JVM đã nóng. Thời gian khởi động Spark, dựng raw, đăng ký raw không tính. MinIO, PostgreSQL, governance-api chạy chung máy với Spark.

## Strong scaling theo số luồng (dữ liệu gốc: 187 viện, 2,558,219 dòng raw, 130.77 MB)

| Luồng | Từng lần (s) | TB (s) | Min–max (s) | T_proc TB (s) | T_gov TB (s) | Speedup | Hiệu suất |
|---|---|---|---|---|---|---|---|
| 1 | 279.4 / 286.0 | 282.7 | 279.4–286.0 | 243 | 39.7 | 1 | 1 |
| 2 | 209.3 / 192.8 | 201.1 | 192.8–209.3 | 161.7 | 39.4 | 1.41 | 0.7 |
| 4 | 161.1 / 159.1 | 160.1 | 159.1–161.1 | 123.4 | 36.7 | 1.77 | 0.44 |
| 6 | 153.3 / 157.2 | 155.2 | 153.3–157.2 | 117.8 | 37.4 | 1.82 | 0.3 |

![E6_speedup](E6_speedup.png)

Speedup = TB(1 luồng) / TB(n luồng); hiệu suất = speedup / n. T_gov là thời gian nằm trong lời gọi governance-api (tuần tự, không song song theo số luồng Spark), nên phần này giới hạn speedup theo định luật Amdahl.

`local[n]` chỉ giới hạn luồng tác vụ của Spark; Python, governance-api, MinIO, PostgreSQL vẫn dùng mọi luồng của máy (6 nhân vật lý, 12 luồng). Số phân vùng shuffle cố định là 8 ở mọi mức.

RAM đỉnh theo số luồng (RSS, lấy mẫu 0,5 s, lớn nhất qua các lần; không gồm MinIO / PostgreSQL trong Docker; cộng RSS đếm trùng trang nhớ dùng chung):

| Mức | Đỉnh của tổng (MB) | Python | JVM Spark | governance-api | Khác (worker PySpark) |
|---|---|---|---|---|---|
| local[1] | 4123 | 490 | 3242 | 292 | 146 |
| local[2] | 4328 | 484 | 3364 | 292 | 238 |
| local[4] | 4304 | 486 | 3334 | 298 | 238 |
| local[6] | 4202 | 482 | 3235 | 292 | 238 |
