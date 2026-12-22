#!/bin/sh
# Khởi tạo MinIO một lần (dịch vụ minio-init của docker-compose, chạy bằng ảnh minio có sẵn lệnh mc):
#   - tạo bucket lakehouse;
#   - tạo tài khoản kho cho các bệnh viện (HOSPITAL_S3_ACCESS_KEY / HOSPITAL_S3_SECRET_KEY) CHỈ được ghi tệp dưới
#     tiền tố raw/ và landing/ (vùng landing: tệp gốc của nguồn khác định dạng; không đọc, không xóa, không động vào standardized / ai_ready). Quyền "viện nào ghi thư mục viện
#     nấy" do governance-api kiểm (token benh_vien_<mã>) và ghi audit mỗi lần gửi.
set -eu

: "${MINIO_ENDPOINT:=http://minio:9000}"
: "${LAKE_BUCKET:=lakehouse}"

mc alias set kho "$MINIO_ENDPOINT" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
mc mb --ignore-existing "kho/$LAKE_BUCKET"

cat > /tmp/chi_ghi_raw.json <<CHINH_SACH
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:GetBucketLocation", "s3:ListBucket"],
     "Resource": ["arn:aws:s3:::${LAKE_BUCKET}"]},
    {"Effect": "Allow", "Action": ["s3:PutObject"],
     "Resource": ["arn:aws:s3:::${LAKE_BUCKET}/raw/*", "arn:aws:s3:::${LAKE_BUCKET}/landing/*"]}
  ]
}
CHINH_SACH

mc admin policy create kho chi-ghi-raw /tmp/chi_ghi_raw.json >/dev/null
mc admin user add kho "$HOSPITAL_S3_ACCESS_KEY" "$HOSPITAL_S3_SECRET_KEY" >/dev/null
mc admin policy attach kho chi-ghi-raw --user "$HOSPITAL_S3_ACCESS_KEY" >/dev/null 2>&1 || true
echo "MinIO: bucket $LAKE_BUCKET; tài khoản bệnh viện '$HOSPITAL_S3_ACCESS_KEY' chỉ ghi được $LAKE_BUCKET/raw/ và $LAKE_BUCKET/landing/"
