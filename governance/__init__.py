"""
Package governance
Phụ trách bởi: Người 2 (Governance lead)

Các module:
- contracts        : đọc hợp đồng dữ liệu YAML trong thư mục contracts/
- schema_registry  : lưu lịch sử schema, phát hiện đổi tên / xóa / đổi kiểu cột
- lineage          : ghi và tra cứu đường đi dữ liệu (raw -> standardized -> ai_ready)
- violation_engine : ghi vi phạm, tìm bảng AI-ready bị ảnh hưởng, ghi audit
- gates            : cổng kiểm tra lô raw: gate1 (cấu trúc: schema + hợp đồng) và gate2 (giá trị: khung Kahn)
- privacy          : giả danh hóa HMAC-SHA256, luật quyền riêng tư cho tầng AI-ready
- provenance       : lần chạy, lô dữ liệu, phiên bản bảng đầu ra (ai tạo, từ file nào, checksum)
- pipeline_drift   : phát hiện code pipeline đổi làm đầu ra lệch
- sources          : sổ đăng ký nguồn, ánh xạ về schema chuẩn, cảnh báo nguồn định nghĩa khác
- readiness        : gate3 - cổng duy nhất của tầng AI-ready: quyền riêng tư + mức bộ dữ liệu (học máy) + datasheet

Hàm dùng chung cho cả nhóm (tài liệu phân công mục 4):
    from governance.gates import check_gate
    from governance.lineage import record_lineage
"""
