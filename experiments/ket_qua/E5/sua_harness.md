# Sửa harness (E5)

- Tệp sửa: `experiments/docker-compose.yml`
- Thay đổi: đổi image service `minio` từ `minio/minio:RELEASE.2024-06-13T22-53-53Z` sang `ghcr.io/coollabsio/minio:latest` (digest: `ghcr.io/coollabsio/minio@sha256:69b55a1c1c5dc285ce04db96689f5b2102317fc77a50680a1874ca6efd1c87f9`).
- Lý do: Docker Hub báo `pull access denied` với image cũ; image mới khớp với `docker-compose.yml` gốc của dự án.
