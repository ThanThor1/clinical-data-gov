# Kịch bản Thuyết trình: Phần IV – VI & Chuyển tiếp Demo

Tài liệu này là kịch bản nói (speaker notes) bám sát từng slide từ **Phần IV đến Phần VI** của `thuyet_trinh_de_tai_5.pdf` (Slide 14–17, kèm phần chuyển tiếp sang Demo UI và gợi ý cho Slide 18–21 nếu bạn phụ trách cả phần kết).

- **Thời lượng dự kiến:**
  - Thuyết trình Phần IV – VI (Slide 14–17): **~6–7 phút**
  - Demo trực tiếp trên UI (`KICH_BAN_DEMO_UI.md`): **~8–9 phút**
  - *(Nếu kiêm luôn Slide 18–21 Kết quả & Kết luận: thêm ~2–3 phút)*

---

## 1. Slide 14 — Phần IV: Giám sát thay đổi schema và phiên bản (~1,5–2 phút)

### Điểm cần chốt trên slide
- Luồng 4 bước với ví dụ **Bệnh viện 123**: Đợt 1–2 (Schema v1 làm chuẩn) → Đợt 3 (`admissionweight` đổi thành `weight`, bị chặn tại `gate1`) → Kỹ sư duyệt → Chạy lại (pipeline tự đổi tên khi đọc, lô qua cổng, vi phạm tự đóng).
- **3 loại phiên bản tạo ra dữ liệu:** Code pipeline (mã băm nội dung), Hợp đồng (mỗi lần sửa là 1 bản mới), Bảng dữ liệu (Delta Lake *time travel*).

### Lời thoại gợi ý
> *"Tiếp nối phần III về hợp đồng và ba cổng kiểm soát, em xin trình bày **Phần IV: Giám sát thay đổi schema và quản lý phiên bản**.*
>
> *Trong thực tế đa bệnh viện, cấu trúc file gửi lên không cố định. Quay lại ví dụ xuyên suốt của **Bệnh viện 123**: ở đợt 1 và đợt 2, dữ liệu đi qua hợp lệ nên hệ thống lưu cấu trúc đó làm chuẩn (`Schema v1`). Sang đợt 3, bệnh viện tự ý đổi tên cột `admissionweight` thành `weight`. Ngay tại `gate1`, hệ thống phát hiện cột bắt buộc bị biến mất nhưng có cột mới tương đồng về kiểu dữ liệu và phân phối giá trị, nên lập tức **chặn lô này** để bảo vệ tầng `AI-ready` và báo là nghi ngờ đổi tên cột.*
>
> *Thay vì bắt bệnh viện xuất và gửi lại toàn bộ file, kỹ sư dữ liệu chỉ cần vào giao diện xác nhận ánh xạ `weight → admissionweight` và ghi lý do vào nhật ký. Ở lần chạy lại, pipeline tự động đổi tên ngay lúc đọc file `raw`, lô đi qua cổng bình thường và vi phạm cũ tự động đóng.*
>
> *Bên cạnh cấu trúc, để đảm bảo khả năng tái lập mô hình AI, hệ thống quản lý đồng thời **3 loại phiên bản** gắn với mỗi bảng đầu ra: thứ nhất là **mã băm nội dung code pipeline** (để phát hiện sửa code ở Phần VI); thứ hai là **phiên bản hợp đồng** (khi sửa hợp đồng, pipeline tự biết để dựng lại bảng); và thứ ba là **phiên bản bảng dữ liệu trên Delta Lake**, cho phép time travel mở lại đúng trạng thái dữ liệu của bất kỳ lần chạy nào trước đó."*

---

## 2. Slide 15 — Phần V (1/2): Bảo vệ thông tin người bệnh (~1,5 phút)

### Điểm cần chốt trên slide
- **4 lớp bảo vệ** từ lúc tạo bảng `AI-ready` đến lúc có người đọc:
  1. **Giả danh mã bệnh nhân** bằng `HMAC-SHA256` (khóa bí mật do phía bệnh viện giữ; giải thích vì sao không dùng SHA-256 thường).
  2. **Tối thiểu hóa cột** (chỉ giữ cột khai báo trong hợp đồng; cột `sensitive` bị `gate3` chặn).
  3. **`k-anonymity` (`k = 5`)** trên tổ hợp tuổi + giới (tuổi > 89 gộp thành 90; nhóm hiếm hơn thì `gate3` cảnh báo).
  4. **Ẩn cột khi đọc** (áp dụng cho chuyên viên phân tích và nhà nghiên cứu).

### Lời thoại gợi ý
> *"Sang **Phần V**, mục tiêu đầu tiên là **bảo vệ thông tin người bệnh** theo mô hình phòng thủ 4 lớp từ khâu tạo bảng đến khâu truy vấn:*
>
> *Thứ nhất là **giả danh mã bệnh nhân bằng HMAC-SHA256**. Lý do nhóm không dùng SHA-256 thông thường là vì mã bệnh nhân ICU chỉ nằm trong vài trăm nghìn số nguyên — nếu dùng SHA-256 thường, kẻ tấn công có thể băm thử toàn bộ dãy số để dò ngược rất nhanh. Với HMAC, khóa bí mật nằm ở phía bệnh viện nên nền tảng và người làm AI không thể tính ngược ra mã gốc.*
>
> *Thứ hai là **tối thiểu hóa cột**: bảng `AI-ready` chỉ được phép chứa các cột đã khai báo trong hợp đồng; nếu vô tình lọt cột định danh nhạy cảm, `gate3` sẽ chặn cứng trước khi ghi.*
>
> *Thứ ba là **ẩn danh hóa `k-anonymity` với `k = 5`**: các bệnh nhân trên 89 tuổi đã được gộp thành `90`, và tại `gate3`, hệ thống kiểm tra mọi tổ hợp tuổi và giới tính; nếu có nhóm hiếm dưới 5 người, hệ thống phát cảnh báo nguy cơ tái định danh.*
>
> *Cuối cùng là **ẩn cột động khi đọc**: khi chuyên viên phân tích hoặc nhà nghiên cứu đọc dữ liệu, những cột được đánh dấu nhạy cảm sẽ tự động bị loại khỏi kết quả trả về."*

---

## 3. Slide 16 — Phần V (2/2): Kiểm soát truy cập và nhật ký kiểm toán (~1,5 phút)

### Điểm cần chốt trên slide
- **Ma trận RBAC 5 vai trò × 3 tầng + cột nhạy cảm** (mặc định từ chối — *Default-Deny*).
- Luồng: Đọc/ghi bảng → `governance-api` kiểm vai trò × tầng → Cho phép (kèm danh sách cột phải ẩn) hoặc Từ chối.
- **Nhật ký kiểm toán (Hash Chain):** mỗi dòng băm cả `prev_hash` + nội dung; sửa, xóa hay chèn 1 dòng là đứt chuỗi băm.

### Lời thoại gợi ý
> *"Lớp bảo vệ tiếp theo là **kiểm soát truy cập theo vai trò (RBAC)** và **nhật ký kiểm toán**.*
>
> *Hệ thống áp dụng nguyên tắc **mặc định từ chối**: mọi thao tác đọc hay ghi đều phải hỏi `governance-api` trước. Như trên bảng phân quyền: chỉ **Kỹ sư dữ liệu** có quyền đọc/ghi cả 3 tầng và thấy cột nhạy cảm; **Chuyên viên phân tích** đọc được `Standardized` và `AI-ready` nhưng bị ẩn cột nhạy cảm; **Nhà nghiên cứu** chỉ được đọc `AI-ready` đã ẩn danh; còn mỗi **Bệnh viện** chỉ được ghi vào đúng thư mục `raw` của riêng mình.*
>
> *Mọi hành động — dù được phép hay bị từ chối — đều được ghi vào **nhật ký kiểm toán** gồm: ai, lúc nào, làm gì, bảng nào và kết quả ra sao. Để chống việc chỉnh sửa sổ nhật ký sau sự cố, mỗi dòng đều gắn chuỗi băm HMAC-SHA256 nối tiếp vào mã băm của dòng liền trước. Nhờ đó, bất kỳ hành vi sửa, xóa hay chèn thêm một dòng giả đều làm đứt chuỗi băm và bị phát hiện ngay lập tức."*

---

## 4. Slide 17 — Phần VI: Phát hiện vi phạm do thay đổi pipeline và schema (~1,5–2 phút)

### Điểm cần chốt trên slide
- Bài toán: Hợp đồng chỉ kiểm từng cột/khoảng giá trị tĩnh, nhưng **lỗi trong code pipeline** vẫn có thể tạo dữ liệu *"đúng hợp đồng nhưng sai ngữ nghĩa"* (ví dụ đổi cân nặng từ kg sang pound: `70 → 154`, vẫn nằm trong khoảng hợp lệ `[20, 400]` nhưng trung bình lệch `+120%`).
- **Ma trận 2×2 (Đầu vào × Code):**
  - Đầu vào giống + Code giữ nguyên → Không cần kiểm.
  - Đầu vào giống + Code đổi → Lệch chắc chắn do code → **Chặn**.
  - Đầu vào khác + Code giữ nguyên → Dữ liệu mới (3 cổng đã kiểm).
  - Đầu vào khác + Code đổi → Tách riêng các bệnh viện có đầu vào không đổi để so → Lệch thì **Chặn**.
- **4 bước sau khi phát hiện:** 1. Phát hiện (3 cổng / so lệch đầu ra) → 2. Ghi sổ sự cố → 3. Tra Lineage (tìm bảng `AI-ready` bị ảnh hưởng) → 4. Đóng sự cố (kỹ sư duyệt hoặc tự đóng khi qua cổng).

### Lời thoại gợi ý
> *"Cuối cùng là **Phần VI: Phát hiện vi phạm do thay đổi pipeline và schema**.*
>
> *Ba cổng kiểm soát ở Phần III rất hiệu quả với lỗi dữ liệu thô, nhưng có một lỗ hổng lớn: nếu **code pipeline bị sửa nhầm**, ví dụ vô tình nhân cân nặng từ kg sang pound (`70 → 154`), thì giá trị `154` vẫn hợp lệ theo hợp đồng, nhưng đặc trưng AI bị sai lệch hoàn toàn.*
>
> *Để bắt lỗi này, trước khi ghi bảng xuống Delta Lake, hệ thống đối chiếu phiên bản `code_version` và dấu vân tay đầu vào theo **ma trận 2×2**. Nguyên tắc cốt lõi là **giữ nguyên đầu vào để so**: nếu đầu vào không đổi mà chỉ code đổi, mọi sự sai lệch đầu ra chắc chắn là do code và hệ thống sẽ **chặn ghi** ngay lập tức. Trường hợp vừa có dữ liệu mới vừa đổi code, hệ thống tự tách riêng phần dữ liệu của các bệnh viện không đổi để thực hiện phép so tương tự.*
>
> *Sau khi phát hiện bất kỳ vi phạm nào — từ 3 cổng hay từ bộ so lệch đầu ra — hệ thống đều chạy theo **quy trình 4 bước**: ghi vào sổ sự cố, tra ngược cây **Lineage** để chỉ rõ bảng `AI-ready` nào ở hạ nguồn bị ảnh hưởng, và chỉ đóng sự cố (`RESOLVED`) khi kỹ sư đã xử lý hợp lệ hoặc lô dữ liệu mới vượt qua được cổng kiểm soát."*

---

## 5. Chuyển tiếp sang Demo trực tiếp (~15 giây)

> *"Vừa rồi là toàn bộ cơ chế từ Phần IV đến Phần VI trên lý thuyết. Để thầy cô và các bạn thấy hệ thống vận hành thực tế như thế nào, em xin phép chuyển sang phần **Demo trực tiếp trên Dashboard** — thực hiện lại đúng kịch bản của **Bệnh viện 123**, kiểm tra phân quyền **Nhà nghiên cứu**, và xác minh **toàn vẹn sổ audit cũng như checksum nguồn gốc**."*

*(Mở trình duyệt đã chuẩn bị sẵn và thực hiện theo [KICH_BAN_DEMO_UI.md](file:///home/duongdz/Downloads/clinical-data-gov/docs/bao_cao/KICH_BAN_DEMO_UI.md).)*

---

## 6. Phụ lục: Nếu bạn kiêm luôn phần Kết quả & Kết luận (Slide 18–21)

Nếu nhóm phân công bạn chốt luôn 4 slide cuối sau khi demo xong, có thể dùng khung ngắn gọn sau (~2 phút):

- **Slide 18 (Kết quả theo 6 mục tiêu):** Hệ thống đạt đầy đủ 6 mục tiêu: ghi danh `753` bảng từ `187` nguồn; truy ngược `2.238` lô gốc và `2.241` checksum khớp; chặn `6/6` loại lỗi dữ liệu (`0` dòng lỗi lên `AI-ready`); bắt `3/3` lỗi schema mà không viện nào phải gửi lại; đúng `24/24` ca phân quyền & phát hiện `4/4` kiểu sửa nhật ký; bắt `2/2` lỗi code pipeline (trong khi hợp đồng đơn thuần chỉ bắt `0/2`).
- **Slide 19 (So sánh có và không có quản trị):** Không có quản trị thì `5/6` loại lỗi lọt thẳng vào `AI-ready` và `6.024` dòng bị sai do lỗi pound; có quản trị thì chặn đúng lô lỗi và giữ `0` dòng lỗi ở tầng `AI-ready`. Trên dữ liệu thật, `2.238/2.244` lô qua cổng, `6` lô bị chặn đều là lỗi thật, không chặn oan.
- **Slide 20 (Hạn chế & Hướng phát triển):** Hiện mới hỗ trợ thực nghiệm không đồng nhất từ 2 nguồn (eICU & Challenge 2012) và phát hiện lệch code theo ngưỡng cố định; hướng tới tích hợp chuẩn `HL7 FHIR` / `OMOP CDM`, kiểm định thống kê tự động, duyệt code/hợp đồng ngay trên dashboard và phân quyền xuống tận tầng lưu trữ.
- **Slide 21 (Kết luận):** Quản trị dữ liệu không đứng ngoài mà được **tích hợp trực tiếp vào luồng xử lý**, đảm bảo đủ 3 trụ cột: truy xuất nguồn gốc (`I·II`), kiểm soát chất lượng (`III·IV·VI`), và kiểm soát + ghi vết truy cập (`V`).

---

## 7. Câu hỏi phản biện thường gặp cho Phần IV – VI

1. **Hỏi: Nếu bệnh viện xóa hẳn một cột bắt buộc (không phải đổi tên) thì kỹ sư có duyệt cho qua như đổi tên được không?**
   - **Đáp:** Không. Duyệt đổi tên (`approve_rename`) chỉ áp dụng khi dữ liệu vẫn còn và chỉ khác tên cột. Nếu mất cột bắt buộc (`BREAKING`), hệ thống từ chối cả việc "chấp nhận rủi ro"; bệnh viện bắt buộc phải gửi lại lô đủ cột hoặc kỹ sư phải cập nhật hợp đồng.
2. **Hỏi: Sửa hợp đồng (YAML) có bị bộ phát hiện lệch code ở Phần VI chặn nhầm không?**
   - **Đáp:** Không. Hệ thống tách riêng mã băm của hợp đồng (`config_version`) khỏi mã băm code (`code_version`). Khi chỉ hợp đồng thay đổi, hệ thống hiểu là thay đổi nghiệp vụ có chủ đích nên chỉ ghi cảnh báo (`WARNING`) và dựng lại bảng theo luật mới.
3. **Hỏi: Sổ Audit dùng Hash Chain phát hiện được những kiểu gian lận nào?**
   - **Đáp:** Phát hiện cả 4 kiểu: sửa nội dung 1 dòng (`row_hash` không khớp), xóa 1 dòng ở giữa (`prev_hash` đứt gãy), chèn dòng giả (không có khóa bí mật `AUDIT_LOG_SECRET`), và xóa các dòng ở cuối sổ (kiểm tra khoảng trống với `id` lớn nhất đã cấp trong `sqlite_sequence`).
