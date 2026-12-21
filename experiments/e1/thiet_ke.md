# E1: thiết kế

Câu hỏi: khi một viện gửi lô lỗi, hoặc code pipeline sai, hệ thống có chặn trước khi dữ liệu lên AI-ready không, và có báo oan lô sạch không.

## Trình tự

1. **Hiệu chỉnh.** Một lần chạy sạch, đầy đủ, trên DB trống = THAM CHIẾU (`HC_day_du`); rồi 3 lần chạy tăng dần, mỗi lần một viện cỡ trung vị gửi lại đợt 3
   hợp lệ (đảo thứ tự dòng: khác checksum, cùng nội dung). Chạy tiếp không làm lại phần này.
2. **Lỗi tự nhiên.** Mọi lô bị chặn, bỏ qua hoặc cảnh báo ở lần tham chiếu lưu vào `lo_loi_tu_nhien.csv`. Các lô này không bị tiêm và không là mẫu âm.
3. **Thiết kế** `thiet_ke.csv`, tất định với seed 42. Ước tính quá 6 giờ thì tự giảm từ 10 xuống 6 viện và ghi `nhat_ky.md`.
4. **Các lần chạy tiêm** `T001`...: mỗi lần 5 lượt ở 5 viện khác nhau. Trước mỗi loạt, loạt cũ được khôi phục bằng `inject_errors.sua_lai()`.
5. **Lỗi code** `C01`...`C04`: mỗi (lỗi x điều kiện) chạy một lần với code lỗi; chạy "code đã sửa" theo quy tắc ở mục "Lỗi code" bên dưới.

## Các lượt (10 viện, 170 + 4)

| nhóm | loại | cách gây | số lượt |
|---|---|---|---|
| cấu trúc | `doi_ten`, `doi_kieu`, `xoa_cot` | `inject_errors.lam_hong` | 3 x 10 viện = 30 |
| giá trị | `nhip_tim_500`, `thieu_can_nang` | 3 cường độ | 2 x 3 x 10 viện x 2 seed = 120 |
| sai đơn vị | `glucose_mmol`, `can_nang_pound_nguon` | mg/dL -> mmol/L; kg -> pound ở nguồn | 2 x 10 viện = 20 |
| code | `can_nang_pound`, `dao_nhan_ra_vien` | 2 điều kiện x 1 lần | 4 |

Lỗi luôn đặt ở đợt 3. Hai điều kiện của lỗi code: chỉ code đổi; code đổi cùng lúc một viện gửi lại đợt 3 hợp lệ nhưng khác checksum. Để "chỉ code đổi" đúng nghĩa,
trước lượt lỗi code có một lần chạy sạch làm nền (`C..n`) nếu đầu ra đang có không dựng từ raw gốc bằng code đúng.

## E1b: nhóm đủ điều kiện gate3 (tách riêng)

**Quyết định của tác giả, chốt ngày 2026-12-21, TRƯỚC khi có số thật.** Lúc chốt mới có: kiểm thử, một phần lần thử nhanh E1 trên 3 viện (hiệu chỉnh, T001, T002) để
gỡ lỗi harness, và mô phỏng pandas. Trong hai lượt sai đơn vị của lần thử nhanh, glucose ở viện 146 bị gate3 chặn và cân nặng pound ở viện 157 lọt. Chưa có lần chạy
nào trên đủ 187 viện.

- **Lý do.** gate3 (B1) chỉ so phân phối của lô có ít nhất `MIN_BN_LO` = 10 bệnh nhân CÓ biến đó (`governance/readiness.py`). Đợt 3 của viện eICU có trung vị 4 bệnh nhân,
  nên 20 lượt sai đơn vị của nhóm chính gần như không cái nào được gate3 xét. Nhóm chính cho biết hệ thống làm được gì ở cỡ lô thật, nhưng không trả lời được: khi đủ
  điều kiện thì gate3 có bắt không.
- **Nhóm chính giữ nguyên 170 lượt**, báo cáo đầy đủ kể cả recall thấp. E1b không gộp vào recall, precision, FPR hay Contam chung.
- **Cách chọn.** `glucose_mmol` và `can_nang_pound_nguon`, tiêm vào đợt 3 của các viện (mọi nguồn) có ít nhất 10 bệnh nhân có biến đó và lô được nhận ở lần tham chiếu. Tất định,
  seed 42, nhiều nhất 10 viện mỗi lỗi; không đủ 10 thì lấy hết và ghi rõ n. Lô chỉ có cảnh báo tự nhiên vẫn lấy (khác nhóm chính), vì số viện quá ít; vi phạm có sẵn vẫn bị trừ ra.
- **Đếm trước trên dữ liệu gốc (chưa chạy pipeline).** 184/187 lô đợt 3 có dưới 10 bệnh nhân. Đủ điều kiện: glucose 2 viện (146 có 10 người, c2012 có 1.287); cân nặng 1 viện
  (c2012 có 1.226; viện 146 chỉ có 9). Vậy n nhiều nhất là 2 và 1: E1b chỉ cho biết gate3 có hoạt động hay không, KHÔNG ước lượng được tỷ lệ.
- **c2012 khác viện eICU.** Một mình nguồn này chiếm hơn nửa số bệnh nhân, nên tiêm vào nó làm chính trung vị toàn hệ thống dịch theo, độ lệch đo được nhỏ hơn hệ số tiêm.
- **Dự đoán theo luật** (lệch từ 3 lần thì chặn, từ 2 lần thì cảnh báo): glucose lệch khoảng 18 lần, pound khoảng 2,2 lần, nên pound cùng lắm chỉ bị cảnh báo dù lô đủ lớn.
- **Cách chạy.** Mỗi lần chạy một lượt (`G001`...), sau mọi lượt chính, nên không đổi gì ở nhóm chính. Tệp: `phan_bo_dot3.csv`, `thiet_ke_e1b.csv`, `tham_so_e1b.json`, `E1b_*.csv`.

## Lỗi code: một lần mỗi tổ hợp (đổi thiết kế)

**Quyết định của tác giả, ghi lúc 2026-12-21 16:01, TRƯỚC khi đơn vị C nào chạy.** Lúc này lần chạy thật E1 đã xong hiệu chỉnh và T001–T014; chưa có kết quả lỗi code
nào trên 187 viện. Thiết kế lập lúc 15:17 có 12 đơn vị C (2 lỗi x 2 điều kiện x 3 lần lặp), giữ ở `thiet_ke_truoc_doi_loi_code.csv`. Harness đổi sang thiết kế mới khi
khởi động lại, chỉ khi chưa đơn vị C nào bắt đầu (`chay.doi_loi_code`); đã có thì giữ thiết kế cũ.

- **Thiết kế mới: 4 đơn vị.** `C01` can_nang_pound / chỉ code đổi; `C02` can_nang_pound / code đổi + 1 viện gửi lại đợt 3 hợp lệ khác checksum; `C03`, `C04` tương tự cho
  dao_nhan_ra_vien. Viện gửi lại chọn như cũ (viện thứ 2 và thứ 4 của danh sách viện), seed 42.
- **Lý do.** Lỗi giả lập (`inject_errors.LOI_PIPELINE`) là tất định: chạy lại cùng code trên cùng dữ liệu cho cùng kết quả, nên 3 lần lặp không thêm thông tin, chỉ thêm số
  lần dựng lại toàn bộ (mỗi lần code đổi là dựng lại cả 187 viện, khoảng 5 phút).
- **Khi nào chạy "code đã sửa".** Sau mỗi lần chạy lỗi, xem bảng bị sửa code có được GHI phiên bản mới không (provenance: phiên bản mới nhất do chính lần chạy đó ghi):
  - được ghi (lọt) -> chạy code đã sửa ngay, để đơn vị sau bắt đầu từ trạng thái sạch;
  - là đơn vị cuối của loại lỗi đó -> luôn chạy code đã sửa, rồi ghi trạng thái MỌI vi phạm do loại lỗi đó gây ra ở các đơn vị C của nó (kiểm vòng đời: vi phạm của đơn vị
    trước có thể SUPERSEDED vì lần lỗi sau ghi lại đúng lỗi đó; còn OPEN là chưa đóng);
  - có viện gửi lại -> viện đó được khôi phục raw ngay sau lần chạy lỗi, và chạy code đã sửa để đầu ra khớp raw gốc trước đơn vị kế tiếp;
  - còn lại (bị chặn, không phải đơn vị cuối, không gửi lại) -> không chạy: bảng sai không được ghi nên đầu ra vẫn là phiên bản cũ đúng, trạng thái vẫn sạch.
  Mỗi đơn vị ghi vào `E1_loi_code.csv`: bảng sai có được ghi không, có chạy code đã sửa không và vì sao, và (đơn vị cuối) trạng thái vi phạm của cả loại.
- **Hệ quả cho số liệu.** Số lượt lỗi code trong recall giảm từ 12 xuống 4 (mỗi tổ hợp một lượt; trước đó 3 lượt cũng không độc lập). FPR theo (lần chạy x lô) có ít lần
  chạy hơn ở mẫu số; FPR theo lô (số để kết luận) không đổi cách tính. Ước tính phần lỗi code: từ khoảng 2,6 giờ xuống tối đa khoảng 45 phút.

## Cường độ và vì sao

Luật thật của gate2 (ngưỡng đọc từ hợp đồng lúc chạy, lưu ở `tham_so_thiet_ke.json`):

- Giá trị ngoài khoảng: chặn khi **> 1% số dòng VÀ >= 5 dòng lỗi**; có lỗi nhưng chưa tới thì cảnh báo.
- Ô trống của cân nặng: chặn khi **> 40% (`max_null_pct`) VÀ >= 5 ô trống**; vượt 40% mà chưa đủ 5 ô thì cảnh báo; không vượt 40% thì không ghi gì.

| cường độ | `nhip_tim_500` (lô n dòng) | `thieu_can_nang` (tính trên TỔNG ô trống, gồm ô trống sẵn có) |
|---|---|---|
| `duoi` | 0,5% số dòng, ít nhất 1 | 35% (7/8 ngưỡng) |
| `vua` | ít nhất để > 1% và đủ 5 dòng | ít nhất để > 40% và đủ 5 ô |
| `xa` | 5%, ít nhất gấp đôi mức `vua` | 80%, ít nhất hơn mức `vua` 1 ô |

Cân nặng thật đã trống 12-30% tùy đợt, nên số ô phải xóa thêm = đích trừ số ô trống sẵn có. Mức `duoi` đúng luật thì KHÔNG bị chặn: đó không phải lỗi của hệ thống nhưng
vẫn là lượt dương; phân tích báo recall cả hai cách, kể và không kể `duoi`.

**Dữ liệu thật giới hạn mức đạt được.** Viện eICU demo chỉ có 10-40 bệnh nhân, đợt 3 của bảng patient có khi 3-4 dòng:

- Lô patient dưới 5 dòng không bao giờ đủ 5 ô trống, dù xóa hết. `vua` và `xa` khi đó xóa cùng số ô.
- Luôn tiêm ít nhất 1 ô, nên lô 4 dòng đã trống sẵn 1 ô mà tiêm `duoi` thì thành 2/4 = 50%, vượt 40% (nhưng chưa đủ 5 ô). Số đạt được thật ghi ở cột `mo_ta`, và
  phân tích giải thích từng ca theo số đó, không theo nhãn cường độ.
- gate3 chỉ so phân phối của lô có >= 10 bệnh nhân có biến đó, nên phần lớn lượt sai đơn vị không có cơ hội bị bắt (vì vậy có thêm nhóm E1b, tách riêng).

Không đổi thiết kế để tránh các ca này: đó là cỡ lô thật mà hệ thống phải gặp.

## Chọn viện

Đủ điều kiện: nguồn eICU, đủ 3 đợt, không lô patient / vital / lab nào của đợt 3 bất thường tự nhiên, đợt 3 có dữ liệu để tiêm (ít nhất 2 cân nặng, có nhịp tim, có glucose).
Nhóm nhỏ / vừa / lớn theo tam phân vị số bệnh nhân của mọi viện eICU đủ 3 đợt. Mỗi nhóm xáo bằng seed 42 rồi lấy luân phiên vừa, nhỏ, lớn: 10 viện = 4 vừa + 3 nhỏ + 3 lớn.
N viện luôn là N viện đầu của cùng một danh sách, nên tăng N chỉ thêm viện.

Điều kiện "không cảnh báo tự nhiên" làm mẫu lệch nhẹ: viện hay thiếu cân nặng bị loại, lỗi thật ở các viện đó khó phân biệt hơn.

## Xếp lượt vào lần chạy

- Nhiều nhất 5 lượt, mỗi lượt một viện khác; ít hơn 10 viện thì nhiều nhất nửa số viện. Hai lần liền nhau không chung viện, để vi phạm của lần trước không lẫn sang lần sau.
- Mỗi lần chạy nhiều nhất một `glucose_mmol` và một `can_nang_pound_nguon`: gate3 chặn cả bảng AI-ready, và trung vị toàn hệ thống dùng chung cho mọi lô.
- Hết cách xếp (mở rộng ít viện) thì chèn một lần chạy sạch; lần đó vẫn là mẫu âm.
- Mở rộng `--so-vien N`, `--seeds 42,43,44`: giữ nguyên mọi lượt và lần chạy cũ, chỉ nối thêm.

## Định nghĩa

- **DƯƠNG**: một lượt = một lô bị tiêm trong một lần chạy, hoặc một lần chạy với code lỗi.
- **ÂM**: một lô trong một lần chạy, không bị tiêm, không bất thường tự nhiên.
- Vi phạm được tính cho lượt khi: đúng lô bị tiêm (vi phạm gate3 ghi ở bảng standardized được quy về lô ghi trong nội dung), chưa có ở lần tham chiếu, và ở đúng cột
  bị tiêm. Vi phạm mới ở cột khác không tính, chỉ ghi nhật ký.
- Lỗi code: vi phạm của bộ so lệch, gate3 hoặc kiểm tra nguồn gốc, trên bảng bị sửa code hoặc `ai_ready_encounters`, chưa có ở lần tham chiếu.
- **CHẶN**: có vi phạm BREAKING / CRITICAL. **CẢNH BÁO**: chỉ có WARNING; dữ liệu lỗi VẪN lên AI-ready. **LỌT**: không có vi phạm nào.
- **recall** (số chính) = CHẶN / số lượt. Kèm recall tính cả cảnh báo. KTC 95% Wilson.
- **FPR**: lô sạch bị chặn / lô sạch. Báo theo lô (mỗi lô một lần) và theo (lần chạy x lô). Phép kiểm tất định nên các lần lặp không độc lập; theo lô là số để kết luận.
- **Contam** (`so_dong_lot_ai`): số dòng của lô bị tiêm có mặt ở bảng AI-ready do chính lần chạy đó ghi, truy qua provenance. Đếm cả lô, không chỉ ô sai.

## Giả định

- `RAW_BATCH_MODIFIED` không phải phát hiện: mọi bản gửi lại đều bị, kể cả bản đúng.
- Bảng patient bị chặn thì vital / lab / apache cùng đợt bị bỏ qua. Đó là hậu quả của lượt tiêm: đếm riêng (`so_lo_bi_keo_theo`), không vào FPR.
- Từ lần chạy thứ hai, khoảng 35 lô xét nghiệm đợt 1 có thêm `SCHEMA_TYPE_CHANGED` mức WARNING ở `labresulttext`, vì bị so với schema đợt 3 của lần chạy trước. Đó là cảnh báo oan
  của hệ thống nên vẫn đếm vào "chặn hoặc cảnh báo".
- Bộ so lệch lưu kiểu, % trống và trung bình cột số, nên không thấy `dao_nhan_ra_vien` (cột phân loại). Lỗi này chỉ gate3 thấy, qua tỷ lệ nhãn, khi bảng có >= 200 dòng: thử nhanh
  (95 dòng) chắc chắn LỌT.
- Lỗi code chạy một lần mỗi (lỗi x điều kiện), không lặp (mục "Lỗi code"). Lọt thì chạy code đã sửa ngay, nên đơn vị sau không bắt đầu từ một bảng sai đã được
  ghi và bộ so lệch không coi (code lỗi, đầu vào) đó là đã chấp nhận.
- Lượt không bị chặn vẫn có thể có Contam 0, khi cả bảng AI-ready bị chặn bởi một lượt khác cùng lần chạy. Phân tích đếm riêng.
