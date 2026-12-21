"""
Cất đợt 3 của một số viện ra ngoài tiền tố raw rồi trả lại, chịu được kill ở bất kỳ điểm nào.

Bất biến: chưa có dấu `_du/hospital_X` thì raw của viện X còn NGUYÊN. Cất = chép ra -> đặt dấu -> xóa ở raw; trả = chép về ->
gỡ dấu -> xóa bản cất. Bị ngắt: có dấu -> chép về là đủ; không có dấu -> bản cất là rác (dở hoặc thừa), chỉ việc xóa.
"""

from experiments.chung.moi_truong import DOT_3


class CatDot3:
    def __init__(self, raw_dir: str, noi_cat: str, dot: str = DOT_3):
        import lake

        self.lake, self.raw, self.noi_cat, self.dot = lake, raw_dir, noi_cat, dot

    def _raw(self, vien):
        return self.lake.join(self.raw, f"hospital_{vien}", self.dot)

    def _ban_cat(self, vien):
        return self.lake.join(self.noi_cat, "tep", f"hospital_{vien}")

    def _dau(self, vien):
        return self.lake.join(self.noi_cat, "_du", f"hospital_{vien}")

    def cac_vien_co_dot(self) -> list[str]:
        """Viện có đợt 3 trong raw (viện dưới 3 bệnh nhân không có)."""
        lk = self.lake
        ma = [t[len("hospital_"):] for t in lk.listdir(self.raw) if t.startswith("hospital_")]
        return [v for v in ma if self.dot in lk.listdir(lk.join(self.raw, f"hospital_{v}"))]

    def cat(self, cac_vien) -> None:
        lk = self.lake
        for v in cac_vien:
            self.tra(v)                              # đang cất dở từ trước: trả về rồi mới cất lại
            tep = lk.listdir(self._raw(v))
            if not tep:
                raise RuntimeError(f"viện {v} không có đợt 3 để cất")
            lk.makedirs(self._ban_cat(v))
            for t in tep:
                lk.copy(lk.join(self._raw(v), t), lk.join(self._ban_cat(v), t))
            with lk.open(lk.join(self._dau(v), "ok"), "w") as f:
                f.write("đã chép đủ")
            lk.rmtree(self._raw(v))

    def tra(self, vien: str) -> bool:
        """Trả đợt 3 của một viện về raw. Trả về True nếu viện này đang bị cất."""
        lk = self.lake
        dang_cat = lk.exists(lk.join(self._dau(vien), "ok"))
        if dang_cat:
            lk.makedirs(self._raw(vien))
            for t in lk.listdir(self._ban_cat(vien)):
                lk.copy(lk.join(self._ban_cat(vien), t), lk.join(self._raw(vien), t))
            lk.rmtree(self._dau(vien))
        lk.rmtree(self._ban_cat(vien))
        return dang_cat

    def tra_het(self) -> list[str]:
        """Trả mọi viện còn đang cất (gọi đầu tiên khi khởi động, và khi kết thúc). Trả về các viện đã trả."""
        lk = self.lake
        cac = {t[len("hospital_"):] for nhanh in ("tep", "_du") for t in lk.listdir(lk.join(self.noi_cat, nhanh))
               if t.startswith("hospital_")}
        return [v for v in sorted(cac) if self.tra(v)]
