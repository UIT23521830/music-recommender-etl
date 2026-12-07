# Điều kiện đúng: mỗi user nghe mỗi recording hơn 500 lần

**Lưu ý phiên bản:** quy tắc mới nhất là OR (love hoặc nghe >500 lần), thời gian hoạt động tính trước lọc. Xem [PREFERENCES.md](PREFERENCES.md). Nội dung dưới mô tả phiên bản trước, được giữ để giải thích checkpoint cũ.


Từ bản 2.2.0, policy interactions mới mặc định `listen_threshold_scope=user-recording`.

| User | Recording | Số lượt hợp lệ | Kết quả của cặp |
| --- | --- | ---: | --- |
| A | X | 700 | Giữ cả 700 lượt |
| B | X | 100 | Không giữ 100 lượt của B |
| A | Y | 500 | Loại vì điều kiện là >500 |
| A | Z | 501 | Giữ cả 501 lượt |

600 lượt của một user chia đều cho hai recording (300+300) không đạt. Tổng lượt của mọi user cộng lại không được dùng để làm một cặp đạt ngưỡng. Không có bước chọn 500 dòng đầu, 500 dòng cuối hoặc lấy mẫu 500 dòng.

## Thứ tự đếm

1. Thu lịch sử theo snapshot, chống trùng sự kiện.
2. Nối recording/artist, xác nhận tên và phiên bản, xử lý recording redirect về canonical MBID.
3. Chỉ đếm các sự kiện qua kiểm tra chất lượng, nhóm theo `(user_id, canonical recording_mbid)`.
4. Giữ mọi sự kiện hợp lệ của các nhóm có `COUNT(*) > 500`.
5. Tính lại hoạt động user trên các sự kiện giữ lại: khoảng đầu–cuối >60 ngày mặc định (hoặc tùy chọn số ngày UTC khác nhau). User cần ít nhất một cặp đạt và ít nhất hai recording love riêng biệt đã mapping.

Nếu 501 lượt nguồn có một lượt mapping sai thì chỉ còn 500 hợp lệ: cặp bị loại. Nếu hai ID redirect về cùng một recording có 250 và 251 lượt hợp lệ thì cộng thành 501. Bản gốc, remix, cover hoặc live khác recording không tự gộp theo tên.

Love được đếm như trước trên các recording đã mapping của user, không tự thêm điều kiện bài love phải có 500 lượt. Love suy ra từ MSID còn cần lượt nghe nguồn đã qua kiểm tra. Các lựa chọn descriptor available/complete vẫn giữ nguyên.

API tổng listen-count >500 chỉ giúp bỏ sớm user chắc chắn không thể có một bài >500, không phải kết quả lọc cuối. Trước metadata, bộ lọc lịch sử vẫn là điều kiện cần rộng; không loại riêng MBID ít lượt vì redirect có thể gộp chúng sau đó. Ngưỡng cuối luôn tính sau canonicalization và chất lượng.

## Theo dõi và đầu ra

- `listens.jsonl` có `user_recording_listen_count` (số lượt hợp lệ của cặp, >500) và `listen_threshold_scope=user-recording`.
- `users.jsonl` có `retained_user_recording_pairs`, `retained_listens`, `mapped_listens_before_pair_filter`.
- `below_user_recording_threshold` đánh dấu lượt mapping hợp lệ nhưng cặp không đạt ngưỡng trong `listens-all-mapped.jsonl`.
- Bảng SQLite `retained_pairs` lưu các cặp đạt và số lượt để xuất/kiểm tra. Đây là kết quả suy ra; xuất lại dựng lại bảng, không tăng số lượt.

## Chạy và giữ bộ cũ

```powershell
# Mặc định mới: state-interactions-pairs riêng
powershell -NoProfile -ExecutionPolicy Bypass -File .\run.ps1 -Mode interactions -ResumeOnNetwork
powershell -NoProfile -ExecutionPolicy Bypass -File .\watch.ps1 -Mode interactions -IntervalSeconds 600

# Bộ demographic cũ: tiếp tục state cũ như trước
powershell -NoProfile -ExecutionPolicy Bypass -File .\run.ps1 -ResumeOnNetwork

# Tái lập cách tổng user trước đây, nếu thật sự cần
python -X utf8 -B pipeline.py run --state state-interactions
```

Notebook mới dùng state `listenbrainz-pair-state`, store `listenbrainz-pairs`, `LISTEN_SCOPE='user-recording'`. Dùng bản start cho lần đầu và bản resume với Output cùng policy. State demographic và interactions v1 không bị đổi policy hoặc reset cursor. Khi chạy CLI trên state v1 cũ, nó giữ ngưỡng tổng user cũ; không coi đó là bộ đã sửa. Notebook policy v2 từ chối checkpoint v1; không trộn kết quả hai bộ.

Điều kiện theo cặp chặt hơn ngưỡng tổng user, nên không tái sử dụng ước lượng số user trước đây. Hạn mức ổ đĩa, checkpoint khoảng 3 phút, log khoảng 10 phút vẫn áp dụng.
