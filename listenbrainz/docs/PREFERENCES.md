# Quy tắc giữ bài và cờ yêu thích — bản 2.3.0

## Điều kiện chọn

Với từng cặp **user–canonical recording**, giữ bài nếu:

```text
mapping hợp lệ AND (user đã love bài: score = 1 OR số lượt nghe hợp lệ của user cho bài > 500)
```

Không cộng lượt của người khác, không cắt lịch sử còn 500 dòng. Số lượt được đếm sau chống trùng, kiểm tra mapping/metadata và xử lý recording redirect. Các bản cover/remix/live khác recording không được gộp chỉ vì giống tên. Bài được love không cần đạt 500 lượt; bài nghe nhiều không cần có love.

**Hoạt động user** lấy từ lượt đầu đến lượt cuối của **tất cả lịch sử đã thu trong full snapshot trước lọc bài**, kể cả lượt chưa mapping hoặc bài không được giữ; mặc định phải >60 ngày. Đây không phải ngày đăng ký tài khoản hoặc thời gian tính từ các bài giữ lại. `--activity-metric active-days` là lựa chọn riêng, đếm các ngày UTC khác nhau trên lịch sử trước lọc. Phạm vi snapshot và thời điểm quan sát feedback được ghi riêng, không tuyên bố là lịch sử đến hiện tại.

User cần có ít nhất một recording đạt quy tắc OR và đạt điều kiện hoạt động. **Bỏ cổng user phải có >=2 love** ở policy mới: cổng đó sẽ loại sai trường hợp user có bài nghe nhiều nhưng không love, hoặc chỉ love một bài. `--min-loves 0` là giá trị duy nhất hợp lệ của policy OR. Chế độ cũ vẫn giữ quy tắc của checkpoint cũ.

## Cờ trong dữ liệu

| selection_reason | is_loved | is_high_frequency | Diễn giải |
| --- | --- | --- | --- |
| `love_only` | `true` | `false` | Quan sát love của đúng user; số lượt nghe hợp lệ <=500 |
| `high_frequency_only` | `false` | `true` | Số lượt >500; không quan sát love trong các trang feedback dương đã thu |
| `both` | `true` | `true` | Có love và có >500 lượt |

- `user_recording_listen_count`: số lượt hợp lệ trong snapshot cho đúng cặp user–recording. Có thể là 0 cho một love nằm ngoài lịch sử snapshot.
- `observed_feedback_score`: **1 hoặc null**. Chỉ truy vấn feedback dương; null không được suy thành score=0, score=-1 hoặc chắc chắn chưa từng đánh giá. `is_loved=false` nghĩa là không quan sát love, không đồng nghĩa hate.
- `feedback_status`: `love_observed` hoặc `no_positive_feedback_observed`.
- `selection_rule`: `love-or-frequent`.
- `listen_threshold_exclusive`: ngưỡng thực tế ghim trong policy; mặc định 500. Khi đổi ngưỡng trong state mới, không giải thích cứng cờ bằng 500.

Ví dụ user A love bài X đã nghe 10 lần: giữ X với `love_only`. A nghe Y 700 lần, chưa quan sát love: giữ Y với `high_frequency_only`. A love Z và nghe 800 lần: giữ Z với `both`. Bài có đúng 500 lượt, không love: không giữ.

## Các bảng giao cho nhóm data

**`preferences.jsonl` là bảng nên đọc đầu tiên:** một dòng cho mỗi user–recording được chọn, có cả cờ, số lượt và nguồn feedback. Nó nối `users.jsonl` bằng user_id và `recordings.jsonl` bằng recording_mbid; recording nối `artists.jsonl` qua artist_mbids.

`listens.jsonl` lưu mọi sự kiện hợp lệ của bài được giữ và lặp các cờ để dùng tiện. `feedback.jsonl` lưu các love đã nối, cũng có cờ. Love không có sự kiện trong snapshot vẫn xuất hiện ở preferences/feedback nếu metadata nối được, **không tạo lượt nghe giả**. Đừng lấy số dòng listens để kết luận một bài không được chọn nếu nó là love ngoài snapshot.

`users.jsonl` có `history_first_listened_at`, `history_last_listened_at`, `history_span_days`, `history_active_days_utc`, `activity_history=all-before-item-filter`, `preferred_recordings`, `selection_reason_counts`. `retained_history_span_days` chỉ mô tả phần giữ lại, không dùng để xét hoạt động của policy mới.

Bộ xuất gồm tám JSONL, `manifest.json` và **README.md ngay trong thư mục dữ liệu**. README cùng `manifest.field_definitions` giải thích cờ mà không cần mở repo. README có checksum và được kiểm tra khi công bố/đọc lại manifest. Manifest v3 khác v2 bảy bảng; các công cụ nhập dữ liệu phải đọc phiên bản và danh sách file.

Các trường từ ảnh vẫn giữ nguyên trong history/feedback/recordings/artists. `available` cho phép descriptor còn thiếu được ghi null/[], `complete` chỉ nhận đủ trường. Mapping recording/artist luôn bắt buộc; độ đầy đủ metadata và độ đúng mapping là hai phép kiểm tra riêng. Xem [hợp đồng trường](DATA_CONTRACT.md).

## Chạy và checkpoint

```powershell
# Bộ mới, state-preferences riêng
powershell -NoProfile -ExecutionPolicy Bypass -File .\run.ps1 -Mode interactions -ResumeOnNetwork
powershell -NoProfile -ExecutionPolicy Bypass -File .\watch.ps1 -Mode interactions -IntervalSeconds 600

# Ví dụ init policy OR tường minh
python -X utf8 -B pipeline.py init --state state-preferences --mode interactions --selection-rule love-or-frequent --min-loves 0

# Bộ cũ: resume bằng chính đường dẫn state cũ, không đổi policy
python -X utf8 -B pipeline.py run --state state-interactions-pairs
```

Notebook interactions mới ghim `SELECTION_RULE='love-or-frequent'`, `MIN_LOVES=0`, dùng state `listenbrainz-preferences-state` và store `listenbrainz-preferences`. Policy v1/v2 vẫn đọc được nhưng không tự chuyển thành v3. Notebook mới từ chối checkpoint sai policy, không ghi đè cursor hoặc xóa dữ liệu.

Các tài khoản ứng viên hiện được khám phá từ feedback dump đã ghim (mọi dòng feedback hợp lệ, không chỉ love). Tài khoản không xuất hiện trong dump đó chưa được khám phá; **không tuyên bố thu mọi tài khoản ListenBrainz**. Không có cổng tuổi/giới tính/country hay API tổng lượt >500 cho bộ OR. Mẫu 50 user sau này phải là 50 người đủ điều kiện cuối, không phải 50 ứng viên.

Checkpoint khoảng 3 phút, log 10 phút; các trần dung lượng vẫn áp dụng. Việc sửa quy tắc/code không đồng nghĩa đã thu xong bộ 50 người và không tự khởi chạy quét lớn.
