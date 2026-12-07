# Kiểm thử quy tắc OR và cờ dữ liệu — 2.3.0

Ngày 07/12/2026: **152 kiểm thử local pass**, Python 3.13.2 trên Windows; lần chạy từ cây mã chuẩn bị xuất bản mất 78,957 giây. Bao gồm toàn bộ phép thử policy/checkpoint cũ, 15 phép thử mới cho OR/flags/README và thêm một kiểm thử HTTP đầu-cuối cho policy v3. Lệnh tái chạy: `python -X utf8 -B run_tests.py`; kết quả máy tại `test-results/unit-tests.json` không được commit.

Các trường hợp được xác nhận bằng fixture, không phải dữ liệu train thật:

- `love_only`, `high_frequency_only`, `both` đều được giữ đúng, có cờ thống nhất trong preferences/listens/feedback.
- 500 lượt có love được giữ; 500 lượt không love không đạt; 501 lượt không love đạt; không tạo trần 500 dòng.
- Một user không có love vẫn có thể đủ điều kiện nhờ bài nghe nhiều. User tổng lượt thấp không bị loại sớm nếu có thể có bài love.
- Khoảng user 100 ngày gồm lượt cũ chưa mapping vẫn đủ hoạt động, dù bài giữ lại chỉ xuất hiện một ngày. Đúng 60 ngày bị loại.
- Love ngoài lịch sử snapshot có count=0 trong preferences/feedback, không có sự kiện nghe giả.
- Mapping recording/artist và lựa chọn complete vẫn bắt buộc theo policy; OR không miễn kiểm tra metadata.
- Bài không có feedback dương quan sát được có score null; không gán 0 hoặc -1.
- Khám phá ứng viên không còn yêu cầu dòng seed phải là love; mọi username hợp lệ trong feedback dump đều có thể được xét. Phạm vi vẫn là tài khoản có trong dump này, không phải mọi tài khoản ListenBrainz.
- README đi kèm bộ xuất có checksum; sửa nội dung README làm manifest checker từ chối. Policy cũ vẫn dùng manifest v2 bảy bảng; policy mới dùng v3 tám bảng.
- Xuất lặp/rebuild không nhân đôi preferences. Checkpoint policy v1/v2 không tự chuyển sang OR hoặc reset cursor.
- Kiểm thử HTTP đầu-cuối đọc nguồn fixture qua Range, dừng theo batch, chạy tiếp sau 503 và xuất lại; dataset mới có hai preference, manifest v3 và README giải thích cờ. Không gọi HTML hồ sơ nhân khẩu học.

Không có phép thử mạng thật mới hoặc full collector được khởi chạy để sửa quy tắc này. Kiểm thử pass không chứng minh đã có bộ 50 user thật hoàn chỉnh. Dữ liệu cũ và checkpoint nguồn không bị chuyển chính sách. Các hạn mức dung lượng và nhịp API vẫn áp dụng.
