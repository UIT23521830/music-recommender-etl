# Kiểm thử bản 2.2.0 — 07/12/2026

**Lưu ý phiên bản:** quy tắc mới nhất là OR (love hoặc nghe >500 lần), thời gian hoạt động tính trước lọc. Xem [PREFERENCES.md](PREFERENCES.md). Nội dung dưới mô tả phiên bản trước, được giữ để giải thích checkpoint cũ.


## Kiểm thử tự động

**136 kiểm thử pass trên Windows, Python 3.13.2**, chạy từ đúng cây mã chuẩn bị xuất bản, tổng thời gian lần cuối 142,916 giây. Gồm 103 kiểm thử cũ, 22 kiểm thử policy/field/mapping/resume, 9 kiểm thử ngưỡng từng cặp và hai phép thử HTTP đầu-cuối bổ sung cho interactions/từng cặp. `python -X utf8 -B run_tests.py` tạo báo cáo riêng tại `test-results/unit-tests.json`; báo cáo chứa dữ liệu máy cục bộ không được commit. GitHub Actions kiểm tra Linux/Windows và cài package trên mỗi push có thay đổi pipeline.

Đã kiểm tra:

- Ngưỡng mặc định mới theo từng user–canonical recording: 500 loại, 501 nhận, 700 giữ đủ; 300+300 không đạt; không cộng lượt giữa user; chỉ giữ bài đạt của từng user. Một mapping lỗi kéo 501 xuống 500 thì loại cặp. Hai ID redirect 250+251 được đếm thành 501 sau canonicalization; export lại không tăng số lượt.
- Policy v1 vẫn giữ ngưỡng tổng user, không chuyển ngầm sang v2; state/notebook mới tách riêng và có `listen_threshold_scope` trong log/manifest.

- Checkpoint cũ không có policy vẫn giữ quy tắc demographic; đổi mode/ngưỡng/completeness/activity metric trên checkpoint bị từ chối, cursor không bị reset.
- Candidate interactions không gọi HTML hồ sơ/area MusicBrainz; thiếu MSID feedback không tự loại user ở chế độ available.
- Feedback lỗi giữa trang tiếp tục ở offset đã commit, không nhân đôi. Hai love trỏ cùng canonical recording chỉ tính một.
- MSID duy nhất trong cùng user nối được MBID thiếu, giữ ID nguồn và phương pháp; MSID mâu thuẫn không tự nối. Love suy ra qua MSID chỉ tính khi lượt nghe làm bằng chứng qua kiểm tra cuối; kiểm thử cả ca đủ bằng chứng và ca chỉ có liên kết suy ra vòng tròn.
- Điều kiện lịch sử trước metadata hoãn được request không cần thiết mà không xóa sự kiện.
- Mapping khác nhãn remix bị loại; descriptor thiếu có thể giữ trong available nhưng bị loại trong complete. Nghệ sĩ thiếu country không chặn available.
- Ngưỡng 500 là exclusive; span và số ngày UTC hoạt động được tách riêng.
- Lookup recording trả quan hệ release và ngày chỉ có năm được giữ đúng, không tự thêm ngày và không gắn nhãn đã kiểm tra tracklist riêng.
- Restore đúng policy giữ cursor; sai policy bị chặn trước khi xuất bản database đích. Kaggle Input không bị sửa. Resume thiếu checkpoint không khởi tạo lại âm thầm; lỗi nguồn ở lần init đầu có thể thử lại schema rỗng an toàn.
- HTTP fixture chạy toàn luồng với 501 lượt nghe, hai love, recording và nghệ sĩ; fault HTTP 503, dừng theo batch và chạy tiếp, xuất generation, chạy lại không lặp request/data. Nhánh interactions không gọi profile/area/tracklist trong fixture này.
- Entrypoint PowerShell mặc định cũ và `-Mode interactions` trỏ hai thư mục khác nhau. Các kiểm thử quota, rollback, backup contention, mất VM, checksum/fallback, publication atomic cũ vẫn pass.

## Kiểm tra nguồn thật có giới hạn

1. `smoke_api.py --mode interactions` với một tài khoản công khai và một recording: **pass**, năm request, 63.956 byte phản hồi thành công, một nghệ sĩ; không có request `musicbrainz.org/user/`, không có age/gender/country trong bản ghi user chuẩn hóa. Love có 92 recording MBID riêng biệt trong phản hồi đã xử lý. Đây là cổng sơ bộ, không chứng minh user có >500 lượt nghe giữ lại hoặc span >60 ngày.
2. `pipeline.py init --mode interactions` gọi discovery/pin nguồn thật: **pass**, ghim full Spark 15/11/2026 và feedback 07/12/2026, policy interactions/available/recording, Wikidata false. Chỉ đọc listing và byte-range nhỏ để pin; không tải full TAR, không chạy quét lịch sử.
3. Phép thử field độc lập trước đó: ba tài khoản, 11 lượt nghe, 10 love, 5 recording và 3 nghệ sĩ. 9/11 lượt có MBID; 5/5 recording chọn thử tra được, 4/5 xác nhận release qua tracklist đã tra, 2/5 đủ descriptor nghiêm ngặt. Một cặp Medusa–remix chưa xác nhận. Phản hồi và báo cáo này giữ riêng ở local, không nhập làm dataset train hoặc commit lên GitHub.

Các phép thử thật dùng API công khai, không dùng key, không tải audio. Bộ test tổng hợp không được gắn nhãn dữ liệu thật. Chưa khởi chạy full collector mới trên tài khoản Colab/Kaggle của người dùng; chưa tuyên bố toàn snapshot hoàn thành, mọi bài map được, hoặc đủ một số user cụ thể. Giới hạn dung lượng và nhịp API vẫn áp dụng.
