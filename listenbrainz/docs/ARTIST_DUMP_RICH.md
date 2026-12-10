# Metadata nghệ sĩ và user chất lượng — 2.10

Đây là bước thu thập, làm sạch và liên kết metadata; không có xử lý LLM hay huấn luyện mô hình.

## Điều kiện user

- Lịch sử đầy đủ trong snapshot đã ghim; thời điểm cuối trừ đầu **>60 ngày**, tính trước lọc bài.
- **>=1.000** event sạch thực, dedup và đủ trường listen + recording + mọi credited artist.
- **>=20** recording đã nghe khác nhau đạt đủ metadata. Feedback-only không tăng số bài đã nghe.
- **>=1 love** trong bảng feedback sạch, có MBID, MSID, score=1, created và toàn bộ metadata join được. Cờ is_loved trong audit chưa đủ để vượt điều kiện này.
- Hate không bắt buộc từng user. Không thêm hoặc nới quota hate toàn bộ dataset trong lần thay đổi này.

Giữ mọi bài đủ metadata, cả chưa đánh giá. `is_high_frequency` vẫn là số lượt sạch của đúng user với đúng recording **>500**. Đây không phải điều kiện loại bài hoặc hạn mức số event.

## Nguồn nghệ sĩ

Dump: `https://data.metabrainz.org/pub/musicbrainz/data/json-dumps/20261209-001001/artist.tar.xz`.

SHA256 chính thức: `fbfc224388e91c7e8aa5a59dd52c90d18e4e61e8cc5674ea1c11225b5ca9d919`, đối chiếu file `SHA256SUMS` cùng thư mục. Toàn bộ compressed bytes được kiểm checksum trước khi index được công nhận.

Tra cứu MBID chính xác trong SQLite. Chỉ MBID vắng trong dump mới gọi MusicBrainz API; lỗi index/identity không được biến thành “không tìm thấy”. Metadata đã xác minh trong checkpoint cũ có thể dùng lại. Metadata thiếu được giữ raw/audit; không tự điền giá trị giả.

Wikidata `wbgetentities` dùng tối đa 50 QID/request. Chỉ áp dụng bổ sung khi P434 của entity trỏ đúng artist MBID/canonical MBID đã xác thực. Không đoán theo tên. P569 giữ precision thật và Gregorian calendar; genre lấy từ P136 và label nguồn, aliases có provenance. Aliases=[] hợp lệ, riêng trường này không kích hoạt request. Quy tắc Person gender/birth_date và Group/Choir/Orchestra formed_date vẫn giữ.

Cache entity Wikidata và artist chuẩn hóa nằm trong coordinator SQLite, nên dùng chung giữa user và được backup. 503/429/timeout không biến thành metadata hoàn chỉnh: chunk artist chưa hoàn thành vẫn pending, batch entity thành công trước đó được dùng lại khi retry. Không tạo nhiều client để nhân quota.

Metadata **bài hát** vẫn dùng API/cache và kiểm quan hệ release hiện có; thay đổi này không chuyển recording sang quét `release.tar.xz`.

## Dung lượng và tiếp tục

Lần đầu tự tải khoảng 1,75 GB nén thành các chunk 4 MiB dùng HTTP Range với validator nguồn. Index có giới hạn 2 GiB. Hệ thống giữ compressed chunks để phục hồi; cần dành thêm khoảng 3–4 GiB cho nguồn/index, không coi bước này là miễn phí dung lượng.

Chunk và index chỉ được tham chiếu sau khi ghi xong + hash; checkpoint giữ dependency bằng tên và SHA256. Nếu đứt mạng hoặc đổi VM, chunk đã lưu thành công được đọc từ Input; không reset source-history cursor. Nếu ngắt trong lúc dựng index, có thể phải giải nén lại từ các chunk cục bộ, không tải lại lịch sử nghe. Index dở không được dùng làm nguồn hoàn chỉnh.

Có thể đặt `ARTIST_INDEX` trong notebook tới index SQLite được tạo bởi bản 2.10 ở Input để tránh tải/xây lại; phải gắn lại Input đó cho phiên sau. Nếu không đặt, chương trình tự tìm index đã khai báo trong checkpoint hoặc tải nguồn đã ghim.

Checkpoint khoảng 3 phút + thời gian backup, tiến độ 10 phút. Chỉ Saved Output/version Kaggle thành công mới bền sau khi VM bị thu hồi. Giữ toàn bộ Output và các Input được manifest yêu cầu.

## Nâng checkpoint 2.9

Notebook 2.10 có `UPGRADE_LEGACY_QUALITY=True`. Nguồn, user universe, raw parts, projection cursor, API cursor và archive cũ được giữ nguyên. Archive mới mang tên `user-<id>.rich-v1.quality.bin`; accepted cũ được xét lại bằng luật mới, không được đếm ngay là đạt. Raw SQLite trong archive cũ được dùng lại để tránh gọi lại metadata đã có. Lượt nâng có thể làm số accepted ban đầu giảm về 0, không có nghĩa dữ liệu nguồn bị mất.

Đây là đường nâng checkpoint single-pass/segmented v1–v4 của repo này; không tuyên bố hỗ trợ checkpoint `direct-checkpoint-*.bin` của runtime local riêng. Không dùng notebook 2.9 để tiếp tục derivation rich mới.
