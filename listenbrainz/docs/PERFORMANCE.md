# Tối ưu thời gian thu thập

## Những thay đổi giữ nguyên điều kiện dữ liệu

- Xét tuổi/giới tính/vị trí công khai trước; chỉ gọi listen-count, numeric identity và love khi hồ sơ có đủ trường. Bộ lọc vẫn là phép AND của các điều kiện cũ.
- Lấy tối đa 1.000 feedback mỗi yêu cầu thay cho 100, trong giới hạn API. Dùng `metadata=false` vì các trường cần của feedback là user, recording MBID, recording MSID, score và created. Metadata bài/nghệ sĩ vẫn được bổ sung riêng từ MusicBrainz.
- Commit feedback và cursor của từng trang trong cùng transaction. Sau lỗi không yêu cầu lại các trang đã commit; trạng thái user chỉ hoàn thành khi thu xong feedback. Trạng thái cũ chưa có cursor cần đọc lại các trang nhẹ một lần; các khóa feedback chống trùng và giữ evidence cũ khi trường chính không đổi.
- Phản hồi HTTP 200 không phải JSON được phân loại lỗi tạm thời, không cache, để wrapper nghỉ trước khi thử lại. Lỗi schema và owner không khớp vẫn dừng để rà soát.

## Đo mẫu thật ngày 05/12/2026

Hai yêu cầu công khai liên tiếp, cùng user và cùng 1.000 feedback, không dùng cache:

| Metadata | Thời gian quan sát | Byte phản hồi |
| --- | ---: | ---: |
| `false` | 2,302 giây | 152.059 |
| `true` | 25,995 giây | 614.680 |

Toàn bộ 1.000 hàng có năm trường chính giống nhau giữa hai phản hồi. Byte phản hồi giảm **75,26%**. Phép đo gồm thời gian mạng và nguồn tại thời điểm thử, không phải bảo đảm hiệu năng cho mọi tài khoản. MSID vốn null vẫn null; không tạo giá trị để làm đủ trường.

Một user có 12.780 love cần khoảng **13 trang** ở cỡ 1.000, so với **128 trang** ở cỡ 100. Chênh lệch số yêu cầu không được diễn giải là toàn bộ pipeline nhanh hơn mười lần. Các phần quét lịch sử, metadata, giới hạn nguồn và xác minh trình duyệt vẫn tồn tại.

Nguồn giới hạn: [Feedback API](https://listenbrainz.readthedocs.io/en/latest/users/api/recordings.html), [MAX_ITEMS_PER_GET trong mã nguồn chính thức](https://github.com/metabrainz/listenbrainz-server/blob/master/listenbrainz/webserver/views/api_tools.py).
