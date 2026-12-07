# Tối ưu thời gian thu thập

## Chế độ interactions mới

Bỏ gọi hồ sơ người nghe và giải quyết country; lọc theo lịch sử trước khi xếp hàng metadata; nối MSID duy nhất trong cùng tài khoản khi có bằng chứng; mặc định lấy quan hệ release từ recording lookup để tránh tải tracklist riêng; tắt Wikidata mặc định. Khi scan vẫn commit mỗi batch, nhưng tổng hợp thống kê tiến độ nặng tối đa khoảng 10 giây/lần. Nhịp MusicBrainz vẫn tối thiểu 1,2 giây/host, không tăng tốc bằng cách vượt giới hạn nguồn. Xem [thiết kế và giới hạn](INTERACTIONS.md).

Các phép đo và quy tắc profile-first dưới đây thuộc chế độ demographic cũ; không dùng để hứa thời gian hoàn thành của chế độ mới có tập ứng viên rộng hơn.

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

## Giảm chi phí CPU và đọc thông tin file

- Kiểm tra quota duyệt cây thư mục bằng `os.scandir`, lấy kích thước từ metadata của directory entry một lần. Mỗi lần kiểm tra vẫn đếm toàn bộ file hiện tại, kể cả file tạm và file ẩn; không dùng tổng dung lượng cũ hoặc bỏ bớt lần kiểm tra. Từ chối symlink/reparse point để không đi ra ngoài thư mục state.
- Cache phản hồi chỉ sắp xếp khi vượt ngưỡng; xóa phản hồi có thời gian file cũ nhất trước. Đây là chính sách theo thời gian file, không phải LRU theo lần đọc.
- Lọc numeric user ID trong Arrow trước khi tạo Python dictionary cho từng lượt nghe. Vẫn đọc Parquet qua HTTP Range như trước; thay đổi này giảm chuyển đổi đối tượng và CPU, không tự giảm byte mạng của cùng row group.
- Ghi theo lô bằng SQLite `executemany`, gộp ID recording trùng trong batch. Cursor, số dòng nguồn và dữ liệu vẫn commit cùng transaction; giữ nguyên `synchronous=FULL`, batch 2.000 dòng và khóa sự kiện cũ. Vị trí dòng nguồn dùng offset trước khi lọc.

### Phép đo offline trên Windows ngày 05/12/2026

Python 3.13.2, PyArrow 20.0.0. Trung vị ba lần với inventory và 15 lần với lựa chọn dòng, sau warm-up cho lựa chọn dòng. Có thể chạy lại từ thư mục mã nguồn:

```text
python -X utf8 -B benchmarks/hotpaths.py --output test-results/hotpaths.json
```

Thêm `--state state` để đo đọc thư mục state đang có, không sửa database. Khi writer hoạt động, kích thước có thể thay đổi giữa hai lần đo; kiểm tra bằng nhau tuyệt đối được thực hiện trên fixture bất biến riêng.

| Bước và đầu vào | Cách cũ | Cách mới | Kiểm tra kết quả |
| --- | ---: | ---: | --- |
| Đếm dung lượng 5.000 file fixture | 0,643 giây | 0,0215 giây | Cùng 640.000 byte |
| Lựa chọn 20/2.000 dòng Arrow | 36,06 ms | 0,632 ms | Cùng hàng, offset, sự kiện và hash |
| Lựa chọn toàn bộ 2.000 dòng Arrow | 35,37 ms | 34,89 ms | Cùng hàng, offset, sự kiện và hash |

Ở mẫu thưa, số hàng chuyển sang đối tượng Python giảm 99%; tốc độ của bước lựa chọn khoảng 57 lần. Inventory fixture nhanh hơn khoảng 30 lần. Đây là **microbenchmark từng bước**, không phải tốc độ của toàn pipeline, không gồm tải mạng, giải mã Parquet hay commit SQLite. Không áp các hệ số này để dự báo giờ hoàn tất.

### Đối chiếu nguồn thật và hồi quy

Đọc đúng member `0.parquet` của snapshot full ngày 15/11/2026, chỉ nhận 70.680 byte qua Range, không tải full TAR. Member có 1.103 dòng thuộc bốn numeric user ID. Chọn một ID để so sánh thuật toán được 259 dòng; hai cách cho cùng dữ liệu chuẩn hóa, event hash và vị trí dòng nguồn. Tên user trong phép thử chỉ là nhãn fixture, không phải kết luận người đó đạt điều kiện hồ sơ.

Bộ kiểm thử local đạt **57/57**, gồm so sánh bảng SQLite và cursor với thuật toán cũ; replay batch; trùng sự kiện giữa các batch; ID null/khác kiểu; batch không có ứng viên; offset sai; rollback khi lỗi ghi hàng loạt; quota cập nhật ngay sau khi file tăng kích thước; và chỉ dọn cache thuộc phạm vi. Kiểm thử không chứng minh nguồn có đủ mọi trường cho mọi người hoặc toàn dump đã hoàn tất.

CI trên Windows sạch phát hiện thiếu cơ sở múi giờ IANA khi Arrow chuyển timestamp có timezone sang Python. Dependency `tzdata` được khai báo riêng cho Windows, giữ nguyên test timestamp có timezone thay vì bỏ qua trường hợp này. Sau khi wrapper nạp bản tối ưu từ checkpoint, phép đối chiếu hash logic xác nhận 2.015 dòng user đã hoàn thành và 72.094 dòng feedback của họ giữ nguyên; kế hoạch nguồn ghim không đổi.

Các hạn mức state 4 GiB, SQLite 2 GiB, cache 128 MiB, dự phòng ổ 5 GiB, giới hạn row group và khoảng nghỉ API vẫn giữ nguyên. Không thêm GPU hoặc tăng số yêu cầu tới MusicBrainz để tạo tốc độ giả khi nguồn đang giới hạn hay yêu cầu xác minh.
