# Đánh giá colab-cli-hub cho pipeline ListenBrainz

Ngày đọc: **05/12/2026**. Đối chiếu client **1.3.0**, revision `54b4c26884dd36967cd3755fdaddbc5758982906` của [khoinguyen59/colab-cli-hub](https://github.com/khoinguyen59/colab-cli-hub/tree/54b4c26884dd36967cd3755fdaddbc5758982906). Chưa có broker key, chưa tạo VM, chưa thử backend thật và chưa chuyển dữ liệu người nghe.

## Kết luận

Có triển vọng phù hợp hơn cho **điều khiển job từ terminal và xem lại trạng thái khi tắt máy cá nhân**, vì client có gửi job cho broker, truy vấn job, tải file và yêu cầu lưu kết quả. Đây là lớp điều khiển qua dịch vụ trung gian, không phải bản thay thế cho checkpoint hay cam kết Colab chạy liên tục nhiều ngày. CPU là cấu hình phù hợp với pipeline hiện tại; thời gian chờ API ListenBrainz/MusicBrainz vẫn còn.

## Những gì đã xác nhận từ code

| Khả năng | Căn cứ trong client | Ý nghĩa cho pipeline |
| --- | --- | --- |
| Tạo session CPU | `new` mặc định không chọn GPU/TPU | Không cần dùng GPU cho bước thu thập |
| Xem quota và phiên | `usage`, `status`, `sessions` | Kiểm tra quyền/capacity trước khi cấp máy |
| Chạy job nền | `submit_job` gửi `POST /v1/jobs`; `jobs` đọc trạng thái | Broker có thể tiếp tục quản lý job khi client ngắt kết nối, tùy backend thực tế |
| Đồng bộ định kỳ | Payload có `sync_interval_minutes` và `save_paths` | Có thể yêu cầu sao lưu checkpoint; phải thử thời điểm và tính toàn vẹn thực tế |
| Dừng sau khi lưu | Payload có `auto_stop` | Cần xác minh backend thực sự chỉ dừng sau khi lưu thành công |
| Upload nhỏ | Chặn file trên 50 MiB trong `upload_file` | Checkpoint nén hiện tại vừa hạn mức, nhưng có thể lớn hơn khi thu thêm |
| Download trực tiếp | `download_direct` đọc từng MiB | Không phải tải toàn bộ file lớn vào RAM, nhưng client tải lại từ đầu khi retry |
| TLS và key | TLS có xác minh, Bearer key; `login` hỗ trợ nhập ẩn | Key thuộc broker; file config JSON không phải kho bí mật được mã hóa |

Mã đọc: [client.py](https://github.com/khoinguyen59/colab-cli-hub/blob/54b4c26884dd36967cd3755fdaddbc5758982906/colab_hub/client.py), [cli.py](https://github.com/khoinguyen59/colab-cli-hub/blob/54b4c26884dd36967cd3755fdaddbc5758982906/colab_hub/cli.py), [tests](https://github.com/khoinguyen59/colab-cli-hub/blob/54b4c26884dd36967cd3755fdaddbc5758982906/tests/test_colab_hub.py).

## Điểm ảnh hưởng trực tiếp đến dữ liệu đồ án

1. **Kho Drive được README mô tả là trả link công khai.** Tài liệu còn gọi đó là kho 60 TB. Chưa thể xác minh dung lượng/quyền sở hữu/backend từ repo client. Trước khi đưa database người nghe thật lên, phải xác nhận chế độ private và ai truy cập được; nếu chỉ có public link thì dùng nơi lưu riêng có quyền truy cập phù hợp. Mặc định chưa bật `save` hay `--save` cho dữ liệu thật.
2. **Không sync riêng SQLite đang ghi.** Pipeline đã có online backup, gzip và manifest SHA-256. Chỉ chuyển bản backup hoàn chỉnh và kiểm tra sau khi tải; raw SQLite/journal không phải snapshot nhất quán.
3. **Ổ `/content` vẫn tạm thời.** Nếu VM mất trước khi bản backup hoàn chỉnh ra khỏi VM, phần sau checkpoint bền vững gần nhất cần làm lại. Tắt laptop không đồng nghĩa đã bảo toàn file trong VM.
4. **`colab run` thường tự dừng session khi xong.** Không dùng nó để khởi chạy nền rồi vô tình tắt VM; chọn lifecycle rõ ràng và kiểm tra checkpoint đã lưu trước khi dừng.
5. **Lệnh hiện tại khác một số hướng dẫn cũ:** dùng `sessions`, `upload`, `download`, `exec --shell`; không dùng các alias `list`, `push`, `pull` cũ. `run` nhận file cục bộ, không thay cho lệnh shell tùy ý.
6. Client có chức năng giữ phiên và broker được mô tả có quản lý phiên phía server, nhưng không được coi đó là cách vượt thời lượng/quota/điều kiện của Colab. Chỉ dùng tài nguyên được phép; không dựng cơ chế né idle hoặc đổi tài khoản để lách hạn mức.

Nguồn cho mô tả dịch vụ: [README tại revision đã đọc](https://github.com/khoinguyen59/colab-cli-hub/blob/54b4c26884dd36967cd3755fdaddbc5758982906/README.md). Giới hạn nền tảng: [Colab FAQ](https://research.google.com/colaboratory/faq.html).

## Kiểm thử cần làm khi có key

Đã chạy **11/11 test có sẵn của client** trong cấu hình tạm, chặn toàn bộ truy cập mạng và không dùng key thật. Kết quả này xác nhận các nhánh parser/client được fixture bao phủ; không xác nhận backend, dung lượng Drive, quyền riêng tư hay độ ổn định qua đêm. Chưa thấy nhóm test backend thực tế cho việc lưu Drive và vòng đời job dài trong repo đã đọc.

1. Cài client đúng revision vào môi trường riêng. Nhập key bằng prompt ẩn `colab login` hoặc secrets của môi trường; không commit key/file config. Mẫu tên biến ở `configs/colab-hub.env.example` không tự nạp key.
2. Chỉ đọc `usage`, `status`, `sessions` trước: xác nhận broker URL, CPU được phép, CU/quota và chi phí. Chưa tự cấp GPU.
3. Tạo một session CPU và chạy fixture nhỏ, không dùng dữ liệu người nghe. Xác minh mạng đến nguồn, code revision, log và giới hạn ổ đĩa.
4. Gửi job fixture 5-10 phút, kiểm tra client ngắt kết nối mà job vẫn tiến triển, đồng bộ checkpoint đúng lịch, truy cập artifact có private và tải lại khớp SHA-256.
5. Thử job bị dừng, restore bản backup trên session mới, xác nhận cursor/khóa chống trùng và cơ chế dừng sau lưu. Nếu đạt mới chuyển pipeline thật: dừng Windows, tạo backup mới nhất, chuyển qua kênh đã kiểm tra và chạy tiếp.

Chưa có key nên kết luận hiện tại là **đã đọc code và chuẩn bị kiểm thử**, chưa xác nhận dịch vụ treo ổn định, lưu riêng tư hay nhanh hơn notebook Colab thông thường.

Dependency tùy chọn đã ghim đúng revision đã đọc. Khi cần cài client, tại thư mục `listenbrainz` dùng `python -X utf8 -m pip install ".[colab-hub]"`; cài core bằng `pip install .` không tự cài hay gọi broker. Sau đó `colab login` có prompt nhập key ẩn. Cài package không tự tạo session hay khởi chạy job.
