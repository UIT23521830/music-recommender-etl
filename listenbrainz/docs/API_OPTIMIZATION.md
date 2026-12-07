# Tối ưu API 2.4.1 — giữ nguyên policy và checkpoint v4

Mục tiêu là giảm request và thời gian chờ lỗi, không thay đổi dữ liệu được chấp nhận.
Pipeline vẫn xét user từ feedback dump đã ghim, thu lịch sử snapshot, kiểm tra >60 ngày,
mapping recording/nghệ sĩ, rồi giữ love OR >500 lượt/user–recording và bổ sung hate riêng.

## Những phần đã triển khai

| Trước 2.4.1, một user có feedback vừa một trang | Từ 2.4.1 |
| --- | --- |
| listen-count + identity + love + hate = 4 request | identity + feedback chung = 2 request |
| Gọi live tổng lượt dù OR không dùng làm cổng loại | Dùng lịch sử snapshot làm nguồn đếm; bỏ request live count ở v4 |
| Cần hai vòng phân trang love/hate | API không truyền score trả feedback chung; phân biệt score trong từng dòng |
| JSON lỗi một lần làm child thoát và supervisor chờ 300 giây | Thử lại đúng request sau 5 và 15 giây, chưa cần thoát child |
| Non-JSON hết retry vẫn luôn nghỉ 300 giây | Phản hồi lỗi thông thường: cooldown 30 giây; xác minh/chặn: giữ >=300 giây |

Metadata feedback vẫn được lấy, gồm tên nguồn cho audit khi MBID không còn. Trang chung tối đa
1.000 dòng; nếu vượt giới hạn phản hồi 4 MB thì giảm còn 200 dòng **ở cùng offset chưa commit**,
không cắt bớt trường hoặc dòng. Score=0 nếu xuất hiện không biến thành hate hay negative sampling.

HTTP vẫn giữ khoảng cách mỗi host, retry HTTP 429/5xx có backoff và tôn trọng Retry-After.
Trang xác minh/denial nhận dạng được không dùng retry nhanh, không đổi IP/proxy hoặc vượt xác minh.
Nội dung JSON lỗi không được cache. Log chẩn đoán chỉ có content-type, status, title, kích thước,
hash và loại lỗi; không ghi body phản hồi. Nhịp backup/report vẫn chạy khi supervisor đang chờ.

## Chạy tiếp checkpoint hiện tại

Policy v4, nguồn ghim, batch size, khóa dedup và điều kiện giữ dữ liệu giữ nguyên. Code chấp nhận
source plan 2.4.0; không yêu cầu chạy lại từ đầu:

- User đã eligible/ineligible/unavailable không tự bị đưa vào hàng xử lý lại.
- User đang có cursor riêng score=1/-1 hoặc feedback đã commit tiếp tục phương pháp cũ.
- User mới chưa có dữ liệu dùng `feedback_cursor:all:<username>` riêng.
- Khi cursor chung đã bắt đầu, resume luôn theo cursor chung dù bảng feedback đã có dòng.
- Mỗi page và offset được commit chung transaction. Mất VM/nguồn lỗi chỉ làm lại phần chưa commit.
- Checkpoint v1/v2/v3 vẫn giữ policy cũ; không đổi thành bộ v4 bằng bản tối ưu này.

Notebook v4 hiện có tự tải main mới ở ô chuẩn bị. Chờ phiên Kaggle hiện tại lưu Output thành công,
lấy checkpoint mới nhất → private Dataset → Add Input → FIRST_RUN=False → Save & Run All.
Không xóa state hoặc dùng FIRST_RUN=True để bỏ phần đã thu. Không thể cập nhật nóng collector
đang chạy trên VM bằng việc push GitHub; phiên mới mới dùng code mới.

## Kiểm thử và cách đọc phép đo

`tests/test_api_optimization.py` đối chiếu cùng dữ liệu fixture qua đường cũ/mới: số request
4 → 2, các khóa/cột feedback chuẩn hóa bằng nhau. Có test mất VM giữa trang, rollback cả page
khi sai owner/score, total_count thay đổi, fallback response quá lớn và không sinh hate từ score=0.
Suite cũ tiếp tục kiểm tra quy tắc OR, raw activity, mapping, quota, export và cả hai mode.

Smoke test API thật của một user công khai: hai request ở bước identity/feedback, thu được
10 love và 1 hate, cả 11 dòng có metadata nguồn. Đây là probe một user, **không phải benchmark
toàn bộ nguồn hoặc phép đo trên VM Kaggle đang lỗi**. Không công khai dữ liệu user trong repo.

Giảm 50% request cho trường hợp một trang không bảo đảm giảm 50% thời gian end-to-end:
user nhiều trang, latency, rate limit, quét dump, lượng metadata và quota vẫn có ảnh hưởng.
Hiển thị thêm `http_requests_this_process`, `http_cache_hits_this_process`,
`representation_retries_this_process` và `response_diagnostic`; các số này reset khi child mới
khởi động, còn cursor/số feedback đã commit thì không reset.

## Phần mở rộng cần thiết kế riêng

Bulk feedback/user index, lọc thô bằng columnar scan và kho Parquet chia shard là hướng cho nguồn
toàn cầu vượt giới hạn SQLite/Kaggle. Chúng cần kiểm chứng schema, quan hệ MSID–MBID, nguồn định
danh và manifest của nhiều file; không tự thay thế quy trình hiện tại bằng những giả định đó.
Probe 1 MiB đầu feedback dump hiện tại cho thấy dòng mẫu có user_name, recording_msid, feedback,
created; không có numeric ID trong dòng mẫu. Không suy ra ID hoặc trộn ordinal dòng với user ID.

Không dùng giới hạn 50 user/tài khoản nhỏ làm bằng chứng cho thời gian quét 29.799 ứng viên.
Toàn nguồn vẫn có thể cần nhiều phiên và backend lớn hơn quota SQLite 2 GiB. Chạm quota là dừng
an toàn, không xóa raw evidence cần cho tiêu chí chỉ để tiếp tục đếm phần trăm.

Nguồn: [Feedback API — bỏ score để lấy tất cả phản hồi](https://listenbrainz.readthedocs.io/en/latest/users/api/recordings.html),
[ListenBrainz dumps](https://listenbrainz.readthedocs.io/en/latest/users/listenbrainz-dumps.html).
