# Tiếp tục checkpoint để lấy 5.000 user đủ metadata

Áp dụng release 2.10.0, ngày 10/12/2026. Đây là derivation mới trên bằng chứng cũ,
không sửa policy thu nguồn hoặc mở lại từ đầu. Mục tiêu là **5.000 user đã xác minh**,
không phải 5.000 ứng viên; khả năng đạt phụ thuộc dữ liệu nguồn thực tế.

## Thay đổi 2.10

Notebook mới bật `rich=True`, ngưỡng >=1.000 lượt sạch, >=20 bài khác nhau và >=1 love đã xác minh. `UPGRADE_LEGACY_QUALITY=True` giữ toàn bộ raw/source/cursor/archive cũ và tạo chỉ mục kết quả mới, không cộng user đạt luật 2.9 vào số đạt luật mới. Archive mới có hậu tố `.rich-v1.quality.bin`.

Metadata nghệ sĩ dùng dump chính thức và Wikidata theo lô. Xem [nguồn, dung lượng và phục hồi](ARTIST_DUMP_RICH.md). Metadata bài hát vẫn dùng API/cache.

## Bắt đầu trên Kaggle

1. Dừng collector cũ và chờ Kaggle lưu version/Output thành công. Chọn Output mới nhất có
   tiến độ thật đã lưu, không dùng lại bootstrap 6.759 user. Không lấy log mới hơn làm bằng
   chứng rằng một Output cũ đã có dữ liệu đó.
2. Import `music_quality_5000_without_demographics.ipynb`. Chọn Private, CPU/None, bật Internet.
   Bản with_demographics chỉ dành cho checkpoint đã thu ở mode demographic. Không đổi mode
   để mở checkpoint khác; nhân khẩu user không bắt buộc ở bản without.
3. Add Input **toàn bộ Output mới nhất** và mọi Output cũ chứa payload còn được tham chiếu.
   Có thể Add Input dưới dạng Notebook Output; không cần tải về máy hay tạo Dataset mới.
   Nếu dùng private Dataset, giữ nguyên toàn bộ cây thư mục. JSON/SQLite backup đơn lẻ không đủ.
   V3/v4 dạng ZIP chưa giải nén không được tự bỏ qua để chọn checkpoint cũ hơn.
4. Không phải chỉnh cell. `TARGET_USERS=5000`, `MIN_COMPLETE_LISTENED_TRACKS=20` mặc định.
   Save Version → Save & Run All. Notebook ghim code tag v2.10.0; không lấy main đang thay đổi.
5. Trong log prepare, đối chiếu users_checked, feedback_observations, history_observations,
   source, lineage với Output cũ. Chuyển v1/v2/v3 sang transport v4 giữ nguyên cursor và raw;
   worker cũ không bị ghi đè, worker chất lượng có namespace riêng.
6. Mỗi phiên tối đa 10 giờ hoặc dừng sớm khi đủ mục tiêu/gần ngân sách ổ. Chờ lưu Output xong.
   Nếu chưa đủ: tạo notebook phần kế từ cùng mẫu, giữ các Input cũ và thêm Output mới. Đặt tên
   riêng quality-part-001, quality-part-002… để không thay mất version chứa dữ liệu phụ thuộc.

Checkpoint khoảng 180 giây sau lần lưu trước cộng thời gian backup; log 600 giây. Đây không
phải dịch vụ upload checkpoint bên ngoài: VM bị mất trước khi Kaggle lưu Output có thể mất
phần chưa được lưu. Dừng thông thường cố lưu lần cuối; phải kiểm tra version thành công.

## Luồng xử lý và điều kiện

Thu nốt candidate/API cursor cũ nếu còn → frozen universe giữ nguyên → lập chỉ mục hai cột
user_id/listened_at toàn pinned source → đọc event tiếp từ cursor cũ → đóng lịch sử user khi
đã qua file CUỐI và khớp số quan sát/đầu-cuối → mapping/metadata từ cache/API → lọc cuối →
archive kiểm checksum → tăng số user accepted. Không quét event riêng cho từng user/lô.

**Đã kiểm tra mẫu thật: cùng user có thể xuất hiện ở nhiều file Spark và ID không sắp tăng.**
Không suy diễn rằng hết một file là đủ lịch sử. Lượt chỉ mục đọc cột gọn, lấy file cuối, tổng
quan sát và min/max timestamp mỗi user, có cursor/transaction riêng theo member. Sau khi
chỉ mục xong, chỉ chốt user khi cursor event đã qua file cuối và số quan sát/phạm vi thời gian
khớp chỉ mục. User trong member còn đọc dở hoặc chưa tới file cuối chưa được chốt. Nếu lượt
quét event cũ đã hoàn tất toàn bộ, dùng chứng cứ đó trực tiếp, không đọc chỉ mục nguồn lại.

Điều này thêm một lượt đọc projection (không phải đọc lại toàn bộ cột bài/metadata); ưu tiên
độ đúng thay vì giả định đủ lịch sử. Thời gian/network còn tùy layout; không cam kết nhanh hơn
mọi tình huống. Chỉ mục và raw cursor độc lập nên ngắt vẫn chạy tiếp, không bỏ dữ liệu cũ.
Không phải đợi toàn lượt event nếu đã có user đủ; nếu file cuối của họ gần cuối TAR vẫn phải
đọc đến đó. [Tài liệu dump](https://listenbrainz.readthedocs.io/en/latest/users/listenbrainz-dumps.html)
và [writer upstream tham khảo](https://github.com/metabrainz/listenbrainz-server/blob/4674a186e6a4b3c666b6d69467feefa2ac10dd9c/listenbrainz/listenstore/dump_listenstore.py)
không thay thế kiểm tra chính artifact đang ghim.

Universe hiện tại là tập user đã đóng băng từ checkpoint (ví dụ29.799 ứng viên), không tự
mở rộng toàn bộ tài khoản ListenBrainz trong lúc resume. Dữ liệu mỗi user có phạm vi snapshot
đã ghim; không gán nhãn all-time live hoặc ghép thêm API history vào count của snapshot.

Ưu tiên user 100–20.000 quan sát và tỷ lệ MBID cao; user >50.000 quan sát được xử lý khi
nguồn kết thúc nếu chưa đủ mục tiêu. Đây là ưu tiên chi phí, không phải điều kiện loại vĩnh
viễn hoặc mẫu ngẫu nhiên đại diện. Không tuyên bố thứ tự file là thứ tự user chất lượng.

User accepted khi lịch sử đầy đủ trong snapshot, `last-first >60*86400` tính từ toàn bộ
lượt nghe trước lọc kể cả chưa map, và có >=1.000 lượt nghe sạch, >=20 recording đã nghe đạt kiểm tra, >=1 love đủ trường đã xác minh.
Số đếm lấy từ event sạch đã dedup và mapping, không dùng tổng API hoặc cờ audit để thay thế.
Hate không bắt buộc từng user. Sau khi đã tạo derivation, thay quy tắc phải tạo bản riêng,
không âm thầm trộn kết quả. Target có thể tăng; không thay universe/source giữa lượt quét.

Giữ mọi bài đủ metadata đã nghe, kể cả một lượt và chưa feedback. Đồng thời giữ love/hate
có metadata đầy đủ dù snapshot không có lượt nghe tương ứng; listen_count=0 có nghĩa không
quan sát lượt trong snapshot, không tự tạo event. >500 là cờ, không lọc bài hoặc cắt 500 lượt.

## Các trường và cách nối

| Nhóm | Trường bắt buộc ở bảng verified |
| --- | --- |
| Listening History | user_id, recording_mbid, listened_at (Unix seconds UTC), track_name, artist_name, release_name, recording_msid |
| User Feedback | user_id, recording_mbid, score (1 love, -1 hate), created (Unix seconds UTC), recording_msid |
| Recording | recording_mbid, title, artist_credit, artist_mbids, genres, tags, release_date, duration_ms, release_mbid, release_name |
| Artist | artist_mbid, name, type, country, area, genres, tags; aliases list và life_span object; trường tiểu sử áp dụng theo type |

Person cần gender và birth_date; Group/Choir/Orchestra cần formed_date. Giới tính/ngày sinh
không áp dụng cho nhóm có field_applicability, không giả giá trị. aliases=[] là không có
alias trên nguồn và hợp lệ. Ngày năm/tháng thật hợp lệ với precision, không điền ngày giả.
Country nghệ sĩ là khu vực chính theo MusicBrainz, không xác nhận quốc tịch hay ngôn ngữ nhạc.
Không lấy nhãn/tag recording từ artist để lấp chỗ trống. Thiếu genres/tags sẽ không đạt strict.
`quality_metadata_complete` dùng hợp đồng mới; `metadata_complete/missing_fields` cũ có thể
đòi ngày đủ chính xác đến ngày, nên không dùng cờ cũ để kết luận quality derivation.

`listens.recording_mbid` và `feedback.recording_mbid` nối `recordings.recording_mbid`;
`recordings.artist_mbids[]` nối tất cả `artists.artist_mbid`. MBID nguồn/canonical redirect
được lưu; chỉ nối MSID duy nhất cùng user hoặc lookup có bằng chứng, không đoán tên.
Listen kiểm tên chuẩn hóa và source artist MBIDs nếu có; release phải có quan hệ thật với
recording. Ngày release là của release được chọn, không khẳng định bản phát hành đầu tiên.

| Cờ interactions | Định nghĩa |
| --- | --- |
| is_loved | Quan sát score=1 thật của user với recording |
| is_hated | Quan sát score=-1 thật của user với recording |
| is_high_frequency | User nghe recording >500 lần sau dedup/mapping và đủ trường listen |
| no_feedback_observed | Không quan sát love/hate cho cặp trong các nguồn thu; không phải score=0 |

Các cờ độc lập: love và hate có thể đều true nếu quan sát ở thời điểm khác nhau. Feedback
giữ timestamp thật, không giả rằng trạng thái hiện tại áp dụng tại thời điểm listen. Love/hate
có MBID/score thật nhưng thiếu MSID vẫn làm cờ true, dòng nằm feedback-audit thay vì bảng
feedback verified. Không ép thành unrated hoặc tạo MSID. Nguồn feedback/API có thời điểm
khác pinned listen snapshot; không mô tả là một snapshot live đồng nhất.

## Output, kiểm chứng và dung lượng

`workspace/quality-completed/user-<id>.quality.bin` là ZIP payload, gồm:

- `dataset/users,listens,feedback,interactions,recordings,artists.jsonl`: bảng đạt kiểm tra.
- `dataset/listen-audit,feedback-audit,metadata-audit.jsonl`: lý do thiếu/loại; không phải dữ liệu verified.
- `dataset/manifest.json`, README: hợp đồng, nguồn, số dòng, SHA256 và chú giải.
- `raw/state.sqlite3`, `raw/RETENTION.json`, README: bằng chứng trước lọc, kể cả bài thiếu.
- `QUALITY_USER.json`: owner/lineage/contract và checksum để phục hồi nếu publish trước commit bị ngắt.

`checkpoints/QUALITY_DATASET.json` liệt kê archive accepted. Kết quả cũ ở completed/ vẫn giữ
nhưng không tự tính vào bộ mới. Chỉ đọc accepted để tổng hợp; dedup catalog bằng MBID, event
bằng event_key. Không cộng lại raw source observations như lượt sạch. File .bin tránh Kaggle
tự giải nén archive nội bộ; không đổi tên trong Output để resume.

Manifest v4 liệt kê local files + external_files và active quality worker riêng. Thiếu Input,
checksum sai hoặc policy khác thì dừng, không lùi cursor. Chỉ mục part, import worker và
event primary key chống trùng khi chạy lại; publish nguyên tử + checksum chống nửa archive.
Dữ liệu source thiếu không bị xóa khi filter; giữ raw parts để mở rộng/lọc lại.

Input bất biến đọc tại chỗ, Output chỉ phần mới. Soft workspace 12 GB decimal, hard 13 GB,
Output 18 GB, dự trữ 5 GiB; SQLite mỗi user <=6 GiB, state <=8 GiB. Chạm giới hạn riêng của
user cực lớn cần backend lớn hơn; không tự cắt lịch sử. Không đủ toàn bộ dữ liệu trên một
Output là bình thường; giữ chuỗi phần. Metadata cache dùng chung và bền qua checkpoint;
API giữ pacing, không tạo nhiều client để nhân quota. Không có cam kết tốc độ hay đủ 5.000
trước khi đo tỷ lệ đạt trên snapshot thật.

## Tiến độ và lỗi

- quality_users_accepted/quality_target và quality_percent: tiến độ mục tiêu.
- quality_user_statuses: observed (file dở), ready, processing, accepted, rejected_activity/metadata.
- users_checked/users_total: tiến độ candidate cũ; không phải user cuối.
- source_index_percent/source_index_complete: lượt đọc nhẹ hai cột và checkpoint riêng.
- global_scan_percent: vị trí lượt đọc event trong TAR; có thể dừng dưới100% khi đủ mục tiêu.
- recordings_checked/artists_checked: metadata của worker hiện tại, không phải tổng toàn dataset.
- target_reached/dataset_complete=true: đủ mục tiêu; source_scan_complete riêng biệt.
- source_exhausted_below_target: đã hết nguồn, báo số thật. paused/rollover_required: tiếp tục phần sau.
- last_error: nguyên nhân dừng; lỗi transient có cooldown/retry. Không tự bỏ qua dữ liệu lỗi để báo xong.

Kiểm thử tự động dùng fixtures offline để đo các bất biến, không giả là đã thu đủ user thật.
Không công bố người dùng/raw checkpoint lên repo công khai; repo chỉ chứa code, docs và fixture giả.
