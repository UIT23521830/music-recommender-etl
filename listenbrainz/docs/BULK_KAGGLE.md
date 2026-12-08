# Kaggle 2.7.0 — user/feedback từ dump, API bổ sung phần thiếu

## Luồng và nguồn thực tế

```text
checkpoint cũ (giữ nguyên) → feedback dump đã ghim → bảng ID từ incremental dump
    → API cho ID/feedback thiếu → cố định tập user → một lượt lịch sử chung
    → cohort local → bổ sung MSID/MBID còn thiếu → metadata nhạc/nghệ sĩ → export
```

Public PostgreSQL schema có bảng user/recording_feedback nhưng thư mục FTP kiểm tra hiện không
công bố archive đó. Bản này không giả định tải được nó. Nguồn ID thực dùng raw incremental
listen dump: mỗi dòng do nhà phát hành ghi cả user_name và numeric user_id. Chỉ giữ bằng chứng ID
cho user đang cần, không suy đoán ID từ tên. ID/name mâu thuẫn giữa nguồn hoặc đụng tài khoản khác
được giữ là conflict và quay về API xác minh.

**Incremental ở bước này không cung cấp lịch sử cho bộ huấn luyện.** Timestamp/lượt nghe của chúng
không cộng vào >500 hoặc >60 ngày. Lịch sử vẫn dùng đúng full Spark dump ghim trong checkpoint.
Không đổi source, policy, danh sách user đã frozen hoặc reset scan cursor của bản đang chạy.

Feedback chỉ nhập từ `lbdump/listens/.../data.json` (recording feedback). `recommendations/...`
là loại đánh giá khác, không chuyển rating thành love/hate. Cả score=1 và -1 được giữ;
score=0 không thành negative sampling. Source SHA256 và member/row/raw-row hash đi theo dữ liệu.

Dump ngày 7/12 đã kiểm tra có nhiều dòng `recording_msid="None"` và không có MBID. Vì vậy **bulk
không có nghĩa mọi user đều tránh API**. Cách bổ sung:

| Thiếu gì | Xử lý |
| --- | --- |
| Username/numeric ID đã có bằng chứng nhất quán | Không gọi endpoint identity |
| Chưa có ID hoặc conflict | API identity đúng user |
| Feedback dump đủ mã bài | Không phân trang feedback API của user |
| Có dòng thiếu cả MBID và MSID | API feedback metadata=false, 1.000 dòng/trang, bổ sung mã bài; raw dump không bị xóa |
| MSID còn thiếu MBID sau ghép lịch sử cùng user | Lookup chính xác theo user/MSID, tối đa 50 MSID/request |
| Lookup gọn còn thiếu | Chỉ user/score đó mới cần feedback metadata=true, 200 dòng/trang |
| Mode demographic | Vẫn cần hồ sơ công khai tuổi/giới tính/quốc gia; không bịa từ dump |

API bổ sung được ghi nguồn/thời điểm riêng. Không ghi đè score/created/primary source của dòng
dump chỉ để gắn MBID; mapping evidence nằm riêng. Raw API đã thu trước đó được giữ. Đây là các
quan sát snapshot/API có ngày riêng, không tuyên bố tất cả là một live snapshot.

## Quy tắc dữ liệu giữ nguyên

- User hoạt động >60 ngày: khoảng từ lượt đầu đến cuối **toàn lịch sử snapshot trước lọc bài**.
- Bài dương khi chính user love score=1 **HOẶC** có >500 lượt sạch/user–canonical recording.
  Có is_loved, is_high_frequency, selection_reason=love_only/high_frequency_only/both.
- Không cắt lịch sử còn 500 dòng; bài được giữ xuất đủ sự kiện hợp lệ đã quan sát. Không tạo lượt
  giả cho bài chỉ có feedback mà không thấy lịch sử trong snapshot.
- Hate score=-1 của user đạt điều kiện là nhánh riêng; không cần >500 cho hate.
- **Love và hate đều phải nối được recording và tất cả nghệ sĩ được ghi công.** Hates/feedback
  đã xác minh nối recording_mbid → recordings → artist_mbids → artists có tên hợp lệ. Lỗi join ở
  hate-audit, không xuất thành hate đã xác minh. Hate không có lượt nghe vẫn có metadata và count=0.
- Metadata policy available giữ null/[] và missing/status cho descriptor không có: genres, tags,
  duration, release date, artist country/birth date không được bịa. Nếu cần mọi descriptor đều
  khác null, phải lọc complete-case riêng và chấp nhận ít dữ liệu hơn.

## Chạy trên Kaggle

1. Dừng collector cũ và chờ Output/version đã lưu thành công. Không chạy hai collector cùng bộ.
2. **Chọn một nhánh checkpoint duy nhất**:
   - Chưa có tiến độ mới hơn bản 6.759 user: dùng ZIP bootstrap bulk đã chuẩn bị. Bản này giữ
     checkpoint cũ và đã nhập trước feedback dump; xem báo cáo đi kèm để biết số dòng chính xác.
   - Đã chạy tiếp và có Output mới hơn: dùng **toàn bộ Output mới nhất đó**, không quay về bootstrap
     6.759 user. Notebook tự nhập tiếp phần bulk cần thiết. Không gắn bootstrap cùng nhánh Output khác.
   - Sharded ZIP 2.5 đã chuyển cũng được nhận. Không dùng results (5).zip SQLite 2 GiB chưa chuyển.
3. Upload ZIP/Output thành **Dataset Private** và đợi version sẵn sàng; hoặc Add Input trực tiếp
   Output/version đã lưu của notebook trước. Giữ nguyên cây workspace/ + checkpoints/.
4. Import [notebook không nhân khẩu](../notebooks/music_bulk_without_demographics.ipynb), đặt Private,
   chọn **CPU/None**, bật **Internet**, rồi **Add Input** ở bước 3.
5. Giữ FIRST_RUN=False, WITH_DEMOGRAPHICS=False, STAGE='auto'. Các lệnh prepare/run đã bật bulk=True.
6. **Save Version → Save & Run All**. Không sửa INPUTS thành một file JSON. Không cần GPU/broker key.

Notebook [có nhân khẩu](../notebooks/music_bulk_with_demographics.ipynb) chỉ dùng cho checkpoint
demographic, không trộn với interactions. FIRST_RUN=True dành riêng cho bộ hoàn toàn mới không có
checkpoint. Input thiếu/sai khi False làm dừng, không tự khởi tạo lại.

Nếu lịch sử/user universe đã frozen ở checkpoint trước, bản mới tiếp tục nguyên universe đó;
không thêm user/feedback vào một lượt scan đã đi qua dữ liệu của họ. Các user/cohort hoàn tất,
raw API, archive cũ và cursor của user đang phân trang API đều giữ nguyên. User đang dở API
tiếp tục đúng phương pháp/cursor cũ, không bị đổi sang dump giữa chừng.

## Tiến độ

| Phase/trường | Nghĩa |
| --- | --- |
| bulk_discovery | Chọn và ghim nguồn công khai phù hợp, có giới hạn tải |
| bulk_download | Đang tải một archive; bulk_download_bytes/bulk_source_bytes là của archive đó |
| bulk_feedback | Nhập recording feedback đã kiểm checksum thành Parquet |
| bulk_identities | Đọc bằng chứng username/ID, không nhập lịch sử incremental |
| bulk_feedback_observations | Số dòng dump raw đã nhập, có thể trùng quan sát API; chưa phải cặp unique |
| bulk_verified_identities | Bằng chứng ID không conflict đã thu; không phải user đạt cuối |
| users | Chốt identity/feedback hoặc gọi API phần thiếu; users_checked tăng |
| global_history | Một lượt quét lịch sử chung, global_scan_percent theo vị trí TAR |
| local_processing / worker_phase | Nhập local, mapping, recordings/artists và export cohort |
| jobs_complete | Cohort đã xuất archive kiểm tra thành công |
| dataset_complete=true | Hết user, quét chung xong và mọi cohort đã hoàn tất |

users_checked có thể đứng yên khi tải/nhập dump hoặc xử lý metadata. loves/hates và tổng feedback
là quan sát nguồn raw, không phải số bài unique sau dedup/canonicalization. Xem last_error để phân
biệt đang làm việc, chờ nguồn và lỗi; không chỉ nhìn scan_percent trong phase users.

## Checkpoint và lần chạy sau

Backup khoảng 180 giây sau lần lưu trước cộng thời gian backup, log 600 giây, phiên chủ động 10 giờ.
Manifest bulk dùng `listenbrainz-single-pass/v2` để notebook 2.6 cũ không bỏ sót bulk data. Đọc được
checkpoint single-pass v1 và sharded ZIP cũ nhưng không downgrade checkpoint bulk về notebook cũ.

Output nằm trong `/kaggle/working/music-bulk-without-demographics/`:

```text
workspace/control.sqlite3           user, cursor, source registry, identity proof, index
workspace/parts/                    feedback API cũ/mới, bất biến
workspace/bulk-feedback/            feedback dump Parquet Zstd, bất biến
workspace/bulk-sources/             chunk nén nguồn đang tải/nhập, chỉ tạm thời
workspace/history-parts/            lịch sử snapshot đã lọc, Parquet Zstd
workspace/metadata-parts/           metadata cache chung đã xác thực
workspace/workers/                  raw SQLite worker dở
workspace/completed/job-....job.bin ZIP payload: dataset/ + raw/state.sqlite3 từng cohort
checkpoints/checkpoint-.../SINGLE_PASS.json
checkpoints/checkpoint-.../control.sqlite.bin
checkpoints/checkpoint-.../worker.sqlite.bin  nếu có
checkpoints/LATEST_SINGLE_PASS.json
checkpoints/SINGLE_PASS_SESSION.json
```

Mỗi lần lưu không ZIP lại toàn bộ dataset. Manifest dùng chung file bất biến; chỉ backup SQLite.
Archive cohort mới mang đuôi `.job.bin` nhưng nội dung là ZIP; dùng Python zipfile hoặc tạo bản sao
đổi đuôi `.zip` để xem, không đổi tên file gốc trong Output. Đuôi này tránh Kaggle tự unpack archive
bên trong khi upload Dataset. Archive `.zip` của checkpoint cũ được giữ nguyên; nếu còn các archive
cũ đó, ưu tiên Add Input Output/version trực tiếp để không bị nền tảng đổi cấu trúc khi upload lại.
Tải nguồn theo chunk 4 MiB: file công bố và cursor tải commit cùng nhau. VM mất giữa tải vẫn có
chunk đã commit trong Output checkpoint. Nguồn nén xử lý lại từ đầu file local để đến row cursor
nếu cần, nhưng không tải lại phần đã có. Cursor import, part/index và bộ đếm commit chung.

Kết thúc phiên → chờ Kaggle lưu version/Output thành công. Xem SINGLE_PASS_SESSION.json. Nếu chưa
complete: Add Input **toàn bộ Output/version mới nhất**, hoặc tải toàn bộ Output ZIP và tạo private
Dataset, giữ FIRST_RUN=False và cùng mode, Save & Run All. ZIP `single-pass-output-*.zip`/results*.zip
được nhận ngay cả khi Kaggle không tự giải nén; chỉ JSON/SQLite backup riêng không đủ.

Chỉ Output/version được nền tảng lưu thành công là bền vững khi VM bị xóa. Nhấn Stop có thể cắt
trước backup cuối. Không giữ phiên giả hoặc vượt hạn mức. Không tự merge hai nhánh checkpoint.

## Dung lượng, nhiều luồng và kiểm thử

Nguồn ID mặc định tối đa hai archive hữu ích, mỗi file <=1 GiB, tổng <=1.5 GiB; feedback <=256 MiB.
Archive lớn hơn bị bỏ qua để API xử lý phần ID thiếu; không tự tăng quota tải. Sau nhập và khi
cả hai snapshot giữ lại không còn tham chiếu, chỉ chunk nguồn tạm được dọn. Raw dữ liệu đã nhập
và dấu vết URL/validator/SHA256/member/row vẫn giữ. Không xóa raw để ép vừa ổ.

Workspace 14 GiB, tổng Output 18 GiB, coordinator bulk 1 GiB, worker SQLite 6 GiB/state 8 GiB,
dự trữ ổ 5 GiB. Chạm giới hạn dừng giữ bản trước. Toàn bộ lịch sử toàn cầu có thể cần backend lớn
hơn, không có bảo đảm mọi dữ liệu đều vừa một Output Kaggle.

Một runner dùng một API scheduler/HTTP client và một writer SQLite. Có thể tận dụng CPU local
cho Parquet/Zstd, kiểm hash và các tác vụ độc lập; không nhân quota bằng nhiều Session/client/token,
không chạy nhiều notebook cùng lineage rồi chọn ZIP mới hơn để gộp. Tuân theo rate headers,
Retry-After và cooldown khi nguồn lỗi/xác minh. Không đổi IP/proxy để né giới hạn.

Test gồm source checksum, phân biệt recording/recommendation feedback, raw field/score/timestamp,
identity conflict, API chỉ phần thiếu, download/import giữa hai VM, orphan publication, replay
không duplicate, source cleanup giữ hai snapshot, chống downgrade, hate thiếu nghệ sĩ, cả hai nhánh
love/hate nối đầy đủ bảng metadata, và pipeline nhiều phiên không quét lại lịch sử. Kiểm thử thật
giữ nguyên checkpoint cũ và kiểm toàn dump feedback; không phải tuyên bố đã quét xong lịch sử
thật hoặc chạy batch trên tài khoản Kaggle của người dùng. Thời gian/tỷ lệ tránh API phải đo thực tế.

Nguồn: [API feedback](https://listenbrainz.readthedocs.io/en/latest/users/api/recordings.html),
[dump feedback publisher](https://github.com/metabrainz/listenbrainz-server/blob/master/listenbrainz/dumps/exporter.py),
[raw listen format](https://github.com/metabrainz/listenbrainz-server/blob/master/listenbrainz/listen.py),
[rate limits](https://listenbrainz.readthedocs.io/en/latest/users/api/index.html#rate-limiting).
