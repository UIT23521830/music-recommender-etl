# Kaggle 2.6.0 — một lượt quét lịch sử chung

## Thay đổi và điều kiện dữ liệu

Bản chia lô 2.5 giữ dữ liệu tốt nhưng có thể đọc lại cùng row group cho nhiều cohort.
Bản 2.6 tách **chia dữ liệu lưu/xử lý** khỏi **chia lượt quét nguồn**:

```text
checkpoint đã thu → thu nốt user/feedback → cố định user + source
    → một cursor quét chung → immutable history Parquet Zstd
    → từng cohort local → mapping → metadata → JSONL + raw SQLite
```

Không có lượt quét dump riêng cho từng cohort. HTTP Range, metadata/footer, retry và phần
chưa commit khi gián đoạn vẫn có thể đọc lại; một lượt logic không có nghĩa mỗi byte mạng đúng một lần.
Danh sách user phải cố định trước khi quét. Thêm user ngoài tập sau đó cần backfill rõ ràng,
không được dùng lịch sử thiếu rồi đánh dấu đủ.

Giữ nguyên source ghim, policy v4 và mode của checkpoint. Không phân biệt nhạc Việt/ngôn ngữ/quốc gia.
Mode interactions không đọc/lọc tuổi, giới tính, quốc gia. Mode demographic vẫn có điều kiện công khai
đó. Dương: chính user love (score=1) **HOẶC** chính user nghe recording >500 lần sau làm sạch/mapping;
có cờ phân biệt love/frequent/both. Hoạt động user >60 ngày từ lượt đầu đến cuối toàn lịch sử nguồn,
trước lọc bài. Không yêu cầu user có tổng >500 lượt hoặc >=2 bài love. Hate score=-1 thêm nhánh riêng,
không áp >500 cho hate. Thu đủ lịch sử nguồn ghim không đồng nghĩa lịch sử live all-time hiện tại.

Nhạc và nghệ sĩ nối bằng ID xác minh được; MSID chỉ nối bằng bằng chứng không mâu thuẫn, không đoán
từ tên. Descriptor MusicBrainz có thể thiếu: available giữ null/[] và trạng thái, không sinh dữ liệu giả.

## Chạy tiếp từ bộ 6.759 user đã chuyển

1. Dừng collector cũ và giữ Output/checkpoint đã lưu. Không chạy hai VM cùng lineage.
2. Tạo/chọn **private Dataset** chứa ZIP `sharded-checkpoint-a0608e00a3d94e29bcdfbd6210f34ac9.zip`
   đã chuẩn bị từ `results (5).zip`. ZIP có khoảng 263 MiB. Đợi Dataset lưu version thành công.
   Nếu đã có checkpoint mới hơn cùng bộ thì dùng bản mới hơn, không quay về 6.759.
3. Import [notebook không nhân khẩu](../notebooks/music_single_pass_without_demographics.ipynb)
   vào **Private Notebook**, chọn CPU/None, bật Internet.
4. **Add Input** Dataset ở bước 2. Giữ FIRST_RUN=False, WITH_DEMOGRAPHICS=False, STAGE='auto'.
5. **Save Version → Save & Run All**. Không cần GPU, broker key, sửa đường dẫn JSON hay upload tương tác.
6. Log prepared phải nhận 6.759/29.799 user đã kiểm tra (nếu dùng đúng bản này), 1.527.313 love,
   18.800 hate. Cursor user đang dở được giữ. Đây là ứng viên/feedback, chưa phải user đạt cuối.
7. Giai đoạn đầu tiếp tục 23.040 user còn chờ, rồi mới quét lịch sử chung. Không thu lại user đã xong.

Notebook [có nhân khẩu](../notebooks/music_single_pass_with_demographics.ipynb) chỉ dành cho
checkpoint demographic, không dùng cho bộ interactions hiện tại. FIRST_RUN=True chỉ để chủ động
tạo bộ hoàn toàn mới khi không có Input; thiếu/sai Input khi False làm dừng, không reset bộ cũ.

## Theo dõi tiến độ

Log khoảng 10 phút/lần, có thời gian cập nhật và các trường:

| Trường | Ý nghĩa |
| --- | --- |
| phase=users | Thu nốt ứng viên, identity và feedback |
| users_checked/users_total | User đã kiểm tra sơ bộ / tập ứng viên ghim |
| loves/hates | Quan sát feedback nguồn đã lưu, gồm phần user đang dở |
| phase=global_history | Một lượt quét nguồn chung cho tập user cố định |
| global_scan_percent | Tiến độ vị trí TAR của lượt quét; không phải phần trăm cả ETL hoặc bytes tải thực |
| history_observations | Quan sát lịch sử đã commit vào Parquet; còn có thể trùng sự kiện nguồn |
| phase=local_processing | Nhập lịch sử local, mapping, lấy metadata, xuất cohort |
| worker_phase/worker_listens | Bước và số lượt sạch của worker hiện tại |
| jobs_complete | Cohort đã xuất và kiểm tra archive thành công |
| last_saved_manifest | Manifest checkpoint gần nhất; không phải file đủ dùng đứng riêng |
| dataset_complete | Chỉ true khi hết user, quét chung xong và mọi cohort đã hoàn tất |

User counter đứng yên khi quét/làm metadata là bình thường. Một cohort hoàn tất không phải toàn bộ.

## Checkpoint định kỳ và phiên tiếp theo

Dữ liệu nằm trực tiếp trong `/kaggle/working/music-single-pass-without-demographics/`:

```text
workspace/control.sqlite3          coordinator đang chạy
workspace/parts/*.feedback.bin    feedback đã thu, bất biến
workspace/history-parts/*.parquet lịch sử đã lọc, Parquet Zstd
workspace/metadata-parts/*.bin     phản hồi metadata đã xác thực, cache chung
workspace/workers/<job>/          worker local đang dở
workspace/completed/<job>.zip     dataset + raw SQLite từng cohort
checkpoints/checkpoint-<id>/SINGLE_PASS.json
checkpoints/checkpoint-<id>/control.sqlite.bin
checkpoints/checkpoint-<id>/worker.sqlite.bin  nếu có worker đang dở
checkpoints/LATEST_SINGLE_PASS.json
checkpoints/SINGLE_PASS_SESSION.json
```

Checkpoint khoảng 180 giây sau lần lưu trước, cộng thời gian backup/kiểm tra. Không nén lại toàn bộ
feedback/history ở mỗi lần: các manifest dùng chung file bất biến. Chỉ backup SQLite coordinator
và worker đang dở. Đuôi `.sqlite.bin` là gzip, tránh Kaggle tự giải nén/đổi tên khi upload Dataset.
Giữ hai snapshot sau khi snapshot mới công bố; lỗi file mới có thể thử snapshot cũ hợp lệ.

Phiên chủ động dừng sau 10 giờ và cố lưu cuối. **Kaggle phải lưu version/Output thành công mới bền
vững khi mất VM.** Không thể bảo đảm giữ công việc của phiên chưa được nền tảng lưu. Không giữ phiên
giả hay vượt hạn mức. Bấm Stop có thể cắt trước backup cuối; dùng bản Output đã lưu thành công.

Khi phiên đã lưu và chưa xong:

1. Mở Output `checkpoints/SINGLE_PASS_SESSION.json`, xem exit_code/last_error/dataset_complete.
2. Edit/new version → **Add Input → Output/version mới nhất đã lưu của notebook này**.
3. Có thể thay bước 2 bằng tải **toàn bộ Output/results.zip**, upload thành private Dataset và Add Input.
   Giữ cả `workspace/` + `checkpoints/` đúng cấu trúc. Không chỉ upload manifest, `.sqlite.bin` hay
   một thư mục checkpoint riêng: chúng tham chiếu file part dùng chung trong workspace.
4. Giữ FIRST_RUN=False, đúng mode, STAGE='auto', Save & Run All. Có thể bỏ Input cũ nếu đã gắn đủ
   Output mới nhất. Không gắn bộ khác lineage. Khôi phục xác minh hash, SQLite, policy và tham chiếu.

Checkpoint 2.5 cũ được nhập giữ mọi feedback/page cursor, completed ZIP và worker dở nếu có.
Lịch sử đã quét riêng của worker cũ vẫn giữ; nhập lịch sử chung dùng event key nên không cộng đôi.
Sau chuyển, không chạy notebook v5/v4 với checkpoint single-pass.

## Khôi phục đúng và chống trùng

- Ghi history part tạm → fsync → công bố file có ID nội dung → transaction ghi part + batch marker
  + cursor chung. File chưa có tham chiếu không được tính hoặc đưa vào snapshot.
- Buffer tối đa khoảng 16 MiB raw (một batch có thể lớn hơn tới giới hạn batch); cursor chỉ tiến khi
  quan sát được commit. Mất VM có thể đọc lại buffer chưa commit, không mất dữ liệu đã commit.
- Source batch có khóa `(member,row_group,batch)` và hash logic; replay khác dữ liệu bị từ chối.
- Worker nhập mỗi history part bằng transaction có marker; `event_key` primary key loại sự kiện trùng
  giữa part/source/worker cũ. Feedback UPSERT theo `(name,ident)` và created, giữ raw part nguồn để audit.
- Không tính >500 hay >60 ngày từ lịch sử chưa quét xong. Mapping/metadata/export chỉ chạy sau
  `global_scan_done=true`. Cohort raw và kết quả không xóa trước khi archive kiểm tra và commit.
- Metadata GET MusicBrainz/Wikidata thành công có cache bất biến dùng chung giữa cohort và phiên;
  không tải lại chỉ vì đổi worker. Lỗi HTTP/trang xác minh không được cache như metadata hợp lệ.
- Lỗi mạng có retry/cooldown; lỗi schema/policy/dump thay đổi dừng giữ checkpoint, không bỏ qua âm thầm.

## Dung lượng và phạm vi kiểm thử

Không tải toàn bộ TAR về ổ. Đọc range có kiểm tra ETag/Last-Modified, dùng batch 2.000 dòng và
Parquet lọc/nén. Không giữ tất cả lịch sử trong RAM hoặc một SQLite. Local history part được
nhóm/index theo job; worker chỉ đọc row group local có job cần, không tải dump lần nữa.

Quota bản này: workspace 14 GiB, tổng thư mục Output 18 GiB, worker state 8 GiB/SQLite 6 GiB,
coordinator 512 MiB, dự trữ ổ trống 5 GiB. Backup có scratch tạm và hai snapshot worker. Kiểm tra
theo dung lượng dùng thực tế; chạm giới hạn dừng, giữ checkpoint trước. Ngay cả Kaggle cũng không
bảo đảm chứa toàn bộ lịch sử gần 30.000 user. Nếu tổng lớn hơn quota cần kho/backend lớn hơn;
không tự xóa dữ liệu đã thu hay coi quét thiếu là hoàn tất.

Các test dùng fixture có nguồn trùng, hai cohort, nguồn không liên quan, mất VM giữa batch/import,
orphan publication, cursor, hash/tamper, sai universe/policy, snapshot fallback, cache metadata,
runner nhiều phiên và pipeline đầy đủ lịch sử→metadata→export. Báo cáo checkpoint thật đối chiếu
feedback/cursor trước và sau chuyển. Đây không phải tuyên bố đã quét xong nguồn thật hoặc đã chạy
batch trên tài khoản Kaggle người dùng. Dữ liệu người nghe/checkpoint không push GitHub công khai.
