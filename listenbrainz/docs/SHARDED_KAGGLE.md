# Chia lô 2.5.0: chuyển checkpoint đầy và chạy tiếp trên Kaggle

## Bạn đang có gì và cần tải gì lên Kaggle?

Checkpoint nguồn `results (5).zip` có 6.759/29.799 ứng viên đã hoàn tất, 1.527.313 love và
18.800 hate đã commit (gồm phần user đang dở), chưa có lịch sử nghe/metadata. SQLite gần 2 GiB
nên dừng capacity. Bản chia lô không thay điều kiện: đây vẫn là policy v4 của cùng nguồn dump.

Chỉ dùng **ZIP mới `sharded-checkpoint-<id>.zip` trong thư mục KAGGLE_UPLOAD của gói chuyển đổi**.
Không dùng ZIP cũ `checkpoint-latest.zip`, `results (5).zip`, file JSON riêng hoặc workspace local.
File `MIGRATION.json`/báo cáo chuyển đổi mô tả số dòng, checksum và cursor đã giữ.
Không đưa checkpoint, file parts, username hoặc dữ liệu người nghe vào GitHub công khai.

## Cấu trúc và thứ tự mới

```text
control.sqlite3          danh sách user, nguồn ghim, cursor trang, job và chỉ mục dump
parts/<hash>.feedback.bin feedback JSONL nén gzip, bất biến, có hash và chủ sở hữu
workers/<job>/           một lô đang xử lý: feedback → lịch sử → metadata → export
completed/<job>.zip      kết quả lô + raw SQLite để lọc lại
```

Feedback không còn dồn toàn bộ vào một SQLite. Mỗi part tối đa khoảng 16 MiB giải nén;
một lô thường tối đa 20 user hoặc 32 MiB feedback thô (một user lớn vẫn được giữ nguyên trong
lô riêng, nhiều part). Coordinator có giới hạn 512 MiB; không chứa toàn bộ raw feedback.
Đuôi .bin giữ Kaggle không tự giải nén từng gzip và đổi tên part; không đổi tên part khi upload.
Các cột SQL gốc, chuỗi JSON/provenance và cursor được chuyển nguyên giá trị, không đoán metadata.

`auto` xử lý một lô đã sẵn sàng, thu tối đa 20 ứng viên mới, niêm phong lô tiếp, lặp lại. Không
chờ hết 29.799 user mới quét lịch sử. Đây là xen kẽ lô trong một runner; **không phải hai notebook
chia sẻ SQLite đang ghi**. Mỗi lô giữ đủ lịch sử nguồn đã ghim cho user của nó trước khi tính
>500 lượt hoặc >60 ngày. Không tính ngưỡng trên một mảnh lịch sử hoặc cửa sổ gần đây.

Phần dump có phạm vi user được ghi lại và dùng ở các lô tiếp. Nếu tất cả row-group có min/max
không giao user của lô thì bỏ qua member không đọc lại footer/dữ liệu qua mạng. Chỉ mục gắn với
đúng source URL/kích thước/validator. Dữ liệu của các user trong cùng row-group vẫn có thể bị
đọc lại cho nhiều lô; không cam kết quét mạng đúng một lần hay tốc độ nhân số lô.

## Các bước chạy tiếp từ checkpoint đã chuyển

1. Kaggle → tạo **New Dataset**, upload `sharded-checkpoint-....zip` đã chuẩn bị, chọn **Private**.
   Đợi Dataset tạo/lưu version thành công. Giữ nguyên tên ZIP và cấu trúc bên trong.
2. Tạo **Notebook Private** → **File → Import Notebook**:
   - [Không nhân khẩu học](../notebooks/music_sharded_without_demographics.ipynb) cho bộ hiện tại.
   - [Có nhân khẩu học](../notebooks/music_sharded_with_demographics.ipynb) chỉ cho checkpoint
     thuộc mode demographic. Không dùng file này với checkpoint interactions vừa chuyển.
3. Settings → **CPU / None**, bật **Internet**. Không cần GPU hay key broker.
4. **Add Input** Dataset private ở bước 1. Không sửa INPUTS thành đường dẫn riêng tới JSON.
5. Giữ **FIRST_RUN=False**, **WITH_DEMOGRAPHICS=False**, **STAGE='auto'** cho bộ hiện tại.
6. **Save Version → Save & Run All**. Không chạy thêm collector ở phiên Edit hoặc tài khoản thứ hai.
   Log chuẩn bị phải ghi `restored_verified_sharded_checkpoint` và số ứng viên đã chuyển, không phải 0.
7. Theo dõi log khoảng 10 phút/lần. `worker_phase=listens/recordings/artists/complete` là bước của lô;
   `jobs_complete` tăng khi một lô đã xuất, còn `users_checked` tăng khi xử lý thêm ứng viên.

Không cần chạy lại 6.759 user. User đang dở tiếp tục đúng cursor cũ. Quan sát đã commit của user
đó được giữ trong part; user chỉ được niêm phong khi đã hoàn tất feedback. Dòng trùng khóa nguồn
ở trang API khác nhau được giữ làm bằng chứng, nhưng worker gộp theo `(name, ident)`, ưu tiên
created mới hơn. Lượt nghe vẫn dedup theo event key; không cộng duplicate khi resume.

## Lần chạy tiếp theo khi hết giờ hoặc bị ngắt

1. Chờ Kaggle lưu version/Output thành công. Mở `music-sharded-without-demographics/checkpoints/`.
2. Xem **SHARDED_SESSION.json**: exit_code, last_error, dataset_complete, last_saved_file.
3. Xem **LATEST_SHARDED.json** và lấy đúng ZIP ở trường `file`; không đoán theo tên UUID.
   Có hai generation sau khi checkpoint mới đã kiểm tra xong, có thể mang bản trước làm dự phòng.
4. Tạo version mới của private Dataset với ZIP mới nhất → Add Input **đúng version mới** vào
   notebook → giữ FIRST_RUN=False → Save & Run All. Chỉ gắn Input cùng lineage.

ZIP mới tự chứa phần cần để tiếp tục, không phụ thuộc ZIP cũ của lần trước. Khôi phục kiểm tra
hash từng file, SQLite, source policy, tham chiếu các part và lô đã hoàn tất. Bản mới hỏng sẽ thử
bản trước. Input sai/thiếu không làm notebook reset. Nếu Kaggle đã giải nén ZIP, notebook nhận
thư mục có SHARDED.json và các file đúng cấu trúc/hash. Không dùng notebook v4 cho format mới.

## Dừng, tự lưu và dung lượng

- Mỗi trang API: ghi part tạm → kiểm tra → công bố part → commit tham chiếu + cursor trong một
  transaction. Ngắt trước commit có thể để lại file chưa tham chiếu; nó không được tính là dữ liệu
  đã xử lý hoặc đưa vào checkpoint. Retry cùng nội dung dùng cùng hash, không tạo thêm part trùng.
- Checkpoint định kỳ **180 giây sau lần lưu trước**, cộng thời gian copy/nén/kiểm tra. ZIP chứa
  coordinator đã backup, immutable part đã commit, kết quả lô hoàn thành và SQLite của worker dở.
- Khi lô xong, archive kết quả được kiểm tra trước khi coordinator đánh dấu complete. Raw worker
  chỉ được dọn khi bản archive đã có đầy đủ dữ liệu. Lỗi ngay sau công bố archive được khôi phục
  bằng xác minh archive, không xuất nhân đôi lô.
- Kết thúc chủ động sau 10 giờ; cố lưu checkpoint cuối. Nhấn Stop ở Kaggle có thể kết thúc kernel
  trước bước cuối; chỉ dùng checkpoint đã có trong **Output/version lưu thành công**. Checkpoint
  trong VM đang chạy chưa phải bản lưu bền vững khi nền tảng xóa VM.
- Dự trữ ổ 5 GiB, workspace 12 GiB, coordinator 512 MiB, mỗi worker SQLite 2 GiB và state 4 GiB,
  một ZIP checkpoint tối đa 5 GiB; có scratch khi backup. Chạm quota thì dừng giữ bản trước.
  Không có bảo đảm dữ liệu toàn cầu vô hạn vừa trong một VM. Một user/lô lịch sử quá lớn có thể
  vẫn chạm quota worker; cần chia cohort nhỏ hơn hoặc backend lớn hơn, không cắt lịch sử làm sai ngưỡng.
- Tổng kết quả/raw cũng tăng dần. Nếu tổng vượt quota, cần kế hoạch tách kho Output hoặc chuyển
  backend; không xóa các part/raw đã thu chỉ để tiếp tục. Gói chuyển đổi không xóa ZIP nguồn local.

## Chọn stage và chạy nhiều notebook

- `auto` khuyên dùng, một checkpoint tiếp nối duy nhất, xen kẽ thu thêm user và xử lý lô.
- `users`: chỉ thu thêm ứng viên/feedback và niêm phong lô, không quét lịch sử.
- `process`: chỉ lịch sử/metadata của các lô có sẵn trong checkpoint đã gắn, không thu thêm user.

Các stage có thể chạy lần lượt bằng cùng notebook/checkpoint. **Bản này chưa tự merge nhánh
producer/consumer từ hai VM chạy cùng lúc.** Nếu tự chạy hai nhánh rồi lấy ZIP mới hơn, có thể
bỏ mất tiến độ riêng của nhánh kia. Không dùng hai tài khoản để chạy cùng lineage song song.
Thiết kế nhiều worker phân công job không giao nhau cần registry/storage chung; chưa có trong bản này.

## Đọc kết quả và kiểm tra

Trong ZIP checkpoint có `completed/job-....zip`. Mỗi ZIP lô gồm:

- `dataset/`: 12 bảng JSONL, README và manifest của policy love/hate v4.
- `raw/state.sqlite3`: lịch sử đầy đủ đã thu cho cohort, feedback đã gộp khóa, metadata và nguồn.
- `JOB.json`: lineage, user thuộc lô, input part, hash raw và phạm vi hoàn thành.

`dataset/users` là user đạt tiêu chí cuối, có thể ít hơn ứng viên đầu vào. `preferences/listens`
là nhánh dương; `feedback` có cả score=1/-1; `hates/listens-hated` là âm; hate-audit giữ cả mapping
thất bại. available giữ null/[] khi thiếu descriptor; không bịa trường. Manifest ghi
`global_collection_complete=false`: hoàn thành một lô không phải hoàn thành cả nguồn.

User được gán một job duy nhất trong coordinator. recordings/artists có thể xuất hiện ở nhiều
job: khi gộp catalog dùng MBID và giữ provenance từng quan sát, không cộng số bài đơn giản.
Các raw part và raw SQLite là dữ liệu/bằng chứng, không nối cộng thêm vào bảng đã lọc để huấn luyện.

Test gồm chuyển đổi từng giá trị SQL/raw JSON, cursor dở, mất VM giữa trang API và giữa batch
lịch sử, chạy lặp không duplicate, file hỏng/path traversal, sai policy, inventory pruning và
pipeline đầy đủ lịch sử → metadata → export. Fixture/CI không chứng minh đã quét xong nguồn thật
hoặc chạy batch trên tài khoản Kaggle của bạn. Dữ liệu riêng chỉ lưu local/private Dataset, không push GitHub.
