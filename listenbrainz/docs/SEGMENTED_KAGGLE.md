# Kaggle 2.8 — checkpoint liên tục, dữ liệu nằm trên nhiều Output

Bản này thay cách lưu, không thay nguồn ghim, tập user hoặc điều kiện của checkpoint cũ.
Đọc dữ liệu bất biến ngay trên Input; chỉ SQLite điều phối/worker đang làm và phần mới được
ghi vào `/kaggle/working`. Không sao chép lại toàn bộ lịch sử mỗi phiên. Không tải nguyên TAR.

## Cần dùng checkpoint cũ không?

**Có, dùng toàn bộ Output mới nhất đã lưu thành công.** Với bộ đang chạy gần 30.000 user,
không dùng lại bootstrap 6.759 user hoặc results cũ hơn. Bản ghi tiến độ trong chat không
thay thế được file checkpoint. Không cần tải Output về máy nếu gắn trực tiếp Notebook Output.

Trước chuyển: dừng collector cũ bình thường; chờ bước cuối và Kaggle lưu version/Output xong.
Ghi lại `users_checked`, `feedback_observations`, `history_observations`, `last_saved_manifest`.
Không chạy collector cũ và mới cùng lineage. Không đổi `policy`, nguồn dump hay danh sách user.

## Lần đầu chuyển từ 2.7

1. Upload `music_segmented_without_demographics.ipynb` lên một notebook Kaggle **Private**.
   Bản có nhân khẩu dùng file `with_demographics`, không trộn hai mode/checkpoint.
2. CPU/None, Internet ON. Add Input: **toàn bộ Output mới nhất của notebook cũ**.
   Trong Input phải có `checkpoints/checkpoint-.../SINGLE_PASS.json`, SQLite `.bin` và
   `workspace/` với các payload được manifest liệt kê. Không chỉ thêm file notebook `.ipynb`.
3. Giữ `FIRST_RUN=False`, `STAGE='auto'`. Save Version → Save & Run All.
4. Dòng `ready` có `action=restored_segmented_checkpoint`, `storage_layout=segmented-inputs/v1`.
   Đối chiếu ba số đã ghi ở trên. Payload Input có thể lớn nhưng `local_workspace_bytes` nhỏ hơn
   rõ vì không copy dữ liệu cũ. Chỉ phần SQLite đang làm được giải nén.
5. Lịch sử quét tiếp từ member/row-group/batch đã commit. Có thể đọc lại đầu row group hoặc
   buffer chưa commit để khôi phục decoder; không quét từ đầu toàn TAR và không ghi trùng batch.

Nếu chỉ có ZIP legacy, notebook vẫn có đường tương thích giải nén an toàn, có thể tốn dung lượng
lúc chuyển. **Ưu tiên Input đã bung của Notebook Output** để sử dụng mount ngay lần đầu.
ZIP chứa checkpoint v3 nhiều Output không phải gói độc lập; không coi ZIP mới nhất là toàn dữ liệu.

## Lưu nhiều Output qua các phiên

Ví dụ:

| Phần | Input gắn vào | Output mới chứa |
| --- | --- | --- |
| 001 | Output 2.7 đã có | Cursor/SQLite mới + phần dữ liệu mới 001 |
| 002 | Output 2.7 + Output 001 | Cursor/SQLite mới + phần mới 002 |
| 003 | Output 2.7 + Output 001 + Output 002 | Cursor/SQLite mới + phần mới 003 |

**Dùng notebook riêng cho mỗi phần**, ví dụ `music-part-001`, `music-part-002`, ... bằng cách
tạo/copy notebook mẫu, rồi gắn các Notebook Output trước làm Input. Không giả định có thể gắn
nhiều version cùng tên notebook thành các Input khác nhau; cũng không thay version cũ rồi xóa
phần cũ chứa dữ liệu. Giữ các Output Private. Một phần là một nguồn bất biến, không phải một
nhánh thu song song. Không tự merge hai collector chạy chồng nhau.

Checkpoint mới `SINGLE_PASS.json` v3 có:

- `files`: file vật lý thuộc Output hiện tại, gồm snapshot SQLite và các payload mới.
- `external_files`: tập phụ thuộc đã làm phẳng, mỗi đường dẫn logic có byte count và SHA256.
  Không tham chiếu đường dẫn tuyệt đối của VM cũ. Tổng dữ liệu có thể lớn hơn một Output.
- `control`/`worker`: kích thước/checksum SQLite giải nén; lineage/policy/source giữ nguyên.
- `REQUIRED_INPUTS.json`: danh sách phụ thuộc và đường dẫn gợi ý của các Input ở phiên trước.

`INPUT_MOUNTS.json` được dựng lại khi restore theo manifest/checksum; không mang đường dẫn
VM cũ sang dùng mù quáng. Thiếu Input/sai hash thì dừng trước khi thu thêm, **không tự lùi về
checkpoint cũ hoặc khởi tạo lại**. Hai checkpoint gần nhất của mỗi Output được giữ; mọi payload
đã tham chiếu được giữ nguyên. Chỉ chunk nguồn tạm đã xử lý và hết tham chiếu mới được dọn.

Mặc định gắn tất cả các phần trước. Nếu một version chỉ có backup, không có payload riêng,
có thể bỏ sau khi xác minh dependency; đừng tự xóa theo tuổi file. Khi số nguồn Input quá nhiều
hoặc tổng dữ liệu vượt khả năng tài khoản, cần hợp nhất partition ở kho bền vững lớn hơn;
pipeline không hứa Kaggle lưu không giới hạn hoặc tự upload dữ liệu sang dịch vụ khác.

## Giữ dữ liệu thiếu, lọc cuối

Trước lọc: mọi quan sát lịch sử của tập user đã frozen được giữ trong `history-parts/*.parquet`;
feedback nguồn trong `parts/` và `bulk-feedback/`; phản hồi metadata đã lấy trong `metadata-parts/`.
Thiếu MBID, MSID, release, tag, genre hoặc metadata nghệ sĩ không khiến source part bị xóa.

Lô hoàn tất ở `workspace/completed/job-....job.bin` là ZIP payload, đuôi opaque tránh tự bung.
Giữ tên khi dùng làm Input; để xem, sao chép ra nơi phân tích rồi mở như ZIP.

| Thành phần | Vai trò |
| --- | --- |
| `raw/state.sqlite3` | Toàn bộ sự kiện sạch đã nhập của lô, feedback, metadata và status, cả dòng chưa mapping |
| `raw/RETENTION.json` | Số dòng từng bảng, số chưa mapping, status metadata, schema SQL và plan |
| `raw/README.md` | Cách nối bảng, truy vấn lấy lại dữ liệu trước lọc |
| `dataset/` | Kết quả lọc cuối theo policy; không phải toàn bộ raw |
| `JOB.json` | Scope user/lô, lineage và hash kiểm tra |

Observation trước dedup vẫn trong source parts; SQL dedup bằng event key. Mọi timestamp hợp lệ
được giữ ở raw; export chỉ đưa ra lịch sử của bài/user đạt điều kiện. Feedback-only có thể count=0,
không tạo lượt nghe. Metadata thiếu là null/[] kèm status/missing_fields, không tự điền. `deferred_history`
là chưa tra do phạm vi metadata, không phải nguồn xác nhận thiếu. Việc giữ raw không có nghĩa
collector sẽ tra mọi bài không đạt điều kiện hoặc tự suy diễn MBID còn thiếu.

Điều kiện cuối giữ nguyên: hoạt động user >60 ngày từ toàn lịch sử trước lọc; bài được chính
user love **hoặc** nghe >500 lần sạch, có cờ; hate riêng. Bản đã xác minh yêu cầu recording và
mọi credited artist nối được; raw vẫn giữ dòng thất bại để bổ sung/lọc lại. Descriptor available
không bắt buộc mọi trường có giá trị. Xem policy/field_definitions trong manifest export.

Không khôi phục được dữ liệu đã bị nguồn xóa hoặc đã bị loại trước khi tạo checkpoint cũ.
Tập user vẫn là tập đã được phát hiện/xác minh trước đó; giữ cursor không mở rộng tập frozen.

## Dung lượng, lưu và tiến độ

- Checkpoint khoảng 180 giây sau lần lưu trước **cộng thời gian backup**; log 600 giây.
- Phiên chủ động 10 giờ. `paused` chưa phải hoàn tất; `dataset_complete=true` mới xong.
- Workspace dừng chuyển phần ở 12 GB decimal; hard workspace 13 GB, Output 18 GB, dự trữ ổ 5 GiB.
  Snapshot/worker lớn có thể chạm admission guard trước đó; không cắt dữ liệu để ép vừa.
- `rollover_required`: kết thúc có checkpoint, chờ Kaggle lưu Output rồi tạo phần tiếp.
- `stopped_capacity`: xem `last_error`, giữ Output/checkpoint. Nếu chính SQLite một lô chạm
  giới hạn 6 GiB, chỉ chuyển phiên không làm lô nhỏ hơn; cần xử lý lô đó trên backend lớn hơn
  hoặc thiết kế migration riêng. Không khẳng định mọi user bất kể kích thước sẽ vừa Kaggle.
- `global_scan_percent`: vị trí trong TAR, không phải % toàn pipeline hay ETA chắc chắn.
- `input_payload_bytes`: byte payload đang mount từ Input; `local_workspace_bytes`: phần ghi mới
  và SQL đang làm. `history_observations` là quan sát nguồn, không phải count sạch cuối.
- Chỉ bản Kaggle đã lưu Output thành công mới bền vững qua mất VM. Bấm Stop thông thường
  chương trình cố snapshot cuối; mất VM cưỡng bức có thể phải làm lại sau checkpoint đã lưu.

Kaggle giới hạn tài nguyên/saved Output; kiểm tra giao diện tài khoản và [tài liệu Notebook](https://www.kaggle.com/docs/notebooks).
Đây là xử lý I/O và API, GPU không được dùng để nhân quota hoặc vượt giới hạn truy cập.

## Kiểm thử và phạm vi cam kết

Kiểm thử mô phỏng nhiều VM/Output: chuyển checkpoint cũ; giữ source/cursor; mount không copy;
trùng batch và trùng event; thiếu/sai Input; đổi slug; chống traversal; dừng vì dung lượng;
source thiếu MBID vẫn còn trong raw; metadata và completed archive đọc từ Input.
Chạy `python -X utf8 -B run_tests.py` trong `listenbrainz/` và xem CI của đúng commit.
Test fixture không thay thế một lượt quét toàn dump thật hay bảo đảm tốc độ tổng thể.
