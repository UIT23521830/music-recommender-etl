# Kaggle mới: khởi tạo lần đầu và tiếp tục cùng notebook

Code 2.4.1, policy v4. Không cần key broker hoặc token Kaggle/ListenBrainz để đọc các nguồn công khai.

[Tối ưu request và chạy tiếp checkpoint 2.4.0](API_OPTIMIZATION.md): bỏ live listen-count không cần
thiết ở v4, gộp love/hate vào một vòng phân trang cho user mới, retry JSON lỗi có giới hạn tại request.
User đang có cursor cũ tiếp tục nguyên phương pháp; không đổi policy hoặc reset phần đã commit.

## Chọn đúng một bản

| Notebook | Nhân khẩu học người nghe | Điều kiện bài và phản hồi |
| --- | --- | --- |
| [Không nhân khẩu học](../notebooks/music_kaggle_without_demographics.ipynb) | Không đọc/lọc tuổi, giới tính, quốc gia | Love OR >500 lượt/người/bản thu; thêm hate có cờ |
| [Có nhân khẩu học](../notebooks/music_kaggle_with_demographics.ipynb) | Yêu cầu đủ tuổi, giới tính, quốc gia công khai | Giống bản không nhân khẩu học |

Cả hai yêu cầu khoảng từ lượt đầu đến lượt cuối của user >60 ngày trên toàn lịch sử snapshot
trước lọc bài. Không yêu cầu tổng lượt user >500, không yêu cầu ít nhất hai love. User phải có
ít nhất một bài dương đạt OR và mapping; hate của những user đó được bổ sung độc lập, không
bắt buộc bài hate >500 lượt. Phạm vi là user xuất hiện trong feedback dump đã ghim, không phải
mọi tài khoản ListenBrainz. Không lọc tiếng Việt/quốc gia/loại nhạc.

## Lần đầu — không có checkpoint

1. Tạo Notebook Kaggle mới, giữ **Private**. Import một trong hai file `.ipynb` ở trên.
2. Trong Settings chọn **CPU / accelerator None**, bật **Internet**. Kaggle có thể yêu cầu
   xác minh tài khoản để bật Internet. Không cần GPU cho tác vụ mạng/SQLite này.
3. Giữ `FIRST_RUN = True` ở ô cấu hình. Không cần tạo Dataset hoặc Add Input trong lần đầu.
4. Bấm **Save Version → Save & Run All**. Chỉ chạy một batch; không chạy thêm collector ở phiên Edit.
5. Ô chuẩn bị tải code main, in commit, cài dependency, ghim nguồn hiện tại, khởi tạo policy v4,
   lưu checkpoint đầu tiên rồi chạy collector. Không có hộp chọn file hay bước đăng nhập giữa batch.

## Lần hai trở đi — có checkpoint

1. Chờ batch/version cũ **lưu Output thành công**. Mở Output → `music-without-demographics-v4/`
   hoặc `music-with-demographics-v4/`. Xem `KAGGLE_SESSION.json`.
2. Nếu `dataset_complete=false`, tải `checkpoint-latest.zip` từ thư mục đó. Không tải lại ZIP cũ
   nếu lần chạy vừa qua đã tiến thêm. Nếu đóng gói ZIP lỗi, lấy cặp `.sqlite3.gz` + `.json` mới
   nhất trong `checkpoints`, giữ nguyên tên và cùng checkpoint ID.
3. Tạo/cập nhật **private Dataset** từ ZIP checkpoint đó, đợi Dataset version sẵn sàng.
4. Quay về Edit notebook đúng chế độ → **Add Input**, gắn đúng Dataset/version mới nhất.
   Giữ `INPUTS = Path('/kaggle/input')`, không đổi thành đường dẫn riêng tới JSON.
5. Đổi **`FIRST_RUN = False`** → **Save Version → Save & Run All**. Không cần notebook khác.
   Bản chuẩn bị chọn checkpoint hợp lệ mới nhất, kiểm tra SHA-256/SQLite/policy, giữ cursor
   và raw evidence. Nếu thiếu/hỏng Input thì dừng báo lỗi; không tự chạy lại từ đầu.

Nếu VM vẫn còn database hợp lệ, notebook tiếp tục tại chỗ; không ghi đè bằng Input. Khi đã có
checkpoint hợp lệ trong Input thì ưu tiên resume, kể cả FIRST_RUN còn True. FIRST_RUN=True
chỉ cấp phép khởi tạo nếu không có dữ liệu/checkpoint đáng ngờ. Không reset state dở dang.

Kaggle có thể mở ZIP/gzip trong Input. Pipeline nhận ZIP hai file, cặp JSON+gzip hoặc cấu trúc
`checkpoint-<id>.sqlite3/snapshot.sqlite3` cạnh JSON; đối chiếu hash gốc, không sửa Input.

## Tự lưu, thời gian và dung lượng

- Commit mỗi batch SQLite: dữ liệu và cursor cùng transaction, khóa sự kiện chống trùng.
- Khoảng **180 giây** tạo checkpoint local đã kiểm tra; giữ hai generation sau khi bản mới thành công.
- Khoảng **600 giây** in tiến độ: `profiles`, `eligible`, `loves_stored`, `hates_stored`, `listens`,
  `scan_percent`, `recordings`, `artists`, `last_saved_at_utc`, `last_error`.
- `scan_percent` chỉ đo phần quét dump lịch sử; bước hồ sơ/API/metadata có tiến độ riêng.
- Batch chủ động kết thúc sau **10 giờ**, cố lưu cuối và đóng ZIP, để chừa thời gian xuất Output.
  Có thể dừng sớm vì xong, lỗi nguồn kéo dài, policy sai hoặc dung lượng. Exit 0 khi hết phiên
  không chứng minh toàn dataset hoàn thành; xem `dataset_complete`.
- **Checkpoint trong working khi batch còn chạy chỉ là local của VM.** Nếu VM bị xóa trước
  khi Kaggle lưu version/Output thành công, có thể mất tiến độ của phiên đó; dùng checkpoint
  bền vững đã có từ phiên trước. Không hứa lưu tới đúng giây bị ngắt. Không có bypass giữ phiên.
- State 4 GiB, SQLite 2 GiB, kho checkpoint 4 GiB, results 4 GiB, dự trữ ổ trống 5 GiB;
  cache API 128 MiB được dọn, không lưu full TAR xuống ổ. ZIP/backup tạm cần chỗ riêng.
  Đạt quota thì dừng giữ checkpoint. **Toàn nguồn toàn cầu có thể vượt các quota này**;
  chạy lại cùng quota sẽ không giải quyết thiếu dung lượng. Khi đó phải chuyển sang ổ/backend
  lớn hơn hoặc lập kế hoạch chia tập; không xóa raw evidence cần cho bài toán để ép vừa ổ.

## Đầu ra

Khi complete, xem `results/<signature>/` và README trong bộ xuất:

| File | Nội dung |
| --- | --- |
| users.jsonl | User đủ điều kiện; nhân khẩu học chỉ có ở bản có nhân khẩu |
| preferences.jsonl | Cặp dương, cờ love_only / high_frequency_only / both |
| listens.jsonl | Mọi lượt nghe hợp lệ của bài dương, không cắt ở 500 |
| feedback.jsonl | Love score=1 và hate score=-1 đã mapping, có feedback_label |
| hates.jsonl | Cặp hate đã mapping, is_hated=true, selection_reason=explicit_hate |
| listens-hated.jsonl | Lượt nghe thật trong snapshot của bài hate |
| hate-audit.jsonl | Mọi hate nguồn của user đủ điều kiện, gồm mapping thất bại |
| hate-user-coverage.jsonl | Cả user có 0 hate quan sát; 0 không có nghĩa thích |
| recordings.jsonl / artists.jsonl | Metadata bài và nghệ sĩ, null/[] khi nguồn thiếu descriptor |
| users-all-candidates / listens-all-mapped | Audit và trạng thái chất lượng; không dùng thay bảng đã lọc |
| README.md / manifest.json | Quy tắc, cờ, phạm vi, nguồn và SHA-256 |

Hate có thể có count=0; không tạo lượt nghe giả. `also_in_positive_preferences` báo cặp xuất
hiện cả hai nhánh ở các mốc quan sát riêng. Không tự coi hate ghi sau là cảm xúc ở lượt nghe cũ.

User mới lấy chung love/hate, tối đa 1.000 mục/trang có metadata; tự giảm còn 200 ở cùng offset
nếu phản hồi quá lớn. User dở từ 2.4.0 tiếp tục cursor love/hate riêng. Tên từ ListenBrainz
không tự xác nhận một MBID thay thế khi mã đã mất.

## Checkpoint cũ và kiểm thử

V4 không nhận cursor của bộ cũ v1/v2/v3. Các entrypoint/notebook cũ vẫn trong repo để resume
nguyên quy tắc; không dùng chúng để khởi tạo bộ love/hate mới này. Hai notebook v4 là lựa chọn
hiện tại. Đổi giữa có/không nhân khẩu hoặc đổi policy cần state riêng, không trộn hai nhánh.

Local/CI kiểm thử bằng fixture gồm khởi tạo không Input, thiếu Input ở resume, checkpoint sai
mode, khôi phục qua VM khác, cursor love/hate, rollback, dedup, mapping và export. Các test không
chứng minh đã chạy batch trên tài khoản Kaggle mới của bạn hoặc quét xong toàn dump thật.

Nguồn: [Kaggle Notebooks](https://www.kaggle.com/docs/notebooks),
[ListenBrainz feedback API](https://listenbrainz.readthedocs.io/en/latest/users/api/recordings.html),
[MusicBrainz API](https://musicbrainz.org/doc/MusicBrainz_API).
