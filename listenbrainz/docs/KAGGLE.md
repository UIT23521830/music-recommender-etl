# Kaggle dự phòng cho checkpoint Colab

Notebook: [listenbrainz_kaggle.ipynb](../notebooks/listenbrainz_kaggle.ipynb).

Bản Kaggle dùng cùng database, cursor, source plan và quy tắc lọc với Colab. Không tải lại toàn bộ dump, không tự khởi tạo dataset từ đầu nếu thiếu checkpoint và không tự chạy đồng thời với Colab. Không cần key broker hoặc Kaggle API token.

## Chuyển bản lưu mới nhất từ Colab

1. Nếu Colab còn chạy, bấm dừng bình thường và đợi thông báo checkpoint cuối. Nếu Colab đã mất VM, dùng bản **đã lưu thành công** gần nhất trên Drive; phần sau bản đó có thể phải làm lại.
2. Trong `MyDrive/listenbrainz-etl/checkpoints`, mở `LATEST_CHECKPOINT.json`. Lấy trường `id` và `file`, rồi tải đúng **hai file**: `checkpoint-<id>.json` và `checkpoint-<id>.sqlite3.gz`. Giữ nguyên tên file. Có thể mang thêm cặp trước đó để dự phòng nếu bản mới hỏng.
3. Tạo một **private Dataset** trên Kaggle, upload các file đó. Đừng dùng ZIP Windows cũ nếu Colab đã tiến thêm. Notebook cũng chấp nhận ZIP checkpoint được tạo bằng lệnh bundle bên dưới.
4. Tạo **private Notebook**, chọn **File → Import Notebook** và tải file `listenbrainz_kaggle.ipynb` lên. Dùng **CPU**, bật **Internet**. Kaggle có thể yêu cầu xác minh tài khoản để cho phép Internet.
5. **Add Input**: gắn private Dataset checkpoint vừa tạo vào notebook. Giữ notebook và các Output ở chế độ riêng tư.
6. Bấm **Save Version → Save & Run All**. Không chạy một collector ở phiên edit rồi tạo thêm batch song song. Bản batch bắt đầu từ VM sạch và đọc checkpoint từ Input; nó không dùng file chỉ có trong phiên edit.

Notebook không gọi hộp upload, mount Drive hoặc đăng nhập tương tác trong batch. Các phụ thuộc và code được tải ở ô đầu, nên cần Internet. Nếu không có Input hợp lệ, ô chuẩn bị dừng trước khi collector được khởi chạy.

## Nếu đã bấm Save & Run All và báo thiếu checkpoint

Phiên báo lỗi ở bước chuẩn bị chưa khởi chạy collector. Quay về **Edit** của notebook, không tìm nút upload trong cửa sổ batch/version đang xem.

1. Mở **Datasets → New Dataset** trên Kaggle, upload cặp checkpoint mới nhất đã tải từ Drive, chọn **Private**, rồi Create. Nếu đã có Dataset, dùng Dataset đó.
2. Quay về **Edit** notebook → **Add Input** → tìm Dataset của bạn → **Add**. Kiểm tra danh sách Input đã hiện Dataset và đúng hai tên file.
3. Chỉ sau bước này mới **Save Version → Save & Run All** lại. Notebook không cần hỏi chọn file trong lúc batch chạy.

Upload file vào `/tmp`, `/kaggle/working` hoặc console của phiên edit không gắn nó thành nguồn dữ liệu cho batch mới. Bản mới kiểm tra Input trước khi tải code/dependency; nếu Input có file nhưng không nhận ra checkpoint, lỗi sẽ nêu một số tên file để sửa tên/cặp dữ liệu. Không in nội dung dữ liệu người nghe.

Đây là cơ chế Input của [Kaggle Notebooks](https://www.kaggle.com/docs/notebooks), không phải tùy chọn tự reset pipeline. Không cần công khai file Drive để batch tải bằng link.

## Khi Kaggle tự giải nén file gzip

Một số Input hiển thị `checkpoint-<id>.sqlite3/snapshot.sqlite3` bên cạnh `checkpoint-<id>.json`. Pipeline nhận dạng cả cấu trúc này, đối chiếu kích thước và `database_sha256` của SQLite với JSON gốc, rồi tạo transport gzip tạm để dùng bộ khôi phục chung. Không sửa Input, không khẳng định checksum của gzip gốc đã được kiểm tra khi file gzip đó không còn. ID nguồn và loại transport được ghi trong `KAGGLE_IMPORT.json`.

Giữ nguyên Dataset và `INPUTS = Path('/kaggle/input')`. Chạy lại Save & Run All của notebook hiện tại để ô đầu tải code main mới; không cần sửa đường dẫn thành đường dẫn JSON hoặc upload lại checkpoint.

## Tự lưu và theo dõi

- Database hoạt động: `/tmp/listenbrainz-state`. File nguồn tạm/cache không đưa vào Output.
- Checkpoint: `/kaggle/working/listenbrainz-etl/checkpoints`. Online backup SQLite khoảng **180 giây**, kiểm tra hash/SQLite, giữ **hai bản** sau khi bản mới hoàn tất.
- Tiến độ: khoảng **600 giây**, cùng lịch retry/kiểm soát dung lượng đã dùng trên Colab. `SESSION_STATUS.json` là trạng thái gần nhất; `last_saved_at_utc` là lần ghi checkpoint local thành công.
- Mỗi batch chủ động dừng sau **10 giờ**, hoặc kết thúc sớm nếu collector đã xong hay cần xử lý lỗi. Đây là mốc riêng của bản Kaggle để chừa thời gian lưu Output trước giới hạn phiên; Colab vẫn không có mốc 4 giờ.
- Cuối batch cố lưu bản cuối, tạo `listenbrainz-etl/checkpoint-latest.zip` có đúng cặp checkpoint đã kiểm tra và ghi `KAGGLE_SESSION.json`. Nếu dữ liệu `complete`, xuất và kiểm tra các file kết quả trong `listenbrainz-etl/results`.
- `dataset_complete=false` hoặc collector exit code 2 nghĩa là còn công việc. Exit 0 khi đủ 10 giờ **không** chứng minh toàn bộ dataset hoàn thành.

**Phân biệt local và bền vững:** file trong `/kaggle/working` khi batch còn chạy chưa được chương trình xác nhận là một Kaggle version đã lưu. Sau khi **Save & Run All lưu version và Output thành công**, có thể dùng Output đó cho phiên sau. Nếu VM bị hủy đột ngột trước lúc này, không bảo đảm giữ được checkpoint local 3 phút gần nhất; dùng version/Input đã lưu thành công trước đó. Bản này không đồng bộ trực tiếp checkpoint vào Drive hoặc private Dataset qua API trong lúc chạy.

Theo [tài liệu Kaggle](https://www.kaggle.com/docs/notebooks), Save & Run All chạy trong phiên riêng và phiên CPU/GPU có giới hạn 12 giờ. Chừa khoảng đệm không phải bảo đảm nền tảng không ngắt sớm. Không có mã giữ phiên hay tự vượt hạn mức.

## Chạy phiên Kaggle tiếp theo

1. Đợi version trước lưu xong, mở phần **Output** và xem `listenbrainz-etl/KAGGLE_SESSION.json`.
2. Nếu chưa complete, tạo notebook/phiên mới với cùng code và **Add Input** là Output của version vừa lưu. Chọn đúng version mới nhất; Input cũ vẫn có thể gắn kèm để dự phòng.
3. Bấm **Save & Run All**. Chương trình chọn checkpoint hợp lệ mới nhất theo timestamp trong metadata, kiểm tra toàn bộ hash/database và giữ nguyên cursor. Nếu bản mới hỏng sẽ thử bản trước. Không tự gộp hai nhánh được thu song song.

Nếu chỉ chuyển ZIP, dùng `listenbrainz-etl/checkpoint-latest.zip` của version đã lưu. Nếu đóng gói ZIP báo lỗi, dùng cặp trong `checkpoints` được chỉ bởi `LATEST_CHECKPOINT.json`, không mặc định ZIP cũ là bản mới nhất.

## Chuyển ngược về Colab

Dừng Kaggle và chờ version lưu thành công. Tải cặp checkpoint mới nhất trong Output rồi đưa vào `MyDrive/listenbrainz-etl/checkpoints`, giữ cặp cũ làm dự phòng. Dùng **runtime Colab mới**, sau đó Run all để nó restore từ Drive. Nếu VM Colab cũ còn database, chương trình ưu tiên database đó và không tự ghi đè bằng checkpoint mới.

Có thể tạo ZIP từ một kho checkpoint đã dừng bằng CLI, không cần chỉ định state:

```text
python -X utf8 -B cloud.py bundle --store PATH_TO_CHECKPOINTS --bundle-output checkpoint-latest.zip
```

Lệnh kiểm tra bản mới nhất, fallback bản trước khi cần và chỉ thay ZIP cũ sau khi bản mới đã kiểm tra xong. ZIP lớn hơn 256 MiB nên chuyển về Colab bằng cặp file trực tiếp trên Drive, vì hộp upload ZIP của Colab giới hạn 256 MiB.

## Dung lượng và kiểm thử

Giữ giới hạn cũ: state 4 GiB, database 2 GiB, checkpoint store 4 GiB, kết quả 4 GiB và dự trữ ổ 5 GiB. ZIP là một bản sao nén bổ sung, tối đa xấp xỉ kích thước database; cần chỗ cho cả ZIP cũ, bản tạm và scratch khi thay thế. Gặp thiếu chỗ thì dừng và giữ cặp checkpoint tốt trước đó. Không mang cache hoặc dump lớn vào Input/Output, không tự xóa file của Dataset khác.

Kiểm thử local/CI dùng fixture: chọn bản mới nhất từ nhiều Input, nhận cặp và ZIP, fallback bản hỏng, giữ nguyên Input, khôi phục cursor và tiếp tục không trùng, không reset database đang có, lịch backup/report, chặn Input thiếu/không có plan và giữ ZIP cũ khi đóng gói lỗi. Chưa coi các kiểm thử này là xác nhận đã chạy batch thực tế trên tài khoản Kaggle của bạn.

## Hồ sơ MusicBrainz bị ẩn do khóa spam

Trang chính thức có thông báo `Blocked spam account` và xác nhận profile bị ẩn được lưu là `unavailable`, kèm lý do và provenance, rồi xử lý user tiếp theo. Chỉ nhận dạng khi heading khớp tài khoản được yêu cầu; không áp dụng cho trang xác minh hoặc HTML lạ. Trang không nhận dạng được vẫn dừng để rà soát, nhưng lỗi có thêm URL/title để chẩn đoán.
