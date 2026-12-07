# Chạy trên Colab và tiếp tục dữ liệu từ Windows

Code nằm trong GitHub; dữ liệu người nghe và checkpoint nằm ở bộ nhớ riêng của nhóm. Lượt quét MLHD+ cũ ở gốc repo và pipeline ListenBrainz trong `listenbrainz/` là hai chương trình dùng nguồn khác nhau.

## Chọn môi trường

- **Colab CPU + Google Drive:** chạy từng phiên tương tác và tiếp tục từ checkpoint. GPU không giải quyết thời gian chờ API. Colab miễn phí có thể kết thúc sớm và tối đa 12 giờ tùy tài nguyên/cách sử dụng; notebook mặc định không đặt giới hạn thời gian riêng, chạy đến khi collector kết thúc hoặc bạn dừng. Colab vẫn có thể ngắt VM theo giới hạn của dịch vụ. Không có mã chống ngắt phiên hay vượt hạn mức.
- **Kaggle dự phòng:** dùng [notebook Kaggle](../notebooks/listenbrainz_kaggle.ipynb) và [hướng dẫn Save & Run All](KAGGLE.md), gắn checkpoint mới nhất làm private Input. Backup local 3 phút, báo tiến độ 10 phút và dừng batch sau 10 giờ để lưu Output. Checkpoint local không thay thế version đã lưu bền vững.
- **GitHub Actions:** dùng để kiểm thử Linux/Windows. Không tự khởi chạy thu thập dữ liệu trong CI; một job GitHub-hosted tối đa 6 giờ, runner có vòng đời riêng, và dữ liệu cần nơi lưu bền vững bên ngoài.
- **VM riêng:** phù hợp khi cần chạy nhiều ngày liên tục; chi phí và cấu hình VM do nhóm quyết định. Không cần GPU cho các bước gọi API/quét này.

Nguồn: [Colab FAQ](https://research.google.com/colaboratory/faq.html), [GitHub Actions limits](https://docs.github.com/en/actions/reference/limits), [GitHub Actions billing](https://docs.github.com/en/billing/concepts/product-billing/github-actions).

## Chuyển từ Windows

Không cần chuyển dump 245 GiB. Chỉ chuyển checkpoint database đã kiểm tra, gồm dữ liệu đã thu, trạng thái user, cursor, nguồn và checksum. Cache HTTP có thể tải lại. Dữ liệu xuất là sản phẩm suy ra từ database và sẽ được sinh lại sau restore.

1. Chuẩn bị notebook và đăng nhập Drive trước. Chưa chạy ô thu thập khi máy Windows còn đang thu cùng dữ liệu.
2. Dừng wrapper và pipeline Windows có checkpoint. Nếu chạy trong terminal, dùng Ctrl+C tại terminal chạy pipeline; nếu chạy nền, kiểm tra PID trong `state/background-runner.json` và `state/progress.json` để dừng đúng hai tiến trình. Không dừng cửa sổ watcher thay cho pipeline.
3. Sau khi tiến trình đã dừng, chạy tại thư mục pipeline:

   ```powershell
   python -X utf8 -B cloud.py snapshot --state state --store transfer-checkpoint
   ```

4. Dùng file riêng `transfer-checkpoint/checkpoint-colab.zip` đã chuẩn bị. ZIP chỉ chứa hai file `.sqlite3.gz` và `.json` mới nhất; không đưa ZIP hoặc dữ liệu người nghe vào GitHub. Có thể tiếp tục dùng cách tải trực tiếp hai file vào `MyDrive/listenbrainz-etl/checkpoints` trên Drive riêng.
5. [Mở notebook](https://colab.research.google.com/github/UIT23521830/music-recommender-etl/blob/main/listenbrainz/notebooks/listenbrainz_colab.ipynb), chọn **CPU**, rồi **Runtime → Run all**. Notebook chỉ có ba ô code và không yêu cầu sửa cờ cấu hình. Bạn tự đăng nhập Google/cấp quyền Drive. Lần đầu, hộp chọn file xuất hiện: chọn `checkpoint-colab.zip`. Chương trình kiểm tra ZIP, checksum, SQLite và cursor, rồi tự lưu cặp checkpoint lên Drive trước khi thu thập.
6. Những lần sau chỉ cần **Run all** và cấp lại quyền Drive nếu Google yêu cầu. Nếu VM còn database thì tiếp tục tại chỗ; nếu VM đã mất thì khôi phục bản hợp lệ gần nhất trên Drive. Khi đã có checkpoint cloud, notebook không hỏi tải ZIP Windows cũ nữa và không tự reset về đầu.

Database hoạt động nằm ở `/content/listenbrainz-state`, không chạy SQLite trực tiếp trên Drive. Mỗi khoảng **180 giây**, supervisor tạo bản SQLite nhất quán bằng **online backup API**, kiểm tra `quick_check`, nén ở ổ tạm local, copy qua file `.part` trên Drive và đọc lại đối chiếu SHA-256 trước khi công bố marker. Giữ hai generation, chỉ dọn bản cũ sau khi bản mới hoàn thành. ZIP nhập lần đầu cũng được khôi phục thử tại local trước khi công bố trên Drive.

Nút dừng notebook chạy qua `finally`: dừng collector rồi cố lưu bản cuối. Mất VM/điện đột ngột không cho chương trình cơ hội chạy `finally`, nên chỉ bảo đảm tiếp tục từ **bản đã lưu thành công gần nhất**, phần sau bản đó cần làm lại. Chu kỳ 3 phút là mục tiêu, không phải bảo đảm mất tối đa đúng 3 phút khi lưu mạng bị chậm. Bản mới hỏng sẽ thử bản trước; các file `.part` chưa xong không được dùng để restore.

Backup dùng scratch local tạm thời bằng khoảng kích thước database. Mặc định database hoạt động tối đa 2 GiB, state 4 GiB và dự trữ ổ local 5 GiB. Kho checkpoint riêng giới hạn 4 GiB, tính cả phần dự trù bản mới; nếu thiếu chỗ thì dừng và giữ bản trước. Hai generation checkpoint nén và bộ kết quả vẫn chiếm dung lượng Drive. Dọn scratch sau mỗi snapshot; không sao chép cache HTTP, file nguồn lớn hoặc log vào backup.

Bước nén mới cần thêm chỗ cho bản gzip local, nên kiểm tra dự phòng bằng hai lần kích thước database trước khi tạo backup. Hạn mức thư mục không bao gồm thùng rác hoặc lịch sử phiên bản của Google Drive; các phần này cũng có thể chiếm quota tài khoản. Xem dung lượng Drive nếu có lỗi hết chỗ. Chương trình không tự xóa thùng rác chứa tệp khác của bạn.

Không chạy đồng thời hai VM hoặc Windows và Colab trên cùng một nhánh dữ liệu. Lock local chỉ bảo vệ các tiến trình cùng filesystem; không phải khóa phân tán giữa máy tính và Drive.

## Theo dõi và kết quả

Ô thu thập in tiến độ lúc bắt đầu, sau đó khoảng **600 giây (10 phút)**, và báo ngay khi phiên dừng/kết thúc. Lưu checkpoint vẫn theo lịch 3 phút riêng, kể cả trong khoảng chờ 5 phút trước khi thử lại nguồn. `last_saved_at_utc` và `saved_profiles` cho biết bản đã lưu thành công, giúp phân biệt tiến độ live với tiến độ đã được bảo vệ. Drive còn có `SESSION_STATUS.json` và `LATEST_CHECKPOINT.json` để xem lại khi mở máy.

`scan_percent` chỉ là tiến độ dump lịch sử; `profiles` là bước xét tài khoản; `eligible` mới là ứng viên sơ bộ. Chỉ coi dữ liệu hoàn thành khi `status=complete`; nếu chủ động đặt giới hạn bằng `hours` hoặc CLI `--hours`, exit 0 lúc hết giới hạn không chứng minh dataset hoàn thành. Khi `status=complete`, notebook tự kiểm tra và sao chép kết quả lên `MyDrive/listenbrainz-etl/results`, dùng input signature để tránh tạo bản sao lặp khi chạy lại. Kết quả cũ hợp lệ được dùng lại; bản copy dở được thử hoàn thiện và kiểm tra lại. Kho kết quả mặc định tối đa 4 GiB.

Nếu lưu checkpoint lỗi, lượt chạy dừng và giữ bản tốt trước đó; không tiếp tục âm thầm tích lũy công việc chưa sao lưu. Xem log, xử lý kết nối/quota Drive rồi Run all lại. Chưa có checkpoint và hủy hộp chọn file sẽ dừng trước khi thu thập, không tự bắt đầu từ số 0.

Lỗi nguồn tạm thời vẫn nghỉ 300 giây. Giới hạn 12 lỗi chỉ áp dụng khi **liên tiếp không có tiến độ đã commit**, dựa trên data revision và cursor, không phải tổng số lỗi trong phiên. Có tiến độ thì bộ đếm đứng yên được đặt lại; timestamp/error heartbeat không được tính là tiến độ. Mặc định `hours=None`: không có mốc tự dừng 4 giờ. Có thể chọn giới hạn riêng bằng `colab_ui.run(..., hours=4)` hoặc `cloud.py run ... --hours 4`; khi bỏ tham số, chương trình chạy đến khi collector kết thúc, bạn dừng hoặc gặp điều kiện dừng an toàn. Sự kiện `source_retry` in nguyên nhân và bộ đếm để không phải đoán chỉ từ thông báo mạng chung. Xác minh trình duyệt MusicBrainz vẫn được tôn trọng; thay đổi này không vượt bước xác minh và không tăng tần suất gọi API.

API vẫn có thời gian chờ, giới hạn tần suất và có thể yêu cầu xác minh trình duyệt. Chuyển máy giúp giảm việc giữ máy cá nhân bật và chuyển nơi lưu; không bảo đảm tốc độ tăng hoặc hết lỗi truy cập nguồn.

## Kiểm thử

```text
python -X utf8 -B run_tests.py
```

Các kiểm thử cloud dùng database tổng hợp: round-trip dữ liệu/cursor, ZIP sai đường dẫn/hash/kích thước, từ chối ghi đè state hiện có, fallback khi bản mới hỏng, giữ hai generation, lỗi ghi marker/read-back, quota, lưu trong lúc nghỉ retry, dừng có backup cuối và mô phỏng mất VM bằng việc kill cả writer lẫn supervisor rồi xóa ổ VM tạm. Sau restore kiểm tra cursor khác 0, chạy tiếp và không trùng. Đây là kiểm thử local/CI; không phải xác nhận đã chạy tài khoản Google/Drive thực tế hoặc quét xong nguồn thật.

## Backup khi collector đang ghi liên tục

Bản copy SQLite dùng một bước backup API để giữ read lock nhất quán trong lúc copy local, tránh việc ghi từ collector làm backup incremental khởi động lại liên tục. Collector có thể chờ ghi trong khoảng copy; kết nối writer đợi khóa tối đa 120 giây. Nén gzip và kiểm tra bản copy trên kho lưu diễn ra sau khi đã nhả read lock.

Mốc 90 giây vẫn hủy thao tác backup chưa hoàn tất/bị busy và giữ bản trước. Một bước copy đã báo SQLITE_DONE không bị vứt bỏ chỉ vì callback được gọi sau mốc này. Đây không phải giới hạn cứng có thể ngắt giữa một SQLite backup step; copy trên ổ rất chậm vẫn có thể kéo dài. Hạn mức database/state/checkpoint và reserve ổ đĩa giữ nguyên.
