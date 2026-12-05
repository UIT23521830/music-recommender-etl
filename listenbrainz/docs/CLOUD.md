# Chạy trên Colab và tiếp tục dữ liệu từ Windows

Code nằm trong GitHub; dữ liệu người nghe và checkpoint nằm ở bộ nhớ riêng của nhóm. Lượt quét MLHD+ cũ ở gốc repo và pipeline ListenBrainz trong `listenbrainz/` là hai chương trình dùng nguồn khác nhau.

## Chọn môi trường

- **Colab CPU + Google Drive:** chạy từng phiên tương tác và tiếp tục từ checkpoint. GPU không giải quyết thời gian chờ API. Colab miễn phí có thể kết thúc sớm và tối đa 12 giờ tùy tài nguyên/cách sử dụng; notebook mặc định dừng có chủ đích sau 4 giờ. Không có mã chống ngắt phiên hay vượt hạn mức.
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

4. Tải hai file `checkpoint-<id>.sqlite3.gz` và `checkpoint-<id>.json` của bản mới nhất trong `transfer-checkpoint` lên thư mục Drive riêng `MyDrive/listenbrainz-etl/checkpoints`. Không đưa các file này vào repo public.
5. Mở `notebooks/listenbrainz_colab.ipynb`, chạy ô cài đặt, cấp quyền mount Drive, đặt `LOCAL_RUN_STOPPED = True`, rồi chạy ô thu thập. Mặc định notebook từ chối bắt đầu mới nếu không có checkpoint, để tránh vô tình quét lại từ đầu.
6. Khi Colab kết thúc phiên, mở runtime mới và chạy lại các ô. Chương trình phục hồi bản hợp lệ gần nhất, tiếp tục cursor và dùng các khóa chống trùng có sẵn.

Database hoạt động nằm ở `/content/listenbrainz-state`, không chạy SQLite trực tiếp trên Drive. Mỗi 180 giây, supervisor tạo bản SQLite nhất quán bằng **online backup API**, kiểm tra `quick_check`, nén gzip, ghi SHA-256 và giữ hai thế hệ. Lúc dừng chủ động còn lưu một bản cuối. Nếu runtime bị xóa đột ngột, phần sau checkpoint bền vững gần nhất cần làm lại; khóa sự kiện ngăn tạo trùng.

Backup dùng scratch local tạm thời bằng khoảng kích thước database. Mặc định database hoạt động tối đa 2 GiB, state 4 GiB và dự trữ ổ local 5 GiB. Kho checkpoint riêng giới hạn 4 GiB, tính cả phần dự trù bản mới; nếu thiếu chỗ thì dừng và giữ bản trước. Hai generation checkpoint nén và bộ kết quả vẫn chiếm dung lượng Drive. Dọn scratch sau mỗi snapshot; không sao chép cache HTTP, file nguồn lớn hoặc log vào backup.

Không chạy đồng thời hai VM hoặc Windows và Colab trên cùng một nhánh dữ liệu. Lock local chỉ bảo vệ các tiến trình cùng filesystem; không phải khóa phân tán giữa máy tính và Drive.

## Theo dõi và kết quả

Ô thu thập in tiến độ và thông tin bản backup mỗi 3 phút. `scan` vẫn chỉ là tiến độ dump lịch sử; `profiles` là bước xét tài khoản. Sau phiên, xem `progress.json`; exit 0 của phiên có giới hạn không chứng minh dataset đã hoàn thành. Khi `status=complete`, chạy ô cuối để kiểm tra và sao chép generation kết quả lên Drive.

API vẫn có thời gian chờ, giới hạn tần suất và có thể yêu cầu xác minh trình duyệt. Chuyển máy giúp giảm việc giữ máy cá nhân bật và chuyển nơi lưu; không bảo đảm tốc độ tăng hoặc hết lỗi truy cập nguồn.

## Kiểm thử

```text
python -X utf8 -B run_tests.py
```

Các kiểm thử cloud dùng database tổng hợp: round-trip dữ liệu/cursor, từ chối ghi đè state hiện có, fallback khi bản mới hỏng, giữ hai generation, lỗi ghi marker, hạn mức dung lượng, manifest chứa đường dẫn không an toàn, và kết thúc phiên có backup cuối. Đây không phải xác nhận đã chạy tài khoản Colab hay đã quét xong nguồn thật.
