# Music Recommender ETL

**Bản hiện tại — 2.5.0, chia lô:** feedback được lưu thành part nén bất biến, database điều phối nhỏ giữ cursor/job. Chế độ `auto` xử lý từng cohort lịch sử/metadata và thu thêm user xen kẽ, không chờ hết mọi ứng viên. Giữ nguyên policy v4 love/hate và điều kiện >500 lượt/user–recording, hoạt động >60 ngày trước lọc. [Chuyển checkpoint đầy và chạy tiếp trên Kaggle](listenbrainz/docs/SHARDED_KAGGLE.md).

**Checkpoint 2.4 đang đầy:** chuyển đổi có đối chiếu từng cột SQL, raw JSON, nguồn và cursor; giữ ZIP gốc. Không chạy notebook SQLite cũ với checkpoint chia lô. Không khẳng định nguồn toàn cầu vừa mọi quota hoặc có thể tự merge hai VM song song. [Tối ưu API vẫn giữ](listenbrainz/docs/API_OPTIMIZATION.md).

[![ListenBrainz pipeline tests](https://github.com/UIT23521830/music-recommender-etl/actions/workflows/listenbrainz-tests.yml/badge.svg?branch=main)](https://github.com/UIT23521830/music-recommender-etl/actions/workflows/listenbrainz-tests.yml)

Pipeline có checkpoint để xây dựng dữ liệu cho hệ khuyến nghị âm nhạc: lịch sử nghe, love/hate, hồ sơ công khai, metadata bản thu và nghệ sĩ. Không lọc quốc gia người dùng hoặc ngôn ngữ bài hát.

## Hai bản Kaggle hiện tại

| Bản | Nhân khẩu học người nghe | Notebook |
| --- | --- | --- |
| Không nhân khẩu học | Không đọc/lọc tuổi, giới tính, quốc gia | [Tải notebook](listenbrainz/notebooks/music_sharded_without_demographics.ipynb) |
| Có nhân khẩu học | Yêu cầu đủ tuổi, giới tính, quốc gia công khai | [Tải notebook](listenbrainz/notebooks/music_sharded_with_demographics.ipynb) |

Cả hai dùng cùng quy tắc: bài dương khi user love **HOẶC** chính user nghe bản thu >500 lần sau mapping/làm sạch; user hoạt động >60 ngày từ toàn lịch sử trước lọc, không yêu cầu >=2 love. Hate của user đạt điều kiện được thêm riêng, không áp ngưỡng >500 cho bài hate. Metadata available giữ null/[] cho descriptor thiếu; recording/nghệ sĩ phải nối được. Không giới hạn ở mẫu 50 user.

**Chạy tiếp bộ đã chuyển:** tạo private Dataset từ `sharded-checkpoint-....zip` mới nhất → Add Input → giữ `FIRST_RUN=False`, `STAGE='auto'` → Save & Run All. CPU + Internet + Notebook Private. Các lần sau dùng ZIP chia lô mới nhất từ Output đã lưu thành công; giữ nguyên lineage/mode. [Hướng dẫn từng bước](listenbrainz/docs/SHARDED_KAGGLE.md).

Checkpoint khoảng 3 phút, log 10 phút; một phiên tối đa 10 giờ. Mỗi ZIP tự chứa control, parts, completed jobs và worker dở. Chỉ Output/version đã lưu thành công là bền vững. Workspace 12 GiB, coordinator 512 MiB, một worker SQLite 2 GiB, ZIP checkpoint 5 GiB, dự trữ 5 GiB; lô/user hoặc tổng bộ quá lớn vẫn có thể cần backend lớn hơn. Không cắt lịch sử để ép ngưỡng đạt hoặc xóa dữ liệu gốc.

Notebook v4 cũ và notebook chia lô dùng transport khác nhau; source policy v4 giữ nguyên. Notebook cũ còn trong repo để tương thích checkpoint trước đó, không dùng để resume bộ chia lô.

## Cấu trúc

```text
listenbrainz/
  pyproject.toml        # Package, dependencies, CLI entrypoints
  pipeline.py          # Điều phối ETL local
  cloud.py             # Điều phối phiên và backup/restore
  colab_ui.py          # Nhập ZIP lần đầu và lưu kết quả trên Drive
  kaggle_ui.py         # Khôi phục Input và đóng gói Output cho batch Kaggle
  sharded_pipeline.py # Runner chia lô: thu user, quét lịch sử, metadata và export
  sharded_kaggle.py    # Import/restore transport chia lô trên Kaggle
  kaggle_workflow.py   # Transport SQLite v4 trước chia lô
  interactions_ui.py   # Tương thích checkpoint interactions trước v4
  lb_etl/              # I/O, state, profiles, scan, metadata, export
  configs/             # Cấu hình mẫu, không chứa key
  notebooks/           # Notebook Colab và Kaggle
  docs/                # Colab, Kaggle, hiệu năng và đánh giá broker
  tests/               # Fixture, lỗi mạng và khôi phục
.github/workflows/     # Kiểm thử Linux/Windows và cài package
```

## Checkpoint và notebook trước v4

[Hướng dẫn chuyển checkpoint cũ](listenbrainz/docs/KAGGLE.md) chỉ áp dụng cho notebook/checkpoint trước v4. Chọn hai notebook trong bảng trên khi bắt đầu bộ mới có love/hate. Không trộn checkpoint giữa hai mode hoặc giữa các policy.

## Colab và checkpoint trước v4

[Mở notebook trong Colab](https://colab.research.google.com/github/UIT23521830/music-recommender-etl/blob/main/listenbrainz/notebooks/listenbrainz_colab.ipynb) · [Hướng dẫn chuyển checkpoint và dùng Drive](listenbrainz/docs/CLOUD.md)

Chọn CPU, bấm **Runtime → Run all**, cấp quyền Drive và lần đầu chọn `checkpoint-colab.zip` riêng đã chuẩn bị. Notebook tự kiểm tra và lưu checkpoint vào Drive, rồi chạy tiếp. Lần sau tự dùng checkpoint trên Drive, không nhập lại bản Windows cũ. Mặc định chạy đến khi collector kết thúc hoặc bạn dừng, không đặt giới hạn 4 giờ; backup khoảng 3 phút/lần, in tiến độ khoảng 10 phút/lần và giữ hai generation. Lỗi kéo dài không có tiến độ hoặc không lưu được checkpoint vẫn làm chương trình dừng an toàn. Cần dừng Windows trước khi chuyển. Colab có thể kết thúc phiên; chương trình không giữ phiên hoặc vượt giới hạn dịch vụ.

## Luồng dữ liệu

```mermaid
flowchart LR
  F[Feedback dump công khai] --> P[Identity + love/hate; tùy chọn nhân khẩu]
  P --> S[Quét Spark TAR qua HTTP Range]
  S --> D[(SQLite và cursor giao dịch)]
  D --> M[MusicBrainz metadata và kiểm tra mapping]
  M --> E[JSONL và manifest SHA-256]
  D --> B[Online backup, gzip, Drive riêng]
  B --> D
```

- Snapshot nguồn được ghim bằng URL, kích thước và ETag/Last-Modified. Không tải full TAR khoảng 245 GiB về ổ.
- Batches và cursor được commit cùng transaction; có khóa chống trùng sự kiện và một writer cho mỗi state local.
- Trang xác minh MusicBrainz HTTP 200 được giữ là lỗi truy cập tạm thời, không coi user thiếu dữ liệu. Có nghỉ trước khi thử lại và không giải bước xác minh.
- Metadata thiếu hoặc mapping mâu thuẫn có trạng thái rõ ràng; không tự bịa tuổi, thể loại hay ngày phát hành.
- State mặc định tối đa 4 GiB; SQLite 2 GiB; dự trữ ổ local 5 GiB; cache API 128 MiB, dọn phản hồi có thời gian file cũ nhất trước. Chạm ngưỡng sẽ dừng có checkpoint. Không cam kết toàn bộ nguồn vừa trong hạn mức này.
- Backup online giữ các bảng dữ liệu, cursor và provenance, bỏ cache và export suy ra. Nén local, copy `.part` rồi đọc lại kiểm tra SHA-256 trước khi công bố trên Drive. Restore thử bản trước nếu bản mới hỏng và không ghi đè database đã tồn tại. Mất VM chỉ khôi phục được bản đã lưu thành công gần nhất. Export được sinh lại từ database sau restore và tự kiểm tra/copy lên Drive khi hoàn thành.

## Chạy local

Python 3.11 trở lên. Từ thư mục gốc của repo:

```text
cd listenbrainz
python -X utf8 -m pip install .
python -X utf8 -B run_tests.py
listenbrainz-etl run --mode interactions --include-hates
```

`listenbrainz-cloud` cung cấp các lệnh `snapshot`, `restore`, `run` và `bundle` cho phiên cloud. Có thể tiếp tục dùng `python pipeline.py`/`python cloud.py` nếu không cài entrypoint.

Windows có `run.ps1 -ResumeOnNetwork` và `watch.ps1 -IntervalSeconds 180`. Lệnh `run` tiếp tục state hiện có. `scan` chỉ là phần trăm duyệt dump lượt nghe; `eligible` là cổng sơ bộ; `qualified` chỉ được tính sau làm sạch.

## Hiệu năng

Bản không nhân khẩu học bỏ toàn bộ HTML hồ sơ MusicBrainz. Bản có nhân khẩu học kiểm tra trường công khai trước khi thu lịch sử. User v4 mới lấy chung love/hate tối đa 1.000 mục/trang có metadata; tài khoản dở dùng cursor riêng cũ; số love/hate tiến độ cập nhật theo batch thay vì đếm lại toàn bảng. Kiểm tra dung lượng dùng directory-entry metadata; quét lịch sử lọc user trong Arrow trước khi tạo đối tượng Python và ghi SQLite theo lô. Điều kiện dữ liệu, provenance, chống trùng và hạn mức ổ đĩa vẫn giữ nguyên. Có benchmark offline chạy lại được và đối chiếu một member dump thật với thuật toán cũ. Xem [phép đo và giới hạn](listenbrainz/docs/PERFORMANCE.md).

## Điều kiện và đầu ra

User được phát hiện từ feedback dump đã ghim, không phải toàn bộ tài khoản ListenBrainz. Hai mode v4 cùng điều kiện bài và hoạt động ở trên; bản có nhân khẩu học thêm hồ sơ công khai tự khai. Quét HTTP Range giữ cursor giao dịch, không hứa toàn nguồn vừa trong quota hoặc có đủ số user mong muốn.

`LATEST.json` trỏ tới generation đã kiểm tra: users, preferences, listens, feedback, recordings, artists, hates, listens-hated, hate-audit, hate-user-coverage, users-all-candidates và listens-all-mapped; mỗi bảng là JSONL. Có README và manifest SHA-256. `feedback` chứa cả score=1/-1; `preferences` là dương; `hates` có `is_hated=true`. Hate chưa mapping vẫn trong audit, không tạo lượt nghe giả. `also_in_positive_preferences` và thời điểm nguồn phân biệt các quan sát mâu thuẫn. Xem [hợp đồng v4](listenbrainz/docs/KAGGLE_V4.md#đầu-ra).

Local trong `listenbrainz/`: dùng `python pipeline.py run --mode interactions --include-hates` hoặc `--mode demographic --include-hates`. Khi resume chỉ truyền `--state` đúng bộ đã khởi tạo; policy được đóng băng. Lệnh không có `--include-hates` còn phục vụ checkpoint cũ.

## Kiểm thử và phạm vi

[Đánh giá colab-cli-hub](listenbrainz/docs/COLAB_CLI_HUB.md): đã đọc client và chạy kiểm thử giả lập; chưa thử vòng đời VM và lưu checkpoint qua broker. Chức năng lưu Drive của dịch vụ được mô tả trả link công khai, nên cần kiểm tra chế độ riêng tư bằng fixture trước khi đưa dữ liệu người nghe vào. Notebook ở đây dùng tài khoản Google và Drive riêng của người chạy, không dùng broker.

GitHub Actions chạy kiểm thử tổng hợp trên Linux/Windows, không tự thu thập dữ liệu thật. Kiểm thử bao gồm rollback, retry, checkpoint/cursor, xuất atomic, backup/restore, fallback, quota, ZIP nhập lần đầu, mất VM đột ngột, lịch save/report riêng và đối chiếu bản tối ưu với thuật toán cũ. Kiểm thử local không chứng minh đã chạy thành công trên tài khoản Colab/Drive thật hoặc quét hết full dump.

Không commit `state`, SQLite, checkpoint nén, cache, log hoặc dữ liệu người nghe. Kiểm tra điều kiện sử dụng của từng nguồn trước khi phân phối dataset.

[ListenBrainz dumps](https://listenbrainz.readthedocs.io/en/latest/users/listenbrainz-dumps.html) · [MusicBrainz API](https://musicbrainz.org/doc/MusicBrainz_API) · [Giới hạn Colab](https://research.google.com/colaboratory/faq.html) · [Giới hạn Actions](https://docs.github.com/en/actions/reference/limits)

## Tài liệu và prototype trước

- [Hướng dẫn pipeline chi tiết](listenbrainz/README.md).
- [Chuyển checkpoint và chạy Colab](listenbrainz/docs/CLOUD.md).
- [Kaggle dự phòng và Save & Run All](listenbrainz/docs/KAGGLE.md).
- [Phép đo hiệu năng và phạm vi kiểm thử](listenbrainz/docs/PERFORMANCE.md).
- [Tài liệu MLHD+ và nhạc Việt trước đây](docs/legacy-mlhd.md).

Các script MLHD+ ở gốc repo là prototype lịch sử dùng nguồn và checkpoint khác. Pipeline đang phát triển cho dữ liệu âm nhạc toàn cầu nằm trong `listenbrainz/`; khi chạy local, dùng các lệnh trong thư mục này.
