# Music Recommender ETL

**Quy tắc mới nhất — 2.3.0:** giữ bài khi user **love (`score=1`) HOẶC nghe >500 lần hợp lệ**; gắn `is_loved`, `is_high_frequency`, `selection_reason` (`love_only`, `high_frequency_only`, `both`). Hoạt động >60 ngày tính từ **toàn bộ lịch sử snapshot trước lọc**. Không yêu cầu user có >=2 love. Có bảng `preferences.jsonl` và README giải thích cờ ngay trong bộ xuất. State mới `state-preferences`; [định nghĩa và hướng dẫn](listenbrainz/docs/PREFERENCES.md). Các đoạn mô tả 2.2/complete-case bên dưới là quy tắc cũ, chỉ dùng để resume checkpoint tương ứng.

[![ListenBrainz pipeline tests](https://github.com/UIT23521830/music-recommender-etl/actions/workflows/listenbrainz-tests.yml/badge.svg?branch=main)](https://github.com/UIT23521830/music-recommender-etl/actions/workflows/listenbrainz-tests.yml)

Pipeline có checkpoint để xây dựng dữ liệu cho hệ khuyến nghị âm nhạc: lịch sử nghe, love, hồ sơ công khai, metadata bản thu và nghệ sĩ. Không lọc quốc gia người dùng hoặc ngôn ngữ bài hát.

## Hai chế độ và bản chạy mới

**Bản 2.2.0:** mặc định mới đếm **>500 lượt cho từng cặp user–recording**, giữ hết lượt của cặp đạt. Tổng 300+300 trên hai bài không đạt; không cộng lượt giữa các user. [Quy tắc và ví dụ](listenbrainz/docs/PAIR_THRESHOLD.md). State mới `state-interactions-pairs`; checkpoint cũ giữ quy tắc cũ khi resume rõ đường dẫn.

- **`interactions`:** không đọc/lọc tuổi, giới tính, quốc gia người nghe. Mặc định giữ tất cả lượt của từng cặp user–recording có >500 lượt nghe đã mapping, khoảng đầu–cuối >60 ngày, ít nhất 2 recording love khác nhau; thu mọi field và giữ trạng thái thiếu metadata. Có tùy chọn `complete` nếu chỉ nhận bản ghi đầy đủ.
- **`demographic`:** giữ bộ lọc complete-case, notebook và checkpoint cũ. State không có policy vẫn dùng chế độ cũ. Hai chế độ không dùng chung cursor; đổi chế độ/ngưỡng trên checkpoint sẽ bị từ chối.

**Kaggle lần đầu:** [notebook start interactions](listenbrainz/notebooks/listenbrainz_interactions_kaggle_start.ipynb), CPU + Internet + Private → Save & Run All. **Các lần sau:** [notebook resume interactions](listenbrainz/notebooks/listenbrainz_interactions_kaggle.ipynb), Add Input là Output mới nhất đã lưu thành công. **Colab:** [mở interactions trong Colab](https://colab.research.google.com/github/UIT23521830/music-recommender-etl/blob/main/listenbrainz/notebooks/listenbrainz_interactions_colab.ipynb), tự lưu vào Drive riêng.

[Thiết kế và hướng dẫn](listenbrainz/docs/INTERACTIONS.md) · [Hợp đồng các trường và mapping](listenbrainz/docs/DATA_CONTRACT.md). Local mới: `listenbrainz-etl run --mode interactions`; theo dõi `watch.ps1 -Mode interactions -IntervalSeconds 600`. Không tự khởi chạy quét lớn khi push. Backup khoảng 3 phút, log 10 phút; trần dung lượng vẫn áp dụng, không bảo đảm toàn nguồn vừa trong SQLite 2 GiB.

Các mục notebook và quy tắc complete-case cũ bên dưới vẫn dành cho nhánh `demographic`.

## Cấu trúc

```text
listenbrainz/
  pyproject.toml        # Package, dependencies, CLI entrypoints
  pipeline.py          # Điều phối ETL local
  cloud.py             # Điều phối phiên và backup/restore
  colab_ui.py          # Nhập ZIP lần đầu và lưu kết quả trên Drive
  kaggle_ui.py         # Khôi phục Input và đóng gói Output cho batch Kaggle
  interactions_ui.py   # Start/resume bộ không nhân khẩu học, kiểm tra policy
  lb_etl/              # I/O, state, profiles, scan, metadata, export
  configs/             # Cấu hình mẫu, không chứa key
  notebooks/           # Notebook Colab và Kaggle
  docs/                # Colab, Kaggle, hiệu năng và đánh giá broker
  tests/               # Fixture, lỗi mạng và khôi phục
.github/workflows/     # Kiểm thử Linux/Windows và cài package
```

## Kaggle dự phòng

[Notebook Kaggle](listenbrainz/notebooks/listenbrainz_kaggle.ipynb) · [Hướng dẫn chuyển checkpoint và Save & Run All](listenbrainz/docs/KAGGLE.md)

Gắn checkpoint Colab mới nhất làm private Input, chọn CPU và Internet, rồi Save Version → Save & Run All. Backup local khoảng 3 phút/lần, báo tiến độ 10 phút/lần; batch chủ động kết thúc sau 10 giờ để chừa thời gian lưu Output. Lần sau gắn Output của version đã lưu làm Input để tiếp tục. Checkpoint local chỉ bền vững sau khi Kaggle lưu version thành công; không đồng bộ Drive trong lúc chạy. Không chạy đồng thời với Colab.

## Chạy trên Colab

[Mở notebook trong Colab](https://colab.research.google.com/github/UIT23521830/music-recommender-etl/blob/main/listenbrainz/notebooks/listenbrainz_colab.ipynb) · [Hướng dẫn chuyển checkpoint và dùng Drive](listenbrainz/docs/CLOUD.md)

Chọn CPU, bấm **Runtime → Run all**, cấp quyền Drive và lần đầu chọn `checkpoint-colab.zip` riêng đã chuẩn bị. Notebook tự kiểm tra và lưu checkpoint vào Drive, rồi chạy tiếp. Lần sau tự dùng checkpoint trên Drive, không nhập lại bản Windows cũ. Mặc định chạy đến khi collector kết thúc hoặc bạn dừng, không đặt giới hạn 4 giờ; backup khoảng 3 phút/lần, in tiến độ khoảng 10 phút/lần và giữ hai generation. Lỗi kéo dài không có tiến độ hoặc không lưu được checkpoint vẫn làm chương trình dừng an toàn. Cần dừng Windows trước khi chuyển. Colab có thể kết thúc phiên; chương trình không giữ phiên hoặc vượt giới hạn dịch vụ.

## Luồng dữ liệu

```mermaid
flowchart LR
  F[Feedback dump công khai] --> P[Xét hồ sơ và love]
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
listenbrainz-etl run --state state
```

`listenbrainz-cloud` cung cấp các lệnh `snapshot`, `restore`, `run` và `bundle` cho phiên cloud. Có thể tiếp tục dùng `python pipeline.py`/`python cloud.py` nếu không cài entrypoint.

Windows có `run.ps1 -ResumeOnNetwork` và `watch.ps1 -IntervalSeconds 180`. Lệnh `run` tiếp tục state hiện có. `scan` chỉ là phần trăm duyệt dump lượt nghe; `eligible` là cổng sơ bộ; `qualified` chỉ được tính sau làm sạch.

## Hiệu năng

Bước hồ sơ xét thông tin công khai trước khi gọi listen-count. Feedback lấy 1.000 mục/trang, có cursor giao dịch. Kiểm tra dung lượng dùng directory-entry metadata; quét lịch sử lọc user trong Arrow trước khi tạo đối tượng Python và ghi SQLite theo lô. Điều kiện dữ liệu, provenance, chống trùng và hạn mức ổ đĩa vẫn giữ nguyên. Có benchmark offline chạy lại được và đối chiếu một member dump thật với thuật toán cũ. Xem [phép đo và giới hạn](listenbrainz/docs/PERFORMANCE.md).

## Điều kiện và đầu ra

Bộ nghiêm ngặt yêu cầu cùng user có tuổi, giới tính, country công khai; trên 500 lượt nghe đầy đủ; khoảng từ lượt đầu đến lượt cuối giữ lại trên 60 ngày; ít nhất hai bài love riêng biệt với metadata cần thiết. Không yêu cầu 60 ngày hoạt động khác nhau. Thông tin công khai là dữ liệu tự khai/cộng đồng, không phải xác minh danh tính.

`state/LATEST.json` trỏ đến generation đã kiểm tra gồm `users.jsonl`, `listens.jsonl`, `feedback.jsonl`, `recordings.jsonl`, `artists.jsonl`, `users-all-candidates.jsonl`, `listens-all-mapped.jsonl` và manifest. All-mapped vẫn chứa các bản ghi có cờ thiếu metadata; dùng tập nghiêm ngặt khi cần dữ liệu đủ trường. Không bảo đảm nguồn có đủ 1.000 user đạt toàn bộ điều kiện.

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
