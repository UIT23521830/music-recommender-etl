# Music Recommender ETL

[![ListenBrainz pipeline tests](https://github.com/UIT23521830/music-recommender-etl/actions/workflows/listenbrainz-tests.yml/badge.svg?branch=main)](https://github.com/UIT23521830/music-recommender-etl/actions/workflows/listenbrainz-tests.yml)

Pipeline có checkpoint để xây dựng dữ liệu hệ khuyến nghị âm nhạc từ ListenBrainz và MusicBrainz.
Không giới hạn quốc gia/ngôn ngữ. **Bản hiện tại 2.6.0: một lượt quét lịch sử chung**, chia dữ liệu
lưu và xử lý thành cohort local; không quét nguồn lại cho mỗi lô 20 user.

## Notebook Kaggle hiện tại

| Mode | Nhân khẩu học người nghe | Notebook |
| --- | --- | --- |
| interactions | Không đọc/lọc tuổi, giới tính, quốc gia | [Không nhân khẩu](listenbrainz/notebooks/music_single_pass_without_demographics.ipynb) |
| demographic | Yêu cầu đủ tuổi, giới tính, quốc gia công khai | [Có nhân khẩu](listenbrainz/notebooks/music_single_pass_with_demographics.ipynb) |

**Chạy tiếp bộ đã thu:** Private Notebook + CPU/None + Internet ON. Add Input private Dataset chứa
ZIP chia lô 2.5 đã chuyển, hoặc toàn bộ Output single-pass đã lưu của phiên trước. Giữ FIRST_RUN=False,
đúng mode, STAGE='auto', rồi Save Version → Save & Run All. [Hướng dẫn từng bước](listenbrainz/docs/SINGLE_PASS_KAGGLE.md).

Luồng: **thu nốt user → cố định tập user/nguồn → quét lịch sử chung → xử lý cohort local → metadata/export**.
Feedback và cursor cũ được giữ, không thu lại user đã xong. Các HTTP range/buffer chưa commit có thể
đọc lại khi retry/resume; không hứa mỗi byte mạng đúng một lần. Không tự merge hai VM chạy song song.

Quy tắc dương giữ nguyên policy v4: user love score=1 **HOẶC** chính user nghe recording >500 lần
sau làm sạch/mapping, có cờ love/frequent/both. Hoạt động user >60 ngày từ toàn lịch sử nguồn ghim
trước lọc bài. Không yêu cầu tổng user >500 hoặc >=2 love. Hate score=-1 thêm riêng, không áp >500.
Recording/nghệ sĩ phải nối được; metadata available giữ null/[] và trạng thái khi descriptor thiếu.

Checkpoint khoảng 3 phút sau lần lưu trước cộng thời gian backup; log 10 phút; phiên chủ động 10 giờ.
Immutable feedback/history/metadata ở Output và được các manifest dùng chung: không ZIP lại toàn bộ
lịch sử mỗi lần lưu. Các phiên sau gắn **toàn bộ Output** qua Add Input; một JSON/backup riêng không đủ.
Chỉ Output/version nền tảng đã lưu thành công là bền vững khi VM bị xóa.

Workspace 14 GiB, tổng Output 18 GiB, worker SQLite 6 GiB/state 8 GiB, dự trữ ổ 5 GiB, coordinator
512 MiB; chạm ngưỡng dừng có trạng thái. Không tải full TAR về ổ, không cắt lịch sử làm sai ngưỡng,
không xóa raw đã thu để ép vừa quota. Toàn bộ lịch sử gần 30.000 user có thể cần backend lớn hơn.

## Tương thích checkpoint cũ

Checkpoint chia lô 2.5 được nhập nguyên feedback/cursor, completed archive và worker dở; giữ nguyên
policy/mode/lineage. Notebook single-pass mới dùng directory snapshot trên Output. Không chạy lại
notebook chia lô v5/v4 với checkpoint single-pass.

Checkpoint SQLite 2.4 đang đầy cần [chuyển đổi sang part chia lô](listenbrainz/docs/SHARDED_KAGGLE.md) trước.
Các notebook và hướng dẫn cũ được giữ để phục hồi nguồn cũ; không phải lựa chọn mặc định cho bộ mới.
[Tối ưu API](listenbrainz/docs/API_OPTIMIZATION.md) và các quy tắc mapping/dữ liệu vẫn được giữ.

## Cấu trúc

```text
listenbrainz/
  pyproject.toml        # Package, dependencies, CLI entrypoints
  pipeline.py          # Điều phối ETL local
  cloud.py             # Điều phối phiên và backup/restore
  colab_ui.py          # Nhập ZIP lần đầu và lưu kết quả trên Drive
  kaggle_ui.py         # Khôi phục Input và đóng gói Output cho batch Kaggle
  single_pass.py      # Runner hiện tại: user -> quét chung -> xử lý local
  sharded_pipeline.py # Runner chia lô 2.5, tương thích nguồn cũ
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

[Hướng dẫn chuyển checkpoint cũ](listenbrainz/docs/KAGGLE.md) chỉ áp dụng cho notebook/checkpoint trước v4. Chọn notebook single-pass trong bảng trên cho bộ mới có love/hate. Không trộn checkpoint giữa hai mode hoặc giữa các policy.

## Colab và checkpoint trước v4

[Mở notebook trong Colab](https://colab.research.google.com/github/UIT23521830/music-recommender-etl/blob/main/listenbrainz/notebooks/listenbrainz_colab.ipynb) · [Hướng dẫn chuyển checkpoint và dùng Drive](listenbrainz/docs/CLOUD.md)

Chọn CPU, bấm **Runtime → Run all**, cấp quyền Drive và lần đầu chọn `checkpoint-colab.zip` riêng đã chuẩn bị. Notebook tự kiểm tra và lưu checkpoint vào Drive, rồi chạy tiếp. Lần sau tự dùng checkpoint trên Drive, không nhập lại bản Windows cũ. Mặc định chạy đến khi collector kết thúc hoặc bạn dừng, không đặt giới hạn 4 giờ; backup khoảng 3 phút/lần, in tiến độ khoảng 10 phút/lần và giữ hai generation. Lỗi kéo dài không có tiến độ hoặc không lưu được checkpoint vẫn làm chương trình dừng an toàn. Cần dừng Windows trước khi chuyển. Colab có thể kết thúc phiên; chương trình không giữ phiên hoặc vượt giới hạn dịch vụ.

## Luồng dữ liệu

```mermaid
flowchart LR
  F[Feedback và user còn chờ] --> U[Cố định tập user và nguồn]
  U --> S[Một cursor quét Spark TAR qua HTTP Range]
  S --> H[Immutable history Parquet Zstd]
  H --> W[Cohort local và event dedup]
  W --> M[MusicBrainz mapping và metadata cache chung]
  M --> E[JSONL + raw SQLite + manifest từng cohort]
  H --> B[Output snapshot: coordinator và worker backup]
  B --> S
```

- Snapshot nguồn được ghim bằng URL, kích thước và ETag/Last-Modified. Không tải full TAR khoảng 245 GiB về ổ.
- Batches và cursor được commit cùng transaction; có khóa chống trùng sự kiện và một writer cho mỗi state local.
- Trang xác minh MusicBrainz HTTP 200 được giữ là lỗi truy cập tạm thời, không coi user thiếu dữ liệu. Có nghỉ trước khi thử lại và không giải bước xác minh.
- Metadata thiếu hoặc mapping mâu thuẫn có trạng thái rõ ràng; không tự bịa tuổi, thể loại hay ngày phát hành.
- Runner SQLite/Colab cũ: state mặc định tối đa 4 GiB; SQLite 2 GiB; dự trữ ổ local 5 GiB; cache API 128 MiB, dọn phản hồi có thời gian file cũ nhất trước. Chạm ngưỡng sẽ dừng có checkpoint. Không cam kết toàn bộ nguồn vừa trong hạn mức này.
- Runner SQLite/Colab cũ: backup online giữ các bảng dữ liệu, cursor và provenance, bỏ cache và export suy ra. Nén local, copy `.part` rồi đọc lại kiểm tra SHA-256 trước khi công bố trên Drive. Restore thử bản trước nếu bản mới hỏng và không ghi đè database đã tồn tại. Mất VM chỉ khôi phục được bản đã lưu thành công gần nhất. Export được sinh lại từ database sau restore và tự kiểm tra/copy lên Drive khi hoàn thành.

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
