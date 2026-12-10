# Music Recommender ETL

[![Pipeline tests](https://github.com/UIT23521830/music-recommender-etl/actions/workflows/listenbrainz-tests.yml/badge.svg?branch=main)](https://github.com/UIT23521830/music-recommender-etl/actions/workflows/listenbrainz-tests.yml)

Pipeline có checkpoint để xây dựng dữ liệu hệ khuyến nghị toàn cầu từ ListenBrainz và
MusicBrainz. **Release 2.10.0: lấy tối đa mục tiêu 5.000 user được kiểm tra, mọi bài đủ
metadata và các cờ love/hate/nghe >500 lần.** Không giới hạn ngôn ngữ/quốc gia, không tạo
lịch sử hoặc metadata giả. Chỉ số liệu đã kiểm tra mới được tính vào kết quả.

## Chạy tiếp trên Kaggle

| Mode | Nhân khẩu người nghe | Notebook 2.10 |
| --- | --- | --- |
| interactions | Không đọc/lọc tuổi, giới tính, quốc gia | [5.000 user không nhân khẩu](listenbrainz/notebooks/music_quality_5000_without_demographics.ipynb) |
| demographic | Giữ yêu cầu nhân khẩu của checkpoint mode cũ | [5.000 user có nhân khẩu](listenbrainz/notebooks/music_quality_5000_with_demographics.ipynb) |

Private, CPU/None, Internet ON. Add Input **toàn bộ Output mới nhất đã lưu thành công**
và các Output cũ cung cấp payload. Dừng collector cũ trước, giữ đúng mode, Save Version →
Save & Run All. Notebook ghim tag v2.10.0. [Hướng dẫn từng bước, field và checkpoint](listenbrainz/docs/QUALITY_5000.md).
Không quay về bootstrap 6.759 user khi đã có tiến độ mới; không tự gộp hai nhánh lineage.

Luồng: giữ candidate/feedback/cursor đã thu → chỉ mục toàn nguồn bằng hai cột user_id và
listened_at → đọc tiếp lịch sử từ cursor cũ → chốt từng user sau file CUỐI và đối chiếu tổng
quan sát → mapping/metadata với cache dùng chung → lọc cuối → archive kiểm hash → tăng accepted.
Spark thực tế có thể chia một user qua nhiều file, không giả định thứ tự ID hoặc hết một file
là đủ lịch sử. Chỉ mục có cursor riêng, không tải toàn TAR hoặc ghi lại toàn bộ lịch sử hai lần.
Có thể xử lý user trước khi hết lượt đọc event nếu đã qua file cuối; không hứa điều này với mọi user.

## Quy tắc bộ mới

- User: lịch sử đầy đủ trong pinned snapshot, thời điểm đầu–cuối >60 ngày từ **mọi lượt nghe
  trước lọc**, >=1.000 lượt nghe sạch, >=20 bài đã nghe khác nhau đủ metadata và >=1 love đủ trường đã xác minh. Hate không bắt buộc với từng user.
- Bài: giữ **mọi bài đủ metadata** đã nghe, cả một lượt/chưa đánh giá, đồng thời giữ feedback
  love/hate nối được metadata dù không có listen trong snapshot. Không tự tạo lượt nghe.
- Cờ riêng: is_loved (score=1), is_hated (score=-1), is_high_frequency (>500 lượt sạch của chính
  user với recording), no_feedback_observed. >500 chỉ là cờ; không loại bài ít lượt hoặc cắt 500.
- Recording phải đủ các trường yêu cầu và release có quan hệ thật. **Mọi nghệ sĩ được ghi công**
  phải nối được và đủ hợp đồng artist. Genres/tags thiếu không được tự lấy từ entity khác.
- Metadata nghệ sĩ: dump MusicBrainz chính thức + Wikidata theo lô tối đa 50 QID/request; API MusicBrainz chỉ cho MBID vắng trong dump. Cache dùng chung qua user/phiên. Metadata bài hát vẫn dùng API/cache hiện có.
- Person cần gender/birth_date; Group/Choir/Orchestra cần formed_date. Trường không áp dụng có
  chú giải. Ngày năm/tháng thật có precision, không tự điền ngày giả; aliases=[] hợp lệ.
- Dữ liệu thiếu giữ ở raw/audit để bổ sung sau; final chỉ gồm dòng đạt. Feedback thiếu MSID
  không được giả lập; cờ nguồn vẫn có bằng chứng ở feedback-audit. Xem chú giải trong mỗi archive.

`quality_users_accepted/quality_target` là tiến độ mục tiêu. `global_scan_percent` chỉ vị trí
TAR; có thể dừng dưới100% khi đã đủ user. Snapshot có thể không đủ 5.000 user đáp ứng mọi trường;
source_exhausted_below_target báo số thật. Mẫu ưu tiên chi phí/MBID, không đại diện ngẫu nhiên.

## Lưu trữ và khôi phục

Checkpoint khoảng 3 phút + backup, log 10 phút, phiên 10 giờ. Manifest v4 giữ files mới và
external_files trên Input cũ bằng SHA256, active worker mới độc lập worker cũ. Không đổi source,
universe, cursor hoặc raw khi nâng derivation. Thiếu dependency/hash sai thì dừng, không lùi cursor.
Notebook 2.8 và cũ hơn bị chặn mở v4 để tránh mất phần mới.

Output chỉ phần mới; Input bất biến đọc tại chỗ. Soft workspace 12 GB decimal, hard13 GB,
Output18 GB, dự trữ5 GiB; SQLite/user6 GiB, state8 GiB. Chạm quota dừng có trạng thái, không cắt
lịch sử/xóa raw. Giữ các Output phụ thuộc, tạo notebook phần tiếp riêng để tránh mất version.
**Chỉ version/Output Kaggle lưu thành công mới bền khi VM mất.** Checkpoint không tự upload ra ngoài.

Kết quả mới: workspace/quality-completed/user-<id>.rich-v1.quality.bin chứa dataset JSONL + README +
manifest, raw/state.sqlite3 và RETENTION. QUALITY_DATASET.json liệt kê accepted. Bài/nghệ sĩ
nối/gộp theo MBID; event dedup theo event_key. completed/ cũ vẫn giữ nhưng không tính là kết quả mới.
Không đưa checkpoint hoặc dữ liệu người dùng lên repo công khai. Một scheduler API; không nhân quota
bằng nhiều client. GPU không tăng tốc gọi metadata; cache và xử lý có giới hạn giảm việc lặp lại.

## Luồng cũ 2.8 vẫn được giữ

Notebook [segmented không nhân khẩu](listenbrainz/notebooks/music_segmented_without_demographics.ipynb)
và [có nhân khẩu](listenbrainz/notebooks/music_segmented_with_demographics.ipynb) ghim v2.8.0, phục hồi
bộ cũ theo policy love-or-frequent + nhánh hate. Chúng **không** áp dụng quy tắc mọi bài đủ metadata
của2.9. [Hướng dẫn2.8](listenbrainz/docs/SEGMENTED_KAGGLE.md). Không dùng luồng cũ mở checkpointv4.

## Tương thích checkpoint cũ

Quality 2.10 có lựa chọn nâng 2.9 (`UPGRADE_LEGACY_QUALITY=True`): giữ source, cursor, raw và archive cũ; xét lại user bằng luật >=1.000/20/1 love. Accepted cũ không được cộng thẳng vào accepted mới. Hai loại archive có tên riêng và cùng được giữ trong checkpoint.

Dump nghệ sĩ nén khoảng 1,75 GB, cộng index tối đa 2 GiB; chỉ tải một lần theo chunk có checksum. Nếu có Input index đã tạo bằng 2.10, cấu hình `ARTIST_INDEX` để đọc tại chỗ. Ngắt lúc dựng index chỉ cần giải nén lại cục bộ; không reset lịch sử hoặc tải lại chunk đã lưu. Các chunk/index là dependency cần giữ trong Output.


Giữ nguyên policy/mode/lineage, user, raw feedback API, cursor, completed archive và worker dở.
Khi universe lịch sử đã frozen, tiếp tục nguyên tập đó, không chèn user mới giữa lượt quét.
Quality2.9 nhận checkpoint directory v1/v2/v3 để chuyển tiếp và phát sinh transport v4; không
đổi collection policy cũ. Notebook cũ không mở v4; chỉ mở notebook quality đúng mode. V3/v4
phụ thuộc các Output cũ được liệt kê, không tự chứa toàn bộ. Quy tắc derivation mới ghi riêng.

Checkpoint SQLite 2.4 đang đầy cần [chuyển sang part chia lô](listenbrainz/docs/SHARDED_KAGGLE.md) trước.
[Hướng dẫn single-pass 2.6](listenbrainz/docs/SINGLE_PASS_KAGGLE.md) và notebook cũ giữ để phục hồi các
bộ trước; [bulk 2.7](listenbrainz/docs/BULK_KAGGLE.md) giữ cho phục hồi. Notebook quality 2.10 ở đầu trang là mặc định mới.

## Cấu trúc

```text
listenbrainz/
  pyproject.toml        # Package, dependencies, CLI entrypoints
  pipeline.py          # Điều phối ETL local
  cloud.py             # Điều phối phiên và backup/restore
  colab_ui.py          # Nhập ZIP lần đầu và lưu kết quả trên Drive
  kaggle_ui.py         # Khôi phục Input và đóng gói Output cho batch Kaggle
  quality_pipeline.py # Target user đã xác minh, mọi bài đủ metadata
  single_pass.py      # Luồng cũ: bulk-first -> quét chung -> xử lý local
  lb_etl/segmented.py # Input chỉ đọc + Output phần mới, checkpoint v3/v4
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

[Hướng dẫn chuyển checkpoint cũ](listenbrainz/docs/KAGGLE.md) chỉ áp dụng cho notebook/checkpoint trước v4. Chọn notebook bulk trong bảng trên cho bộ mới có love/hate. Không trộn checkpoint giữa hai mode hoặc giữa các policy.

## Colab và checkpoint trước v4

[Mở notebook trong Colab](https://colab.research.google.com/github/UIT23521830/music-recommender-etl/blob/main/listenbrainz/notebooks/listenbrainz_colab.ipynb) · [Hướng dẫn chuyển checkpoint và dùng Drive](listenbrainz/docs/CLOUD.md)

Chọn CPU, bấm **Runtime → Run all**, cấp quyền Drive và lần đầu chọn `checkpoint-colab.zip` riêng đã chuẩn bị. Notebook tự kiểm tra và lưu checkpoint vào Drive, rồi chạy tiếp. Lần sau tự dùng checkpoint trên Drive, không nhập lại bản Windows cũ. Mặc định chạy đến khi collector kết thúc hoặc bạn dừng, không đặt giới hạn 4 giờ; backup khoảng 3 phút/lần, in tiến độ khoảng 10 phút/lần và giữ hai generation. Lỗi kéo dài không có tiến độ hoặc không lưu được checkpoint vẫn làm chương trình dừng an toàn. Cần dừng Windows trước khi chuyển. Colab có thể kết thúc phiên; chương trình không giữ phiên hoặc vượt giới hạn dịch vụ.

## Luồng dữ liệu

```mermaid
flowchart LR
  F[Feedback dump và bằng chứng ID] --> G[API chỉ phần thiếu]
  G --> U[Cố định user và snapshot]
  U --> S[Một cursor quét full Spark TAR]
  S --> H[History Parquet Zstd]
  H --> W[Cohort local, dedup và MSID gaps]
  W --> M[Metadata recording và mọi nghệ sĩ]
  M --> E[Love / Frequent / Hate + Audit]
  H --> B[Output checkpoint, immutable parts]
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

## Đầu ra và lệnh local của policy v4 cũ

Đoạn này mô tả luồng legacy, không phải quality2.9 ở đầu trang. User được phát hiện từ feedback dump đã ghim, không phải toàn bộ tài khoản ListenBrainz. Hai mode v4 cùng điều kiện bài và hoạt động ở trên; bản có nhân khẩu học thêm hồ sơ công khai tự khai. Quét HTTP Range giữ cursor giao dịch, không hứa toàn nguồn vừa trong quota hoặc có đủ số user mong muốn.

`LATEST.json` trỏ tới generation đã kiểm tra: users, preferences, listens, feedback, recordings, artists, hates, listens-hated, hate-audit, hate-user-coverage, users-all-candidates và listens-all-mapped; mỗi bảng là JSONL. Có README và manifest SHA-256. `feedback` chứa cả score=1/-1; `preferences` là dương; `hates` có `is_hated=true`. Hate chưa mapping vẫn trong audit, không tạo lượt nghe giả. `also_in_positive_preferences` và thời điểm nguồn phân biệt các quan sát mâu thuẫn. Xem [hợp đồng v4](listenbrainz/docs/KAGGLE_V4.md#đầu-ra).

Local trong `listenbrainz/`: dùng `python pipeline.py run --mode interactions --include-hates` hoặc `--mode demographic --include-hates`. Khi resume chỉ truyền `--state` đúng bộ đã khởi tạo; policy được đóng băng. Lệnh không có `--include-hates` còn phục vụ checkpoint cũ.

## Kiểm thử và phạm vi

[Đánh giá colab-cli-hub](listenbrainz/docs/COLAB_CLI_HUB.md): đã đọc client và chạy kiểm thử giả lập; chưa thử vòng đời VM và lưu checkpoint qua broker. Chức năng lưu Drive của dịch vụ được mô tả trả link công khai, nên cần kiểm tra chế độ riêng tư bằng fixture trước khi đưa dữ liệu người nghe vào. Notebook ở đây dùng tài khoản Google và Drive riêng của người chạy, không dùng broker.

Luồng quality2.9 có kiểm thử source projection nhiều member/user, min/max toàn lịch sử,
500/501, love/hate/unrated, metadata mọi artist, mapping conflict, crash giữa metadata,
phục hồi v3→v4 qua VM, dependency/checksum và dừng đúng số user accepted. Kiểm tra đọc-only
metadata mẫu thật có132/280 recording đạt strict; không suy ra có đủ5.000 user từ tỷ lệ này.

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
