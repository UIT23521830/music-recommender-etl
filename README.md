# Music recommendation data pipelines

Repo gồm hai pipeline:

- **[ListenBrainz + MusicBrainz](listenbrainz/README.md):** lịch sử nghe nhiều quốc gia, love, hồ sơ công khai, checkpoint và notebook Colab/Drive. [Mở Colab](https://colab.research.google.com/github/UIT23521830/vietnamese-music-etl/blob/feat/listenbrainz-cloud/listenbrainz/notebooks/listenbrainz_colab.ipynb).
- **MLHD+ ở gốc repo:** pipeline lịch sử Last.fm và danh mục nhạc Việt trước đây, mô tả bên dưới. Hai pipeline dùng nguồn/checkpoint khác nhau.

## Pipeline MLHD+ và danh mục nhạc Việt


Pipeline tạo danh mục bản thu nhạc Việt và lịch sử nghe có thể nối với danh mục bằng `recording_mbid`. Nguồn gồm lịch sử nghe MLHD+, hồ sơ MLHD của McGill và metadata MusicBrainz.

## Luồng dữ liệu

```mermaid
flowchart LR
    M[MusicBrainz] --> T[Ghép mã và lọc ứng viên]
    P[Hồ sơ MLHD] --> T
    H[Lịch sử nghe MLHD+] -->|HTTP Range| T
    T -->|Một giao dịch mỗi đoạn| S[(SQLite)]
    S -->|Offset đã lưu| T
    S --> X[Xuất và kiểm tra JSON]
    X --> O[Danh mục, lượt nghe và tổng hợp]
```

1. **Extract.** `catalog.py` đọc dump MusicBrainz theo luồng và đối chiếu SHA-256 của dump. `scan.py` đọc hồ sơ MLHD rồi yêu cầu từng khoảng byte của TAR MLHD+. Nó chỉ commit tới ranh giới an toàn sau khi xử lý xong các mục TAR trong đoạn.
2. **Transform.** `scan.py` lọc hồ sơ có đủ tuổi, quốc gia và giới tính, tạo mã người nghe từ UUID nguồn và giữ các lượt khớp bản thu hoặc nghệ sĩ ứng viên. `export.py` áp dụng quy tắc xác minh và loại trừ bản thu, rồi nối người nghe, sự kiện và danh mục.
3. **Load.** Mỗi giao dịch lưu sự kiện ứng viên, sổ các đoạn đã đọc và offset tiếp theo trong SQLite. `export.py` đọc một snapshot SQLite để tạo các JSON, kiểm tra khóa, phép nối và tổng đếm rồi ghi `tong-hop.json` sau cùng. Tệp tổng hợp chứa SHA-256 của hai tệp dữ liệu đã kiểm tra.

Đây là **ETL có SQLite làm kho trung gian**. Việc lọc ứng viên diễn ra trước khi ghi vào SQLite. Bước xuất có thể điều chỉnh tiêu chí trên những ứng viên đã lưu, ví dụ loại một bản thu bằng metadata đã đối chiếu.

## Chạy và chạy lại

Chạy các lệnh trong thư mục chứa `pipeline.py` với Python 3.11 trở lên.

```text
python -m pip install -r requirements.txt
python -B -m unittest discover -s tests -v
```

Bộ kiểm thử dùng dữ liệu giả nhỏ và giả lập lỗi mạng. Các lệnh sau làm việc với dữ liệu thật.

```text
python -X utf8 -B pipeline.py run --workers 1 --chunk-mib 32 --ranges-per-batch 2 --max-batches 1
python -X utf8 -B pipeline.py run
python -X utf8 -B pipeline.py check
```

Lệnh đầu dừng có chủ đích sau một đợt, tối đa hai đoạn lịch sử nghe. Lần chạy đầu còn cần đọc hồ sơ và snapshot MusicBrainz để chuẩn bị danh mục. Lệnh thứ hai mở cùng SQLite để tiếp tục, mặc định dùng tám worker, tối đa 128 MiB mỗi yêu cầu và 32 đoạn mỗi đợt. Sau mỗi đợt thành công, nó tạo bản xuất hiện tại. Mặc định quét 16 gói `complete`. Có thể thêm `--include-partial` để xử lý thêm nhóm `partial` và chỉ giữ lượt có mã bản thu khớp trực tiếp với danh mục ở nhóm đó. `run.ps1` là lối vào PowerShell dùng cùng pipeline và giữ các cờ `-Workers`, `-ChunkMiB`, `-RangesPerBatch` và `-IncludePartial`.

- **Lỗi mạng.** Mỗi đoạn gặp lỗi tạm thời được thử lại tối đa hai lần. Khi một đoạn hết retry, chương trình ngừng giao đoạn mới, lưu các đoạn đang xử lý đã hoàn thành và trả mã thoát `1`. Nhật ký ghi tên gói, offset và lỗi. Chạy lại cùng lệnh sau khi kết nối ổn định.
- **Gián đoạn lúc ghi.** `events`, `ranges` và `archives.next_offset` được ghi trong cùng giao dịch. SQLite rollback nếu giao dịch lỗi. Lượt chạy mới đọc checkpoint từ SQLite, kể cả khi `tien-do.json` còn ở mốc cũ. Một khóa SQLite ngăn hai tiến trình ghi cùng thư mục trạng thái.
- **Chống trùng.** Khóa của khoảng byte là `(kind, prefix, start)`. Khóa của lượt nghe là `(user, timestamp, recording)`. Nếu đọc lại đoạn đang dở hoặc gặp sự kiện trùng từ nguồn, bản ghi đã có giữ nguyên. Hai lượt nghe cùng bài ở hai thời điểm vẫn là hai sự kiện.
- **Nguồn thay đổi.** Lượt quét lưu kích thước và ETag mạnh hoặc `Last-Modified` của từng gói. Nó kiểm tra các dấu nhận dạng đó trước khi tiếp tục. Khi đổi snapshot hoặc bộ lọc đầu vào, dùng thư mục trạng thái riêng để giữ phạm vi của lần chạy cũ.
- **Lỗi khi xuất.** Chạy `export` để tái tạo JSON từ các đoạn đã commit. `check` đọc bản tổng hợp và so SHA-256 của hai tệp dữ liệu. Nếu một lần xuất bị ngắt giữa chừng, kiểm tra sẽ báo bộ tệp chưa khớp. Chỉ đưa cả ba tệp của một lần xuất vào bước huấn luyện sau khi `check` thành công.

```text
python -X utf8 -B pipeline.py export --output-dir outputs-reviewed
python -X utf8 -B pipeline.py check --output-dir outputs-reviewed
```

`export` mặc định chạy từ cache và SQLite local. Cờ `--verify-batches N` bật đối chiếu thêm qua API MusicBrainz với ngân sách hữu hạn. Bản thu còn chờ tra hoặc chưa đủ căn cứ xuất hiện trong số liệu tổng hợp. `run --discover-artists` bật bước tìm thêm nghệ sĩ cho trạng thái mới. Thư mục hiện có có thể dùng danh sách nghệ sĩ đã lưu từ trước, kể cả khi nguồn từng thiếu vài trang. Thông tin đó có trong provenance của bản xuất.

Snapshot MusicBrainz mặc định nằm trong `catalog.py`. Nếu kho công khai không còn giữ thư mục đó, đặt biến `MLHD_MUSICBRAINZ_DUMP_URL` thành URL snapshot chứa `work.tar.xz`, `recording.tar.xz` và `SHA256SUMS`. Đặt `MLHD_PIPELINE_HOME` để chọn chỗ lưu riêng cho `data/` và `outputs/`. Khi đổi snapshot, dùng hai biến này cùng một thư mục trạng thái mới. Thư mục trạng thái mặc định của bản clone mới tự tạo khi chạy. Dữ liệu pilot cũ chỉ được dùng khi có trong workspace tương ứng. Chế độ `scan.py --pilot-only` cần checkpoint pilot cũ.

## Tệp và chất lượng dữ liệu

| Tệp | Nội dung |
| --- | --- |
| `data/progress.sqlite3` | Nguồn đã quét, các khoảng byte đã commit, offset tiếp theo, lỗi cuối và lượt nghe ứng viên |
| `data/tien-do.json` | Bản đọc tiến độ để hiển thị trong terminal |
| `data/catalog-base.json`, `data/artists-vn.json`, `data/profiles-complete.json` | Các cache đầu vào cần giữ cùng checkpoint để chạy lại |
| `outputs/catalog-nhac-viet.json` | Tên bản thu (`recording_title`), nghệ sĩ (`artist_credit`), mã và căn cứ phân loại (`match_method`) |
| `outputs/nguoi-nghe-nhac-viet.json` | Hồ sơ gắn mã giả danh và sự kiện nghe theo `recording_mbid`. Tuổi lấy tại thời điểm thu thập MLHD. |
| `outputs/tong-hop.json` | Độ phủ, nguồn, gói đã quét, danh sách loại trừ đã rà và SHA-256 của hai tệp dữ liệu |

`check` kiểm tra tính nhất quán và khóa nối. Độ chính xác của nhãn nhạc Việt phụ thuộc vào metadata và quy tắc lọc. Một phần bản thu được lọc dựa trên tên tiếng Việt và nghệ sĩ. Ví dụ, chính sách xuất loại khỏi nhóm bài hát nhạc Việt bản thu *Mother and Son* vì nhãn tiếng Việt chưa đủ để tách thoại và lời hát. Lý do và nguồn đối chiếu được ghi trong `reviewed_exclusions`. [Thông tin album Night Castle](https://www.trans-siberian.com/products/night-castle)

Các gói lịch sử nghe được xử lý trực tiếp từ mạng, mỗi lần chỉ đọc một khoảng byte. Pipeline kiểm tra ngưỡng **8 GiB ổ trống** trước khi đọc hoặc ghi và đặt hạn mức tệp SQLite **2 GiB**. Mỗi bản xuất lưu tổng số gói đã hoàn tất. Kiểm tra trường `complete_archives_finished` để biết bản xuất đã đủ 16 gói hay mới là dữ liệu giữa chừng.

MetaBrainz ghi MLHD+ chỉ dùng phi thương mại. Đọc điều kiện của các nguồn trước khi phân phối dữ liệu. [Tài liệu cấu trúc MLHD+](https://musicbrainz.org/doc/MLHD%2B) · [Điều kiện sử dụng MLHD+](https://metabrainz.org/datasets/derived-dumps#music-listening-history-dataset)
