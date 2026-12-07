# Thu dữ liệu tương tác, giữ tùy chọn nhân khẩu học cũ

**Lưu ý phiên bản:** quy tắc mới nhất là OR (love hoặc nghe >500 lần), thời gian hoạt động tính trước lọc. Xem [PREFERENCES.md](PREFERENCES.md). Nội dung dưới mô tả phiên bản trước, được giữ để giải thích checkpoint cũ.


## Hai chế độ độc lập

| | `demographic` — giữ cách cũ | `interactions` — yêu cầu mới |
| --- | --- | --- |
| Tuổi, giới tính, quốc gia người nghe | Bắt buộc công khai | Không yêu cầu, không gọi trang hồ sơ MusicBrainz |
| Quy tắc mặc định | Giữ nguyên complete-case cũ | Mỗi cặp user–recording có >500 lượt nghe giữ lại; user có khoảng đầu–cuối >60 ngày và >=2 bản thu love riêng biệt |
| Metadata để nhận lượt nghe | Đủ mọi trường theo bộ kiểm tra cũ | Mặc định nhận mapping hợp lệ; trường bổ sung thiếu thì giữ null/[] |
| Release | Tra tracklist trực tiếp | Dùng quan hệ releases của recording lookup; tùy chọn tra tracklist |
| Wikidata nghệ sĩ | Có theo plan cũ | Mặc định không gọi; có thể bật lúc init bằng `--wikidata` |
| State local mặc định | `state` | `state-interactions-pairs` khi chỉ rõ `--mode interactions` |

Lệnh/notebook cũ không đổi. Checkpoint không có khóa `policy` được hiểu là `demographic`; không cần di chuyển hay đặt lại cursor. Khi resume, cấu hình ghim trong plan được dùng nếu không truyền cờ. Truyền chế độ/ngưỡng/chính sách khác với checkpoint sẽ bị từ chối; không tự reset, ghi đè hay nới tập người dùng trên cursor cũ.

**Bản mới bắt đầu bằng state riêng.** Policy v2 mặc định `listen_threshold_scope=user-recording`. Checkpoint interactions v1 vẫn giữ ngưỡng tổng lượt của user khi chạy CLI với `--state` cũ; không được tự đổi thành điều kiện theo cặp. Notebook v2 dùng đường dẫn mới và từ chối checkpoint v1.  Lịch sử của người từng bị bộ lọc nhân khẩu học loại không nằm trong checkpoint cũ. Vì vậy cần quét lại nguồn với tập ứng viên mới. Không cộng tiến độ hoặc số user hai chế độ với nhau. Bản này chưa có lệnh chuyển đổi dữ liệu/cursor giữa hai chính sách.

## Chạy ngay

### Kaggle

1. Lần đầu mở `notebooks/listenbrainz_interactions_kaggle_start.ipynb` trên Kaggle, chọn CPU, Internet On, Private. **Save Version → Save & Run All**. Không cần checkpoint cũ hoặc key.
2. Chờ Kaggle lưu version/Output thành công. Nếu chưa complete, dùng **bản resume** `notebooks/listenbrainz_interactions_kaggle.ipynb`, Add Input là Output interactions mới nhất (hoặc Dataset chứa cặp checkpoint JSON + SQLite gzip), rồi Save & Run All.
3. Bản resume thiếu Input hợp lệ sẽ dừng, không tự làm lại từ đầu. Bản start chỉ dùng cho lần đầu. Nếu Input chứa checkpoint sai chế độ, bản start cũng từ chối, không bỏ qua để chạy mới.

State ở `/tmp/listenbrainz-pair-state`; Output ở `/kaggle/working/listenbrainz-pairs`. Phiên chủ động dừng sau 10 giờ, đóng collector, cố lưu bản cuối và đóng gói Output. Backup khoảng 180 giây; log khoảng 600 giây. Checkpoint trong working **chưa bền vững** cho đến khi Kaggle lưu version thành công; VM chết đột ngột có thể làm mất công việc của phiên chưa lưu. Không cam kết Kaggle tự đồng bộ checkpoint ra ngoài trong lúc chạy.

### Colab

Mở `notebooks/listenbrainz_interactions_colab.ipynb`, chọn CPU → Run all → mount Drive. Lần đầu tự ghim nguồn; lần sau tự phục hồi checkpoint trong `MyDrive/listenbrainz-pairs/checkpoints`. Bộ demographic cũ vẫn ở thư mục riêng. Kết quả hoàn tất vào `MyDrive/listenbrainz-pairs/results`. Colab không có giới hạn giờ do script đặt mặc định; giới hạn và ngắt VM của nền tảng vẫn áp dụng.

### Local PowerShell

Từ thư mục chứa `pipeline.py`:

```powershell
# Bộ cũ: tiếp tục đúng state cũ, không thay chính sách
powershell -NoProfile -ExecutionPolicy Bypass -File .\run.ps1 -ResumeOnNetwork

# Bộ mới: state-interactions-pairs riêng, chạy toàn snapshot tới khi xong/lỗi/ngưỡng tài nguyên
powershell -NoProfile -ExecutionPolicy Bypass -File .\run.ps1 -Mode interactions -ResumeOnNetwork

# Terminal thứ hai: xem bộ mới mỗi 10 phút
powershell -NoProfile -ExecutionPolicy Bypass -File .\watch.ps1 -Mode interactions -IntervalSeconds 600

# Xem một lần hoặc kiểm tra sản phẩm cuối
python -X utf8 -B pipeline.py status --state state-interactions-pairs
python -X utf8 -B pipeline.py check --state state-interactions-pairs
```

Nếu chạy từ repository GitHub, mã này nằm trong thư mục `listenbrainz/`. Không cần chạy collector mới trên local nếu đã chọn Colab/Kaggle. Không khởi chạy full scan trong lúc kiểm thử hoặc khi push GitHub.

## Luồng và điều kiện chính xác

```mermaid
flowchart TD
    F[Feedback dump đã ghim, có checksum] --> S[Ứng viên có feedback dương]
    S --> C[API tổng lượt nghe và nối username với numeric ID]
    C --> L[Love phân trang, commit từng trang]
    L --> P[Chọn ứng viên sơ bộ, không đọc hồ sơ người nghe]
    P --> H[Quét full Spark TAR qua HTTP Range, lọc user trong Arrow]
    H --> D[(SQLite: lịch sử, feedback, cursor, nguồn)]
    D --> R[Nối MSID duy nhất trong cùng tài khoản khi có bằng chứng]
    R --> Q[Điều kiện lịch sử sơ bộ trước metadata]
    Q --> M[MusicBrainz recording, release, nghệ sĩ; mỗi ID tra một lần]
    M --> V[Kiểm tra tên, credit, phiên bản và khóa nối]
    V --> E[Lọc lại sau mapping, xuất generation và checksum]
```

1. **Phạm vi ứng viên:** mọi tài khoản có feedback dương trong feedback dump đã ghim; không phải tất cả tài khoản ListenBrainz. API live cập nhật love tại thời điểm gọi, nên không phải một snapshot đồng thời với listens dump. Không lọc ngôn ngữ, country hay nghệ sĩ.
2. **Sàng sơ bộ:** API tổng listen-count >500 chỉ là điều kiện cần sơ bộ: nếu tổng user <=500 thì không thể có một bài >500. Đây không phải ngưỡng lọc cuối; lấy numeric ID từ endpoint dữ liệu tài khoản công khai, kiểm tra tên đúng tài khoản. Thu mọi trang love (`score=1`, tối đa 1.000 hàng/trang, `metadata=false`) với offset commit. Cần ít nhất hai thực thể feedback có MBID hoặc MSID ở bước sơ bộ; hai MSID có thể trỏ cùng một recording, nên chỉ chốt số love sau canonicalization. Love không có cả hai mã chưa dùng để nối.
3. **Lịch sử:** giữ các sự kiện của ứng viên trong phạm vi full snapshot; có cả hàng thiếu MBID trong SQLite. Event key cũ không đổi: user + timestamp + MSID, hoặc tên nguồn dự phòng khi MSID thiếu. Dữ liệu và cursor commit cùng transaction; đọc lại sau lỗi không nhân đôi. Không tải cả TAR xuống ổ.
4. **Nối bổ sung không gọi mạng:** với hàng thiếu MBID, chỉ điền khi MSID của cùng user xuất hiện với đúng một MBID khác trong lịch sử đã lưu. Nếu MSID trỏ nhiều MBID thì giữ chưa giải quyết. Nguồn ban đầu và phương pháp suy ra vẫn được lưu. Hàng sau nối vẫn phải qua kiểm tra tên/nghệ sĩ. Không suy đoán chỉ bằng tên gần giống, không nối người dùng khác với nhau.
5. **Tiết kiệm metadata:** trước khi gọi MusicBrainz, đếm các lượt có MBID và hoạt động của từng user. User chắc chắn không đủ tổng >500 hoặc >60 ngày không cần tra metadata mới. Không loại riêng MBID chỉ vì trước canonicalization nó có <=500 lượt: nhiều MBID redirect có thể cộng lại thành một recording đạt ngưỡng. Các recording chỉ thuộc nhóm này mang trạng thái `deferred_history`; dữ liệu nghe/feedback không bị xóa. Đây là điều kiện cần, không thay bước lọc cuối.
6. **Mapping và metadata:** recording MBID phải tra được; title và danh sách artist ID (hoặc artist credit khi thiếu ID nguồn) phải khớp qua chuẩn hóa Unicode/case/dấu câu. Không xóa nhãn remix/live để ép khớp. Mỗi nghệ sĩ được credit phải tra được tên và ID. Redirect recording cập nhật khóa chuẩn hóa, giữ ID nguồn. Với love, API cung cấp MBID là đối tượng user đánh dấu; chỉ xác nhận mã tồn tại/nối được, không khẳng định đã xác minh độc lập bản thu người đó định đánh dấu.
7. **Lọc cuối:** tính lại trên sự kiện được giữ. Với mỗi cặp `(user_id, canonical recording_mbid)`, đếm các sự kiện đã qua kiểm tra và yêu cầu `count >500`. Giữ tất cả các lượt của cặp đạt ngưỡng, không cắt còn 500. User cần có ít nhất một cặp đạt, hoạt động `>60`, và số recording love canonical khác nhau `>=2`. Ví dụ A nghe X 700 lần thì giữ 700; B nghe X 100 lần thì không giữ 100 lượt đó của B. Tổng 600 lượt chia cho hai bài 300+300 không đạt. Ngưỡng này không phải độ phổ biến toàn cộng đồng. Love vẫn được đếm riêng trên các recording đã mapping, không tự thêm yêu cầu bài love phải có >500 lượt. `score >1` không phải điều kiện: score dương là **1**, đếm số bài. `span` mặc định là khoảng UTC đầu–cuối của lượt đã mapping; `active-days` là số ngày UTC khác nhau và có cờ riêng.
8. **Xuất:** bảy JSONL cùng manifest. Generation được kiểm tra checksum/số hàng rồi mới cập nhật `LATEST.json`. Catalog có thể rộng hơn tập train, cần nối với `listens.jsonl` và xem trạng thái. Chi tiết trường và độ thiếu ở [DATA_CONTRACT.md](DATA_CONTRACT.md).

## Tùy chọn đầy đủ và thay ngưỡng

Các tùy chọn này đặt khi khởi tạo state mới, không đổi giữa chừng:

```powershell
# Không cần nhân khẩu học, nhưng chỉ nhận bản ghi đủ trường như complete-case
python -X utf8 -B pipeline.py init --state state-interactions-complete --mode interactions --metadata-policy complete --release-validation tracklist
python -X utf8 -B pipeline.py run --state state-interactions-complete

# Đếm >60 ngày nghe khác nhau thay vì khoảng đầu–cuối
python -X utf8 -B pipeline.py init --state state-active-days --mode interactions --activity-metric active-days

# Ví dụ ngưỡng mỗi cặp khác; mặc định vẫn là >500 / >60 / >=2
python -X utf8 -B pipeline.py init --state state-other-rules --mode interactions --min-listens 100 --min-span-days 30 --min-loves 2
```

Trong notebook có `LISTEN_SCOPE = 'user-recording'` cùng các biến tương ứng ở cell đầu. `MIN_LISTENS` là ngưỡng mỗi cặp user–recording. Scope `user` chỉ dành cho việc tái lập cách lọc tổng user trước đây. `available` vẫn thu tất cả field, nhưng chấp nhận thiếu descriptor; `complete` chỉ giữ lượt có đủ field lịch sử và recording, gồm genre/tag, MSID, ngày đủ YYYY-MM-DD cùng artist core theo quy tắc cũ. Đây là lựa chọn về dữ liệu giữ lại, không phải việc bỏ cột khỏi schema.

## Tốc độ, dung lượng và phần không thể hứa

- Bỏ HTML hồ sơ người nghe, country resolution và lỗi browser verification ở bước đó. Endpoint API hoặc metadata vẫn có thể lỗi/giới hạn; retry và checkpoint giữ nguyên.
- Dùng Arrow lọc numeric user ID trước khi chuyển thành Python rows; bỏ row group không chứa ứng viên; ghi SQLite theo batch 2.000 hàng. Chế độ mới chỉ tổng hợp thống kê tiến độ nặng khoảng 10 giây/lần khi scan, thay vì mỗi batch; commit dữ liệu/cursor vẫn ở mỗi batch.
- Tra một lần mỗi ID distinct, dùng connection/cache; ở chế độ `recording` tránh tải tracklist release riêng. Nghệ sĩ chỉ tra sau khi có credit. Không song song bắn request MusicBrainz vượt nhịp mặc định tối thiểu 1,2 giây/host.
- Ước lượng phần metadata riêng: `(recording còn pending + artist chưa tra) × 1,2 giây` mới là chi phí tối thiểu theo nhịp, chưa gồm độ trễ, retries hoặc tracklist. Hàng trăm nghìn ID vẫn có thể mất nhiều ngày. Không cam kết GPU giải quyết được giới hạn API.
- Giữ trần state 4 GiB, SQLite 2 GiB, cache 128 MiB, tối thiểu 5 GiB ổ trống. Các nguồn nhỏ đã xử lý/cache cũ có thể được dọn; **không xóa sự kiện hoặc checkpoint cần để ép chạy hết**. Tập mới rộng hơn có thể chạm trần trước khi hoàn tất. Khi đó di chuyển state sang nơi đủ chỗ và tăng giới hạn có chủ đích; không coi `stopped_capacity` là complete.
- Checkpoint ở store có quota riêng và giữ hai generation hợp lệ. Đang backup có thể cần chỗ cho SQLite tạm + gzip + bản cũ. Đừng tính chỉ dung lượng file nén cuối. Mất điện/VM có thể làm mất phần sau lần lưu checkpoint thành công gần nhất.

Nguồn chính thức: [ListenBrainz dumps](https://listenbrainz.readthedocs.io/en/latest/users/listenbrainz-dumps.html), [Feedback API](https://listenbrainz.readthedocs.io/en/latest/users/api/recordings.html), [MusicBrainz API](https://musicbrainz.org/doc/MusicBrainz_API). Phản hồi API thật lưu URL, thời điểm và provenance; không tải audio và không tạo giá trị giả để đủ cột.
