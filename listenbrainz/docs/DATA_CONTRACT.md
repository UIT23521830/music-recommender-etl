# Hợp đồng dữ liệu interactions v3 — love hoặc nghe nhiều

Áp dụng khi `source-plan.json.policy.mode = interactions`. Tuổi, giới tính, quốc gia **người nghe** không có trong schema bắt buộc. Metadata country/gender của **nghệ sĩ** là thuộc tính entity âm nhạc, vẫn có thể thu từ nguồn; Group có gender không áp dụng.

## Khóa và đơn vị

- User: `user_id` là username công khai; `listenbrainz_numeric_id` là số ID nối với Spark, đã đối chiếu đúng tài khoản. Không nối theo tuổi/vị trí hay tên hiển thị.
- Bản thu: `recording_mbid`, UUID MusicBrainz. Bài hát cùng tên, bản gốc/cover/remix/live không được gộp chỉ vì tên gần giống. Recording redirect lưu canonical ID riêng với ID nguồn.
- Nghệ sĩ: `artist_mbid`; recording có `artist_mbids` là mảng vì có thể nhiều credit. `artist_credit` giữ chuỗi hiển thị.
- Release: `release_mbid` là edition/release thật liên quan recording. Release có thể khác album nguồn người dùng gửi; không ghi đè `source_release_mbid`.
- Thời gian: `listened_at`, `created` là Unix seconds UTC; `duration_ms` là milliseconds. `release_date` là chuỗi năm, năm-tháng hoặc ngày, đi kèm độ chính xác; không tự thêm 01/01.

## Quy tắc chọn bài và cờ

Giữ recording mapping được nếu **score=1 của user HOẶC user nghe recording đó >500 lượt hợp lệ**. Cờ `is_loved`, `is_high_frequency`, `selection_reason` phân biệt `love_only`, `high_frequency_only`, `both`. Xem [định nghĩa, ví dụ và cách giao dữ liệu](PREFERENCES.md).

Policy v3 dùng thời gian đầu–cuối của **tất cả lịch sử snapshot trước lọc** để xét >60 ngày. Không bắt user có >=2 love. `observed_feedback_score` là 1/null; null không đồng nghĩa score 0/-1. Policy v1/v2 giữ nguyên phép lọc cũ khi resume, không tự chuyển.

## Preferences — preferences.jsonl

Một dòng/user–canonical recording: `user_id`, `listenbrainz_numeric_id`, `recording_mbid`, `user_recording_listen_count`, `is_loved`, `is_high_frequency`, `selection_reason`, `selection_rule`, `listen_threshold_exclusive`, `observed_feedback_score`, `feedback_status`, `count_scope`, `feedback_source`. Bài love không có sự kiện trong snapshot có count=0 và không sinh lượt nghe giả. Mọi recording/artist được giữ vẫn phải mapping hợp lệ.

## Listening history — listens.jsonl

| Field yêu cầu | Kiểu | Quy tắc |
| --- | --- | --- |
| user_id | string | Bắt buộc; nối users |
| recording_mbid | UUID string | Bắt buộc trong đầu ra đã nhận; nối recordings |
| listened_at | integer | Bắt buộc; thời điểm nghe |
| track_name | string | Bắt buộc; dùng kiểm tra mapping |
| artist_name | string | Bắt buộc; dùng kiểm tra credit/ID nghệ sĩ |
| release_name | string hoặc null | Tên album nguồn; null được giữ ở `available` |
| recording_msid | UUID string hoặc null | ID MessyBrainz; có thể thiếu; không đồng nhất với MBID |

Các cột provenance gồm `source_recording_mbid`, `source_release_mbid`, `source_artist_mbids`, `source` (member/row group/row), `mapping_source`, `inserted_at`, `dedup_key_strength`. `user_recording_listen_count` ghi số lượt hợp lệ của cặp (có thể <=500 cho bài love, kể cả 0 nếu không có sự kiện snapshot), `listen_threshold_scope=user-recording` xác định phạm vi đếm. `quality_status`, `mapping_validation`, `missing_fields` giải thích lý do nhận/độ thiếu. MSID được dùng để nối bổ sung chỉ khi cùng user có mapping duy nhất; không tạo MSID nếu nguồn thiếu.

`listens-all-mapped.jsonl` giữ các lượt ứng viên có MBID, gồm cả conflict/metadata thiếu/chưa tra do điều kiện lịch sử. Đó không phải toàn bộ lượt đã xác nhận. Hàng chưa có MBID vẫn nằm trong SQLite; không được đưa vào tập nhận mặc định.

## User feedback — feedback.jsonl

| Field yêu cầu | Kiểu | Quy tắc |
| --- | --- | --- |
| user_id | string | Cùng tài khoản sở hữu feedback |
| recording_mbid | UUID string | Mã canonical đã tra được và nối được nghệ sĩ |
| score | integer | Bản này thu love: bằng 1 |
| created | integer | Unix seconds UTC từ nguồn |
| recording_msid | UUID string hoặc null | Không bắt buộc ở `available` |

Gộp mỗi user + canonical recording, giữ quan sát mới nhất theo created. Hai MBID cũ redirect về cùng recording chỉ tính một love. Giữ `source_recording_mbid`, `mapping_resolution`, `source`, `missing_fields`. Nối MSID chỉ từ bằng chứng cùng tài khoản; love được suy ra theo cách này chỉ được tính khi có lượt nghe mang MBID nguồn tương ứng cũng qua kiểm tra chất lượng cuối. Không dùng liên kết suy ra vòng tròn làm chứng cứ. `mapping_validation` của feedback chỉ là mã đích tra được, không phải xác minh độc lập ý định người dùng bằng audio/tên bài.

## Recording — recordings.jsonl

| Field yêu cầu | Kiểu | Ý nghĩa và độ thiếu |
| --- | --- | --- |
| recording_mbid | UUID string | Khóa bản thu; required để nối |
| title | string hoặc null | Tên MusicBrainz; phải có cho lượt được nhận |
| artist_credit | string hoặc null | Credit hiển thị; phải có cho lượt được nhận |
| artist_mbids | UUID[] | Danh sách nghệ sĩ; các nghệ sĩ phải tra được tên để nhận lượt |
| genres | string[] | Genre trực tiếp recording; [] nếu không có, không mượn genre nghệ sĩ |
| tags | string[] | Tag trực tiếp recording có count dương; [] nếu không có |
| release_date | string hoặc null | YYYY / YYYY-MM / YYYY-MM-DD; giữ độ chính xác thực |
| duration_ms | integer hoặc null | Thời lượng recording, hoặc track length có nguồn nếu đã tra tracklist |
| release_mbid | UUID string hoặc null | Release được MusicBrainz liên kết với recording |
| release_name | string hoặc null | Tên release được chọn, không nhất thiết là edition đã phát |

`metadata_complete` là cờ nghiêm ngặt đủ các trường cũ, **không đồng nhất** với mapping hợp lệ. `missing_fields`, `release_date_precision`, `release_validation_method`, `release_relation_verified`, `release_tracklist_verified`, `sources` tách rõ bằng chứng. `recording_lookup_releases` xác nhận quan hệ qua recording lookup; chỉ `release_tracklist` có tracklist được tra riêng. Không lấy năm của album khác để tự điền ngày.

## Artist — artists.jsonl

Thu `artist_mbid`, `canonical_artist_mbid`, `name`, `type`, `country`, `area`, `gender`, `aliases`, `life_span`, `birth_date`, `formed_date`, `genres`, `tags`, độ chính xác ngày và nguồn. `available` chỉ bắt ID/tên để nối; không loại bài vì nghệ sĩ thiếu country hoặc ngày sinh. `core_complete` giữ định nghĩa cũ ID/tên/type/country để dùng với `complete`. Country nghệ sĩ là primary area theo MusicBrainz, không khẳng định quốc tịch đã xác minh. `field_status` phân biệt known/unknown/not_applicable.

## User — users.jsonl

Định danh + `api_listen_count` sơ bộ, nguồn identity/feedback, thời điểm quan sát, các thống kê sau làm sạch: `retained_listens`, `retained_history_span_days`, `retained_active_days_utc`, `distinct_retained_loved_recordings`, `listen_quality_counts`, `qualified`, `policy`, `retained_user_recording_pairs`, `mapped_listens_before_pair_filter`, `history_first_listened_at`, `history_last_listened_at`, `history_span_days`, `history_active_days_utc`, `activity_history`, `preferred_recordings`, `selection_reason_counts`. Khoảng hoạt động dùng toàn bộ lịch sử snapshot trước lọc; retained_history_span_days chỉ mô tả phần giữ lại. API count không thay thế retained count. Không thu tuổi, giới tính hay country của người nghe ở chế độ này.

`users-all-candidates.jsonl` gồm người qua cổng activity/love sơ bộ, kể cả không đạt cuối. Các tài khoản bị loại ở cổng sơ bộ cùng nguyên nhân vẫn nằm trong SQLite. Không khẳng định các user chưa lưu lịch sử có thể nới điều kiện mà không đọc lại nguồn.

## Trạng thái, điều kiện và kiểm chứng

- `not_selected_by_preference_rule`: lượt mapping hợp lệ nhưng bài không có love quan sát được và số lượt của cặp <=500. `below_user_recording_threshold` vẫn dùng ở policy v2 cũ.
- `mapped`: recording tồn tại, title/credit phù hợp, các credited artist nối được; có thể thiếu descriptor. Chỉ dùng ở `metadata_policy=available`.
- `complete`: qua đầy đủ field theo complete-case, dùng ở `metadata_policy=complete` hoặc chế độ cũ.
- `unmapped`: chưa có MBID; `mapping_metadata_conflict`: tên/artist/phiên bản không qua đối chiếu.
- `recording_not_found`: recording không có kết quả đã dùng; `artist_or_recording_core_missing`: thiếu thông tin entity để nối.
- `metadata_incomplete` / `listen_field_missing`: không đủ yêu cầu strict; `metadata_deferred_history`: không tra vì user không qua điều kiện cần trên lịch sử trước metadata.

Manifest giữ policy, URL/validator nguồn, hash feedback, số dòng/hash/kích thước của tám bảng (policy v3), định nghĩa cờ và checksum README đi kèm, revision đầu vào và giới hạn bằng chứng mapping. Full archive SHA-256 không được tuyên bố vì đọc chọn lọc qua Range. Snapshot hoàn tất chỉ có nghĩa đã duyệt phạm vi nguồn đã ghim; không có nghĩa mọi bài đều map được hay mọi user đủ điều kiện.
