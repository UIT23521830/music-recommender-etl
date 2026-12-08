"""Bulk-first notebooks reuse the tested one-pass history and Output transport."""
import json
from pathlib import Path
from build_single_pass_notebooks import notebook as single_notebook
from build_sharded_notebooks import cell


def notebook(demographics):
    result=single_notebook(demographics)
    label='có nhân khẩu học' if demographics else 'không nhân khẩu học'
    intro=f'''# Music Recommender ETL 2.7 — user/feedback từ dump — {label}

**Chạy một notebook:** bulk dump → API chỉ phần thiếu → một lượt lịch sử chung → mapping/metadata → export.
Giữ đủ checkpoint cũ, love/hate và các quy tắc >500 lượt/user–recording, hoạt động user >60 ngày trước lọc.

**Chuẩn bị:** Private Notebook, CPU/None, Internet ON. Add Input private Dataset chứa sharded-checkpoint ZIP
đã chuyển, hoặc **toàn bộ Output single-pass/bulk mới nhất đã lưu**. Giữ FIRST_RUN=False, đúng mode,
STAGE='auto', rồi Save Version → Save & Run All. Không thu lại user đã hoàn tất; cursor API đang dở
tiếp tục phương pháp cũ. Nếu đã có tiến độ mới hơn 6.759 user, dùng Output mới hơn, không quay về bản cũ.

Dump feedback được tải theo chunk, kiểm SHA256 đầy đủ rồi nhập thành Parquet bất biến. Chỉ đọc
recording feedback; recommendation feedback là loại khác, không biến thành love/hate. Nguồn ID là
raw incremental listen dump có cặp user_name/user_id của nhà phát hành. Tối đa 2 archive ID hữu ích,
mỗi file <=1 GiB, tổng <=1.5 GiB; không tải full dump lịch sử. Các lượt nghe incremental này
**chỉ dùng làm bằng chứng ID**, không cộng vào lượt nghe/hoạt động của snapshot ghim.

API bổ sung khi thiếu/conflict ID, thiếu mã bài, hoặc cần nhân khẩu công khai ở mode demographic.
Dump feedback thực tế có nhiều dòng thiếu cả MBID/MSID: không hứa mọi user đều tránh API. User đó
cần trang API metadata=false gọn để khôi phục mã bài; sau lịch sử, chỉ MSID còn thiếu mới cần lookup
chính xác/trang rich. Không đoán ID từ tên. Love/hate xuất cuối đều phải có recording + mọi nghệ sĩ
nối được; dòng không đủ vào audit, descriptor thiếu vẫn null/[] ở available policy.

Checkpoint khoảng 3 phút sau lần lưu trước cộng thời gian backup; log 10 phút; phiên chủ động 10 giờ.
Output gồm workspace/ + checkpoints/; **không chỉ upload JSON/SQLite backup riêng**. Manifest bulk v2
ngăn notebook cũ bỏ sót bulk data. Chỉ Output/version Kaggle đã lưu thành công là bền vững khi VM mất.

Workspace 14 GiB, tổng Output 18 GiB, coordinator bulk 1 GiB, worker SQLite 6 GiB/state 8 GiB,
dự trữ ổ 5 GiB. Archive nguồn tạm chỉ dọn khi đã xử lý và cả hai snapshot không còn tham chiếu;
raw feedback/history/metadata đã thu vẫn giữ. Bộ toàn cầu quá lớn có thể cần backend lớn hơn.

Không cần GPU/broker key. Một API scheduler dùng chung rate limit; không mở nhiều client/tài khoản
để nhân quota. Xử lý Parquet/Zstd local có thể tận dụng CPU; SQLite/coordinator có một writer.
'''
    result['cells'][0]=cell('markdown',intro,'intro')
    for item in result['cells']:
        if item['cell_type']!='code':continue
        text=''.join(item['source'])
        text=text.replace("/kaggle/working/music-single-pass-","/kaggle/working/music-bulk-")
        text=text.replace('with_demographics=WITH_DEMOGRAPHICS)','with_demographics=WITH_DEMOGRAPHICS, bulk=True)')
        text=text.replace('stage=STAGE, hours=10)','stage=STAGE, hours=10, bulk=True)')
        item['source']=text.splitlines(keepends=True)
    after='''## Theo dõi và phiên tiếp theo

phase=bulk_discovery/bulk_download/bulk_feedback/bulk_identities: đang nhập dump; users_checked có thể
đứng yên. Quan sát bulk_download_bytes/bulk_source_bytes, bulk_feedback_observations,
bulk_verified_identities. Sau đó phase=users xác minh phần còn thiếu và hoàn tất user.
phase=global_history dùng global_scan_percent chung; phase=local_processing là các cohort local,
không quét lịch sử nguồn lại. loves/hates là quan sát nguồn, không phải số cặp unique sau gộp.

Kết thúc phiên: chờ Output/version được Kaggle lưu thành công. Xem checkpoints/SINGLE_PASS_SESSION.json
và LATEST_SINGLE_PASS.json. Nếu dataset_complete=false: Add Input Output/version vừa lưu (hoặc private
Dataset chứa **toàn bộ Output/results.zip**), FIRST_RUN=False, cùng mode, STAGE='auto', Save & Run All.
Không gắn hai lineage, không chạy song song hai collector cùng bộ, không chạy notebook v4/v5/v6 cũ
với checkpoint bulk v2. Backup mới dùng chung raw part, không ZIP lại toàn bộ dataset mỗi 3 phút.

Kết quả: workspace/completed/job-....job.bin là ZIP payload → dataset/ và raw/state.sqlite3.
Đuôi .bin tránh Kaggle tự giải nén archive bên trong khi upload Dataset; không đổi tên trong Output.
hates.recording_mbid nối recordings, rồi artist_mbids nối artists; lỗi mapping nằm hate-audit.
Nguồn feedback là snapshot có ngày riêng; API cũ/mới có thời điểm riêng, không tuyên bố một live snapshot.

Hướng dẫn: https://github.com/UIT23521830/music-recommender-etl/blob/main/listenbrainz/docs/BULK_KAGGLE.md
'''
    result['cells'][-1]=cell('markdown',after,'resume')
    return result


if __name__=='__main__':
    for mode,demo in (('with',True),('without',False)):
        path=Path(__file__).parent/f'music_bulk_{mode}_demographics.ipynb'
        path.write_text(json.dumps(notebook(demo),ensure_ascii=False,indent=1)+'\n',encoding='utf-8',newline='\n')
