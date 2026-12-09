"""Generate notebooks for immutable multi-Output storage, retaining raw evidence."""
import json
from pathlib import Path
from build_bulk_notebooks import notebook as bulk_notebook
from build_sharded_notebooks import cell


def notebook(demographics):
    result=bulk_notebook(demographics)
    label='có nhân khẩu' if demographics else 'không nhân khẩu'
    intro=f'''# Music Recommender ETL 2.8 — nhiều Output — {label}

**Dùng checkpoint/Output mới nhất đã lưu, không quay lại bootstrap.** CPU/None, Internet ON,
Notebook Private. Một collector cho cùng lineage. Không cần GPU/key broker.

Phiên đầu chuyển từ 2.7: Add Input **toàn bộ Output mới nhất đã lưu**. Giữ FIRST_RUN=False.
Sau khôi phục, user/feedback/cursor/bằng chứng cũ còn nguyên; payload cũ được đọc ngay trên Input.
Không chép lại history-parts/parts/bulk-feedback/metadata/completed vào ổ ghi mới.

Phiên tiếp: giữ **mọi Output có payload còn được tham chiếu**, thêm Output mới nhất. Chỉ gắn phần
mới nhất là KHÔNG ĐỦ. REQUIRED_INPUTS.json liệt kê dependency; thiếu file thì dừng, không quay
về cursor cũ. Hãy dùng notebook riêng cho mỗi phần (music-part-001, music-part-002, ...), cùng
notebook mẫu này; tránh thay mất version cũ chứa payload khi gắn Output cùng tên.

Mỗi Output gồm workspace/ chứa phần mới + checkpoints/ chứa SQLite và manifest v3. Dữ liệu thô
thiếu MBID/metadata vẫn giữ. Kết quả đã lọc ở completed/*.job.bin/dataset; raw/state.sqlite3 và
raw/RETENTION.json giữ dữ liệu trước lọc cuối. Không tự tạo thời gian nghe hoặc metadata.

Checkpoint khoảng 3 phút + thời gian backup; log 10 phút; phiên tối đa 10 giờ. Chủ động đề nghị
chuyển Output khi workspace đạt 12 GB (decimal), giới hạn workspace 13 GB, Output 18 GB,
dự trữ filesystem 5 GiB. Các mức là admission guard, không phải tốc độ hay sức chứa toàn nguồn.
Nếu bộ SQL của một lô chạm giới hạn worker riêng, không tự xóa/cắt dữ liệu để chạy qua.

**Chỉ Output/version Kaggle lưu thành công mới bền vững.** VM mất đột ngột có thể mất phần sau
bản đã lưu. Checkpoint không tự upload qua một dịch vụ bên ngoài. Chờ Save & Run lưu Output xong.
'''
    result['cells'][0]=cell('markdown',intro,'intro')
    for item in result['cells']:
        if item['cell_type']!='code':continue
        text=''.join(item['source'])
        text=text.replace("'/kaggle/working/music-bulk-", "'/kaggle/working/music-segmented-")
        text=text.replace('bulk=True)', 'bulk=True, partitioned=True)')
        # Release tag prevents an unrelated future main update changing a run.
        text=text.replace("'--branch', 'main'", "'--branch', 'v2.8.0'")
        text=text.replace("'fetch', 'origin', 'main'", "'fetch', 'origin', 'tag', 'v2.8.0'")
        text=text.replace("'origin/main'", "'v2.8.0'")
        text=text.replace("REPO = Path('/tmp/music-recommender-etl')", "REPO = Path('/tmp/music-recommender-etl-v28')")
        item['source']=text.splitlines(keepends=True)
    result['cells'][-1]=cell('markdown','''## Đọc tiến độ và chuyển phần tiếp theo

1. `prepared/restored_segmented_checkpoint`: so users_checked, feedback_observations,
   history_observations và cursor với Output cũ; source/mode/lineage không đổi.
2. `global_history`: quét nguồn chung tiếp từ cursor. global_scan_percent chỉ vị trí trong TAR,
   không phải tiến độ metadata/toàn pipeline. history_observations chưa phải lượt sạch cuối.
3. `local_processing`: nhập part từ các Input + phần mới; mapping và metadata dùng chung cache.
   Metadata không có trên nguồn để null/[], trạng thái lỗi/thiếu giữ trong raw; chỉ export cuối lọc.
4. `rollover_required`: workspace gần ngân sách, không phải dataset hoàn tất. Đợi Output được lưu.
   `paused` là hết ngân sách thời gian; `dataset_complete=true` mới xong toàn bộ.
5. Giữ phiên này thành một Output riêng, ghi lại tên notebook/version. Tạo notebook phần kế từ mẫu,
   gắn Output này **và tất cả các Output trước còn cần**. FIRST_RUN=False, Save & Run All.
   Các version cũ chỉ chứa backup dư mà không có payload riêng có thể bỏ sau khi xác minh; mặc
   định giữ tất cả để an toàn. Không xóa Input chỉ vì phần đó đã xử lý xong.

Theo dõi local_workspace_bytes, input_payload_bytes, free_gib, last_saved_manifest và last_error.
Manifest v3 là checkpoint điều phối; payload có thể nằm ở nhiều Output. INPUT_MOUNTS.json chỉ là
đường dẫn runtime, được dựng lại khi restore; không lấy file này thay checkpoint.

Hướng dẫn: https://github.com/UIT23521830/music-recommender-etl/blob/main/listenbrainz/docs/SEGMENTED_KAGGLE.md
''','resume')
    return result


if __name__=='__main__':
    for mode,demo in (('with',True),('without',False)):
        p=Path(__file__).parent/f'music_segmented_{mode}_demographics.ipynb'
        p.write_text(json.dumps(notebook(demo),ensure_ascii=False,indent=1)+'\n',encoding='utf-8',newline='\n')
