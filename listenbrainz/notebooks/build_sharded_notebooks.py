"""Generate the two current cohort notebooks; legacy notebooks remain compatible."""
import json
from pathlib import Path


def cell(kind,text,ident):
    item={'cell_type':kind,'id':ident,'metadata':{},'source':text.splitlines(keepends=True)}
    if kind=='code':item.update(execution_count=None,outputs=[])
    return item


def notebook(demographics):
    label='có nhân khẩu học' if demographics else 'không nhân khẩu học'
    intro=f'''# Music Recommender ETL chia lô — {label}

Code 2.5.0, layout sharded/v1, policy v4 giữ nguyên quy tắc love/hate, >500 lượt/user–recording
và khoảng hoạt động >60 ngày từ toàn lịch sử trước lọc. Không giới hạn ở mẫu 50 user.

**Chạy tiếp checkpoint đã chuyển:** chọn CPU, bật Internet, Private. Tạo private Dataset từ đúng
file `sharded-checkpoint-....zip` đã chuẩn bị, **Add Input** Dataset đó, giữ FIRST_RUN=False,
rồi **Save Version → Save & Run All**. Không upload `results (5).zip` hoặc ZIP SQLite cũ 2 GiB.

Một notebook đủ dùng. Mặc định STAGE='auto': xử lý một lô lịch sử/metadata đã sẵn sàng,
rồi thu tiếp tối đa 20 ứng viên mới, niêm phong lô tiếp theo, lặp lại. Không đợi hết 29.799 user.
Các bước trong một lô vẫn có thứ tự; không tự chạy hai VM và không tự merge hai nhánh checkpoint.

Feedback tách thành file nén bất biến, coordinator nhỏ giữ cursor và danh sách lô. Kết quả từng
lô chứa cả raw SQLite để lọc lại, JSONL, README và manifest. Không xóa dữ liệu nguồn để ép vừa quota.
Lô mặc định tối đa 20 user hoặc khoảng 32 MiB feedback thô; user lớn có thể có nhiều part.
Một worker vẫn có giới hạn SQLite 2 GiB và state 4 GiB; một user/lô quá lớn dừng an toàn,
không bị chia cắt lịch sử thành mảnh để tính sai điều kiện >500 hoặc >60 ngày.

Checkpoint khoảng 3 phút/lần (cộng thời gian nén/kiểm tra), log 10 phút/lần, phiên tối đa 10 giờ.
Workspace 12 GiB, ZIP checkpoint tối đa 5 GiB, dự trữ ổ trống 5 GiB. Toàn bộ dữ liệu vẫn hữu hạn:
nếu tổng raw/kết quả vượt quota, cần chuyển kho lớn hơn hoặc kế hoạch lưu Output theo phần;
không bảo đảm mọi user của nguồn toàn cầu vừa trong một Kaggle Dataset/VM.

**Chỉ checkpoint nằm trong version/Output đã lưu thành công là bền vững.** VM bị hủy trước lúc
lưu Output có thể mất phần của phiên đó. Không dùng mã giữ phiên/vượt hạn mức. Không cần key broker.
'''
    config=f'''FIRST_RUN = False  # Giữ False khi dùng checkpoint đã chuyển từ results (5).zip
WITH_DEMOGRAPHICS = {demographics!r}
STAGE = 'auto'  # 'auto' khuyên dùng; 'users' chỉ thu ứng viên; 'process' chỉ xử lý lô đã niêm phong
READY = False
'''
    setup='''from pathlib import Path
import subprocess, sys, importlib
assert Path('/kaggle/working').is_dir(), 'Chạy trên Kaggle.'
assert sys.version_info >= (3, 11), 'Cần Python 3.11 trở lên.'
REPO = Path('/tmp/music-recommender-etl')
if not REPO.exists():
    subprocess.run(['git', 'clone', '--single-branch', '--branch', 'main', 'https://github.com/UIT23521830/music-recommender-etl.git', str(REPO)], check=True)
else:
    changes = subprocess.check_output(['git', '-C', str(REPO), 'status', '--porcelain', '--untracked-files=no'], text=True)
    assert not changes.strip(), 'Code đã sửa trên VM; mở phiên mới để lấy bản đã kiểm thử.'
    subprocess.run(['git', '-C', str(REPO), 'fetch', 'origin', 'main'], check=True)
    subprocess.run(['git', '-C', str(REPO), 'checkout', '--detach', 'origin/main'], check=True)
ENTRY = REPO / 'listenbrainz'
print('Code revision:', subprocess.check_output(['git', '-C', str(REPO), 'rev-parse', 'HEAD'], text=True).strip())
subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', '-r', str(ENTRY / 'requirements.txt')], check=True)
sys.path.insert(0, str(ENTRY))
import sharded_kaggle
importlib.reload(sharded_kaggle)
mode = 'with-demographics' if WITH_DEMOGRAPHICS else 'without-demographics'
ROOT = Path('/tmp/music-sharded-' + mode)
STORE = Path('/kaggle/working/music-sharded-' + mode + '/checkpoints')
INPUTS = Path('/kaggle/input')
sharded_kaggle.prepare(ROOT, STORE, INPUTS, first_run=FIRST_RUN, with_demographics=WITH_DEMOGRAPHICS)
READY = True
'''
    run='''assert READY, 'Bước chuẩn bị checkpoint phải thành công trước.'
SESSION_EXIT_CODE = sharded_kaggle.run(ROOT, STORE, stage=STAGE, hours=10)
print('Session exit code:', SESSION_EXIT_CODE)
print('Output checkpoint directory:', STORE)
'''
    after='''## Theo dõi và chạy phiên kế tiếp

Log có users_checked/users_total, loves/hates (số quan sát đã lưu), jobs_ready/jobs_complete,
active_job, worker_phase, worker_scan_percent, worker_listens và last_saved_file.
Phần trăm scan là của lô đang xử lý, không phải toàn bộ bộ dữ liệu. User đạt cuối chỉ có sau export.

Sau khi version lưu Output thành công: mở `music-sharded-.../checkpoints/SHARDED_SESSION.json`.
Nếu dataset_complete=false, lấy ZIP được chỉ bởi `LATEST_SHARDED.json` (giữ nguyên tên), tạo/cập nhật
private Dataset, Add Input đúng version và Save & Run All với FIRST_RUN=False. Không cần đổi notebook.
Nếu phải bấm Stop: đợi checkpoint cuối/Output lưu xong; nếu Kaggle cắt đột ngột, dùng bản đã lưu gần nhất.

Các ZIP mới tự chứa coordinator, phần feedback đã thu, lô hoàn thành và worker đang dở. Không cần
gắn thêm results (5).zip hoặc giữ nhiều Input khác lineage. Chương trình chọn bản hợp lệ mới nhất,
kiểm tra checksum và từ chối Input sai policy; không tự khởi tạo lại khi thiếu checkpoint.

Checkpoint có thể được Kaggle giải nén; giữ nguyên thư mục chứa SHARDED.json và các file đi kèm.
Không upload riêng JSON hoặc đổi tên file part. Không dùng notebook v4 cũ cho checkpoint chia lô.

Kết quả lô hoàn thành nằm trong checkpoint: `completed/job-....zip`, trong đó `dataset/` chứa
JSONL/README/manifest và `raw/state.sqlite3` giữ lịch sử/feedback/provenance để lọc lại.
Các job có user không giao nhau; recordings/artists có thể lặp giữa job, nối theo MBID khi hợp nhất.
Không gộp checkpoint từ hai VM chạy cùng lineage; hai nhánh không tự hợp nhất.

Hướng dẫn: https://github.com/UIT23521830/music-recommender-etl/blob/main/listenbrainz/docs/SHARDED_KAGGLE.md
'''
    return {'cells':[cell('markdown',intro,'intro'),cell('code',config,'config'),cell('code',setup,'prepare'),
                     cell('code',run,'run'),cell('markdown',after,'resume')],
            'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'},
                        'language_info':{'name':'python','version':'3.11'},'kaggle':{'accelerator':'none','isInternetEnabled':True}},
            'nbformat':4,'nbformat_minor':5}


if __name__=='__main__':
    for name,demo in (('with',True),('without',False)):
        p=Path(__file__).parent/f'music_sharded_{name}_demographics.ipynb'
        p.write_text(json.dumps(notebook(demo),ensure_ascii=False,indent=1)+'\n',encoding='utf-8',newline='\n')
