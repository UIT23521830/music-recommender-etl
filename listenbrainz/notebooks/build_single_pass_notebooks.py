"""Generate the current Kaggle notebooks for one shared source history pass."""
import json
from pathlib import Path
from build_sharded_notebooks import cell


def notebook(demographics):
    label='có nhân khẩu học' if demographics else 'không nhân khẩu học'
    intro=f'''# Music Recommender ETL — quét lịch sử chung một lượt — {label}

Code 2.6.0; giữ nguyên policy v4 love/hate và checkpoint đã thu. Một notebook tự chạy:
**thu nốt user → cố định danh sách → quét lịch sử chung → xử lý từng lô local → metadata/export**.
Không quét dump riêng cho mỗi lô 20 user. Tăng số lô xử lý không tạo lượt quét nguồn mới.
Sau lỗi có thể đọc lại một ít của row group/buffer chưa commit; không hứa mỗi byte mạng chỉ tải một lần.

**Lần chuyển từ bản chia lô 2.5:** Private Notebook + CPU/None + Internet ON. Add Input private Dataset
chứa ZIP `sharded-checkpoint-....zip` đã chuyển từ results (5).zip. Không dùng results (5).zip gốc.
Giữ FIRST_RUN=False, STAGE='auto', rồi Save Version → Save & Run All. Đã thu user nào giữ user đó,
giữ cả feedback và cursor đang dở. Hai mode không trộn checkpoint.

**Các phiên tiếp:** Add Input chính Output/version mới nhất đã lưu thành công của notebook này.
Hoặc tải **toàn bộ Output ZIP**, tạo private Dataset và Add Input. Không chỉ lấy file JSON/SQLite backup.
Output tự chứa workspace/parts/history-parts/completed/metadata-parts và checkpoints. Không đổi tên cây thư mục.

Checkpoint khoảng 3 phút/lần (cộng thời gian backup), báo tiến độ 10 phút/lần, phiên chủ động tối đa 10 giờ.
Dữ liệu bất biến đã ở Output; checkpoint không ZIP lại toàn bộ lịch sử mỗi lần. Hai manifest dùng chung
các part bất biến. Chỉ phiên/Output được Kaggle lưu thành công mới bền vững khi VM bị xóa.

Không tải nguyên dump về ổ. Đọc Parquet qua HTTP Range, chỉ lưu lịch sử user cần xét thành Parquet Zstd.
Workspace 14 GiB, cả thư mục Output tối đa 18 GiB, dự trữ ổ 5 GiB; worker SQLite 6 GiB/state 8 GiB.
Đây là giới hạn có chủ đích dưới quota lưu Output, không phải bảo đảm toàn bộ lịch sử toàn cầu vừa ổ.
Chạm giới hạn dừng có trạng thái; không xóa raw đã thu hoặc cắt lịch sử để làm sai điều kiện.
Không cần GPU/key broker; không chạy hai VM/collector cùng lineage và không tự merge hai nhánh.
'''
    config=f'''FIRST_RUN = False  # Checkpoint đã thu: luôn giữ False, kể cả lần đầu mở notebook mới.
WITH_DEMOGRAPHICS = {demographics!r}
STAGE = 'auto'  # Tự thu nốt user, quét lịch sử chung, rồi metadata/export.
READY = False
'''
    setup='''from pathlib import Path
import subprocess, sys, importlib
assert Path('/kaggle/working').is_dir(), 'Notebook này dành cho Kaggle.'
assert sys.version_info >= (3, 11), 'Cần Python >=3.11.'
REPO = Path('/tmp/music-recommender-etl')
if not REPO.exists():
    subprocess.run(['git', 'clone', '--single-branch', '--branch', 'main', 'https://github.com/UIT23521830/music-recommender-etl.git', str(REPO)], check=True)
else:
    changes = subprocess.check_output(['git', '-C', str(REPO), 'status', '--porcelain', '--untracked-files=no'], text=True)
    assert not changes.strip(), 'VM có code chỉnh tay; dùng phiên Save & Run mới để lấy code đã kiểm thử.'
    subprocess.run(['git', '-C', str(REPO), 'fetch', 'origin', 'main'], check=True)
    subprocess.run(['git', '-C', str(REPO), 'checkout', '--detach', 'origin/main'], check=True)
ENTRY = REPO / 'listenbrainz'
print('Code revision:', subprocess.check_output(['git', '-C', str(REPO), 'rev-parse', 'HEAD'], text=True).strip())
subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', '-r', str(ENTRY / 'requirements.txt')], check=True)
sys.path.insert(0, str(ENTRY))
import single_pass
importlib.reload(single_pass)
MODE = 'with-demographics' if WITH_DEMOGRAPHICS else 'without-demographics'
BASE = Path('/kaggle/working/music-single-pass-' + MODE)
ROOT = BASE / 'workspace'
STORE = BASE / 'checkpoints'
INPUTS = Path('/kaggle/input')
single_pass.prepare(ROOT, STORE, INPUTS, first_run=FIRST_RUN, with_demographics=WITH_DEMOGRAPHICS)
READY = True
'''
    run='''assert READY, 'Khôi phục checkpoint phải thành công trước.'
SESSION_EXIT_CODE = single_pass.run(ROOT, STORE, stage=STAGE, hours=10)
print('Session exit code:', SESSION_EXIT_CODE)
print('Giữ toàn bộ Output:', BASE)
'''
    after='''## Theo dõi và tiếp tục

- phase=users: tiếp tục kiểm tra ứng viên; users_checked/users_total tăng. Chưa quét lịch sử.
- phase=global_history: global_scan_percent là tiến độ lượt quét nguồn chung; history_observations
  là số quan sát nguồn đã commit, chưa phải số lượt sạch cuối. Danh sách user đã cố định.
- phase=local_processing: không đọc lại lịch sử nguồn; worker_phase cho biết mapping/recordings/artists,
  jobs_complete tăng khi lô có archive đã kiểm tra. Số user ứng viên có thể đứng yên ở bước này.
- last_saved_manifest chỉ bản lưu gần nhất; status=complete/dataset_complete=true mới là xong toàn bộ.

Kết thúc phiên → chờ version/Output lưu thành công. Xem checkpoints/SINGLE_PASS_SESSION.json
và LATEST_SINGLE_PASS.json. Nếu chưa xong: Edit/new version → Add Input Output/version vừa lưu
(hoặc private Dataset chứa **toàn bộ Output**), giữ FIRST_RUN=False, cùng mode, STAGE='auto',
rồi Save & Run All. Input cũ có thể bỏ để khỏi chọn nhầm phiên; không gắn nhiều lineage.

**Quan trọng:** SINGLE_PASS.json hoặc control.sqlite.bin riêng không đủ để resume. Các manifest
tham chiếu part nằm trong workspace; phải giữ cả cây Output. Không dùng lại notebook chia lô v5/v4
để mở checkpoint single-pass. Không thay chính sách/dump/danh sách user giữa lượt quét.

Kết quả từng lô: workspace/completed/job-....zip; bên trong dataset/ có JSONL + README + manifest,
raw/state.sqlite3 giữ raw của lô để lọc lại. Catalog nhiều lô nối theo MBID; không cộng trùng bài/nghệ sĩ.
Mỗi lô chưa phải toàn bộ bộ dữ liệu. Metadata thiếu descriptor vẫn có null/[] và trạng thái rõ ràng.

Nếu dừng vì dung lượng, giữ Output và last_error; không reset/cắt bớt dữ liệu để chạy qua lỗi.
Hướng dẫn: https://github.com/UIT23521830/music-recommender-etl/blob/main/listenbrainz/docs/SINGLE_PASS_KAGGLE.md
'''
    return {'cells':[cell('markdown',intro,'intro'),cell('code',config,'config'),cell('code',setup,'prepare'),cell('code',run,'run'),cell('markdown',after,'resume')],
            'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'},'language_info':{'name':'python','version':'3.11'},
                        'kaggle':{'accelerator':'none','isInternetEnabled':True}},'nbformat':4,'nbformat_minor':5}


if __name__=='__main__':
    for name,demo in (('with',True),('without',False)):
        p=Path(__file__).parent/f'music_single_pass_{name}_demographics.ipynb'
        p.write_text(json.dumps(notebook(demo),ensure_ascii=False,indent=1)+'\n',encoding='utf-8',newline='\n')
