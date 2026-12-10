"""Pinned quality-user derivation notebooks; legacy collection policy stays frozen."""
import json
from pathlib import Path
from build_sharded_notebooks import cell


def notebook(demographics):
    label='có nhân khẩu' if demographics else 'không nhân khẩu'
    intro=f'''# Music ETL 2.10 — user chất lượng và dump nghệ sĩ — {label}

**Dùng tiếp Output mới nhất đã lưu thành công, không bắt đầu lại.** Private Notebook,
CPU/None, Internet ON. Dừng collector cũ trước; Add Input toàn bộ Output mới nhất và
mọi Output trước cung cấp payload. Giữ nguyên tên/cây thư mục, không chỉ gắn JSON backup.
Notebook này nâng derivation riêng, giữ nguồn, universe, API cursor, raw và worker cũ.

Mục tiêu: user có khoảng nghe đầu–cuối >60 ngày trên toàn lịch sử snapshot; giữ **mọi bài
đủ metadata**, gồm love, hate và chưa quan sát feedback. `is_high_frequency` (>500 lượt
sạch/user–recording) là cờ, KHÔNG loại các bài <=500. Love/hate là cờ độc lập từ score thật.
Mỗi user phải có >=1.000 lượt nghe sạch, >=20 bài đã nghe khác nhau đủ metadata và >=1 love
đủ trường đã xác minh. Khoảng hoạt động phải >60 ngày; không bắt từng user có hate.
Metadata nghệ sĩ lấy từ dump chính thức, bổ sung Wikidata theo lô tối đa 50 QID/request,
chỉ gọi API MusicBrainz khi MBID không có trong dump. Bài hát vẫn dùng API/cache hiện có.

Lập chỉ mục nhẹ toàn nguồn bằng hai cột user_id/listened_at để biết file CUỐI và tổng quan sát
của mỗi user; lịch sử cũ vẫn tiếp từ cursor. Spark có thể tách một user qua nhiều file. Chỉ đưa
sang metadata sau file cuối và khớp số quan sát; không hứa đủ user trước khi hết TAR. Ưu tiên
user vừa phải/có nhiều MBID; dừng khi đủ 5.000 user được kiểm tra và xuất thành công.
Không bảo đảm snapshot có đủ 5.000 user đáp ứng bộ trường nghiêm ngặt.

`genres/tags` nhạc và nghệ sĩ phải có dữ liệu nguồn. Person cần gender/birth_date; Group cần
formed_date; trường không áp dụng có chú giải. Không giả metadata, không tự điền ngày 01/01.
Mọi nghệ sĩ được ghi công đều phải nối được. Chi tiết: README trong từng archive và QUALITY_5000.md.

Checkpoint khoảng 3 phút + thời gian backup, log 10 phút, phiên 10 giờ. Chủ động chuyển Output
ở workspace 12 GB decimal (hard 13 GB), Output 18 GB, dự trữ 5 GiB. Input cũ đọc tại chỗ.
**Checkpoint trên VM chỉ bền khi Kaggle lưu Output/version thành công.** Sau khi dừng phải chờ lưu xong.
Không tự upload ra dịch vụ khác; không dùng GPU hoặc nhiều client để nhân quota.
'''
    config=f'''WITH_DEMOGRAPHICS = {demographics!r}
TARGET_USERS = 5000
MIN_COMPLETE_LISTENED_TRACKS = 20
UPGRADE_LEGACY_QUALITY = True  # Giữ raw/cursor/archive cũ; xét lại theo luật mới.
ARTIST_INDEX = None  # Có thể điền đường dẫn Input tới index v2.10 đã tạo trước.
READY = False
'''
    setup='''from pathlib import Path
import subprocess, sys
assert Path('/kaggle/working').is_dir(), 'Notebook dành cho Kaggle.'
assert sys.version_info >= (3, 11), 'Cần Python >=3.11.'
REPO = Path('/tmp/music-recommender-etl-v210')
TAG = 'v2.10.0'
if not REPO.exists():
    subprocess.run(['git', 'clone', '--single-branch', '--branch', TAG, 'https://github.com/UIT23521830/music-recommender-etl.git', str(REPO)], check=True)
else:
    changes = subprocess.check_output(['git', '-C', str(REPO), 'status', '--porcelain', '--untracked-files=no'], text=True)
    assert not changes.strip(), 'Code đã sửa tay; dùng phiên Save & Run mới.'
    subprocess.run(['git', '-C', str(REPO), 'fetch', 'origin', 'tag', TAG], check=True)
    subprocess.run(['git', '-C', str(REPO), 'checkout', '--detach', TAG], check=True)
ENTRY = REPO / 'listenbrainz'
for name, module in list(sys.modules.items()):
    if name in ('single_pass', 'quality_pipeline') or name == 'lb_etl' or name.startswith('lb_etl.'):
        filename = getattr(module, '__file__', None)
        assert filename and Path(filename).resolve().is_relative_to(ENTRY.resolve()), 'VM đã import code cũ. Restart Session hoặc dùng Save & Run mới.'
print('Code revision:', subprocess.check_output(['git', '-C', str(REPO), 'rev-parse', 'HEAD'], text=True).strip())
subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', '-r', str(ENTRY / 'requirements.txt')], check=True)
sys.path.insert(0, str(ENTRY))
import quality_pipeline
import os
if ARTIST_INDEX:
    assert Path(ARTIST_INDEX).is_file(), 'Không thấy index nghệ sĩ trong Input.'
    os.environ['MUSIC_MB_ARTIST_DUMP'] = str(ARTIST_INDEX)
else:
    os.environ.pop('MUSIC_MB_ARTIST_DUMP', None)
MODE = 'with-demographics' if WITH_DEMOGRAPHICS else 'without-demographics'
BASE = Path('/kaggle/working/music-quality-5000-' + MODE)
ROOT = BASE / 'workspace'
STORE = BASE / 'checkpoints'
INPUTS = Path('/kaggle/input')
quality_pipeline.prepare(ROOT, STORE, INPUTS, target=TARGET_USERS,
    min_tracks=MIN_COMPLETE_LISTENED_TRACKS, with_demographics=WITH_DEMOGRAPHICS,
    rich=True, upgrade_legacy=UPGRADE_LEGACY_QUALITY)
READY = True
'''
    run='''assert READY, 'Khôi phục/nâng checkpoint phải thành công trước.'
SESSION_EXIT_CODE = quality_pipeline.run(ROOT, STORE, hours=10, checkpoint_seconds=180, progress_seconds=600)
print('Session exit code:', SESSION_EXIT_CODE)
print('Giữ TOÀN BỘ Output:', BASE)
assert SESSION_EXIT_CODE in (0, 130), 'Xem last_error trong QUALITY_SESSION.json; giữ Output để tiếp tục, không reset.'
'''
    after='''## Đọc log và chạy phần tiếp

- `quality_users_accepted/quality_target`: số user đã qua kiểm tra và có archive kiểm checksum.
  `quality_percent` là tiến độ mục tiêu 5.000. `users_checked` là ứng viên cũ, không phải kết quả.
- `quality_source_index`: đọc hai cột toàn nguồn, source_index_percent là tiến độ chỉ mục.
  Không reset cursor lịch sử; chỉ mục cũng có checkpoint riêng.
- `quality_history_index`: lập chỉ mục dữ liệu đã thu, làm một lần/part. `quality_source_history` /
  `global_history`: đọc tiếp nguồn. `global_scan_percent` chỉ vị trí TAR, không phải tiến độ mục tiêu.
- `quality_user_history`, `quality_user_metadata`, `quality_user_export`: đang hoàn thành từng user.
  Artist dump chỉ tải một lần theo chunk kiểm hash; cache artist/Wikidata được giữ qua phiên.
  Nếu bị ngắt lúc dựng index, chỉ giải nén lại các chunk cục bộ; không reset lịch sử nghe.
- `dataset_complete=true` / `target_reached=true`: đủ mục tiêu. `source_scan_complete` có thể false.
  `source_exhausted_below_target`: đã hết nguồn nhưng chưa đủ; báo số thật, không tự nới trường.
- `paused` / `rollover_required`: chưa xong. Chờ Kaggle lưu Output thành công. Tạo notebook phần kế
  (ví dụ quality-part-002), gắn Output này **và toàn bộ phần trước còn được tham chiếu**, rồi Save & Run All.
  Giữ đúng mode; không cần tải dữ liệu về máy. Không chạy lại bootstrap hoặc notebook 2.8 với checkpoint v4.

Kết quả: `workspace/quality-completed/user-<id>.quality.bin` là ZIP payload, gồm `dataset/*.jsonl`,
README và manifest, cùng `raw/state.sqlite3` trước lọc. `QUALITY_DATASET.json` liệt kê archive được chấp nhận;
không dùng thư mục completed cũ làm kết quả mới. Recording/artist dùng MBID để nối và gộp trùng khi tổng hợp.
`checkpoints/checkpoint-*/SINGLE_PASS.json` v4 + REQUIRED_INPUTS.json là manifest điều phối/dependency.
Đừng chỉ lấy một JSON làm checkpoint. Giữ cả Output; dữ liệu raw thiếu nằm trong source parts và archive.

Hướng dẫn: https://github.com/UIT23521830/music-recommender-etl/blob/v2.10.0/listenbrainz/docs/QUALITY_5000.md
'''
    return {'cells':[cell('markdown',intro,'intro'),cell('code',config,'config'),cell('code',setup,'prepare'),cell('code',run,'run'),cell('markdown',after,'resume')],
        'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'},'language_info':{'name':'python','version':'3.11'},
                    'kaggle':{'accelerator':'none','isInternetEnabled':True}},'nbformat':4,'nbformat_minor':5}


if __name__=='__main__':
    for mode,demo in (('with',True),('without',False)):
        p=Path(__file__).parent/f'music_quality_5000_{mode}_demographics.ipynb'
        p.write_text(json.dumps(notebook(demo),ensure_ascii=False,indent=1)+'\n',encoding='utf-8',newline='\n')
