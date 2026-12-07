"""Generate the two current Kaggle notebooks from one reviewed workflow."""
import json
from pathlib import Path


def cell(kind, text, ident):
    result = {'cell_type': kind, 'id': ident, 'metadata': {}, 'source': text.splitlines(keepends=True)}
    if kind == 'code':
        result.update(execution_count=None, outputs=[])
    return result


def notebook(with_demographics):
    label = 'có nhân khẩu học' if with_demographics else 'không nhân khẩu học'
    intro = f'''# Music Recommender ETL — Kaggle {label}

Phiên bản 2.4.1 / policy v4: cùng một luồng love (`score=1`), bài được chính user nghe >500 lần,
và hate (`score=-1`) có nhãn riêng, nối metadata bài và nghệ sĩ MusicBrainz.
Khoảng hoạt động user >60 ngày tính từ toàn lịch sử trước khi lọc bài. Không yêu cầu >=2 love.
Hai notebook chỉ khác yêu cầu tuổi, giới tính, quốc gia công khai của user.
Code tối ưu vẫn chạy tiếp checkpoint 2.4.0: user mới gộp request love/hate, user dở giữ cursor cũ.

**Lần đầu:** giữ `FIRST_RUN=True`, không cần checkpoint/Input. Chọn CPU, bật Internet,
giữ Notebook Private rồi **Save Version → Save & Run All**.
**Lần sau:** đặt `FIRST_RUN=False`; tạo private Dataset từ `checkpoint-latest.zip` mới nhất
trong Output đã lưu thành công, **Add Input** Dataset đó rồi Save & Run All.
Nếu đã có checkpoint hợp lệ thì luôn ưu tiên resume, kể cả khi FIRST_RUN còn True.
FIRST_RUN=False và thiếu checkpoint sẽ báo lỗi, không tự thu lại từ đầu.

Checkpoint local khoảng 3 phút/lần, tiến độ 10 phút/lần; mỗi batch chủ động dừng sau 10 giờ
để Kaggle có thời gian lưu Output. **Chỉ Output/version đã lưu thành công mới là bản bền vững.**
VM bị hủy đột ngột có thể mất tiến độ của phiên chưa xuất Output. Không có mã giữ/vượt phiên.

Không tải full TAR về ổ. State tối đa 4 GiB, SQLite 2 GiB, checkpoint 4 GiB và dự trữ 5 GiB;
chạm quota thì dừng có checkpoint. Chạy lại với cùng quota không khắc phục thiếu dung lượng;
toàn nguồn có thể cần backend lưu trữ lớn hơn. Không giới hạn ở 50 user như mẫu local.

Metadata descriptor thiếu được giữ null/[]; mapping recording/nghệ sĩ vẫn bắt buộc.
Bản có nhân khẩu học có thể ít user hơn/chậm hơn do trường công khai thiếu hoặc trang xác minh.
Không chạy song song hai collector trên cùng bộ dữ liệu. Không cần token/broker key.
'''
    config = f'''# Chỉ sửa FIRST_RUN=False từ lần chạy tiếp theo.
FIRST_RUN = True
WITH_DEMOGRAPHICS = {with_demographics!r}
READY = False
'''
    bootstrap = '''from pathlib import Path
import subprocess, sys
assert sys.version_info >= (3, 11), 'Cần Python 3.11 trở lên.'
assert Path('/kaggle/working').is_dir(), 'Chạy notebook trong Kaggle.'
REPO = Path('/tmp/music-recommender-etl')
if not REPO.exists():
    subprocess.run(['git', 'clone', '--single-branch', '--branch', 'main', 'https://github.com/UIT23521830/music-recommender-etl.git', str(REPO)], check=True)
else:
    changed = subprocess.check_output(['git', '-C', str(REPO), 'status', '--porcelain', '--untracked-files=no'], text=True)
    assert not changed.strip(), 'Code trên VM đã sửa; dùng batch mới để lấy bản đã kiểm thử.'
    subprocess.run(['git', '-C', str(REPO), 'fetch', 'origin', 'main'], check=True)
    subprocess.run(['git', '-C', str(REPO), 'checkout', '--detach', 'origin/main'], check=True)
ENTRY = REPO / 'listenbrainz'
print('Code revision:', subprocess.check_output(['git', '-C', str(REPO), 'rev-parse', 'HEAD'], text=True).strip())
subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', '-r', str(ENTRY / 'requirements.txt')], check=True)
mode_name = 'with-demographics' if WITH_DEMOGRAPHICS else 'without-demographics'
STATE = Path('/tmp/music-' + mode_name + '-state-v4')
STORE = Path('/kaggle/working/music-' + mode_name + '-v4/checkpoints')
INPUTS = Path('/kaggle/input')
sys.path.insert(0, str(ENTRY))
import importlib, kaggle_workflow
importlib.reload(kaggle_workflow)
kaggle_workflow.prepare(STATE, STORE, INPUTS, with_demographics=WITH_DEMOGRAPHICS, first_run=FIRST_RUN)
READY = True
'''
    run = '''assert READY, 'Ô chuẩn bị phải thành công trước khi chạy.'
SESSION_EXIT_CODE = kaggle_workflow.run(STATE, STORE, with_demographics=WITH_DEMOGRAPHICS)
print('Session exit code:', SESSION_EXIT_CODE)
print('Output:', STORE.parent)
'''
    after = '''## Xem tiến độ và chạy tiếp

Trong Logs có phase, profiles, eligible, loves_stored, hates_stored, listens, scan_percent,
recordings/artists và last_saved_at_utc. scan_percent chỉ đo bước quét lịch sử, không phải
% toàn bộ pipeline. eligible là sơ bộ, qualified chỉ có sau làm sạch/mapping.
http_requests_this_process, http_cache_hits_this_process và representation_retries_this_process
đo hoạt động của child hiện tại; response_diagnostic giúp phân loại lỗi JSON/trang xác minh.

Đợi version lưu xong → Output → thư mục `music-...-v4`:
- `KAGGLE_SESSION.json`: dataset_complete và lỗi nếu có. Exit 0 sau 10 giờ chưa có nghĩa toàn bộ xong.
- `checkpoint-latest.zip`: bản checkpoint đóng gói đã kiểm tra. Không cần tải cả results.zip.
- `checkpoints/`: hai cặp backup dự phòng; nếu ZIP lỗi, lấy đúng cặp .sqlite3.gz + .json mới nhất.
- `results/`: JSONL + README + manifest khi dataset_complete=true.

Lần tiếp theo: tải ZIP checkpoint mới nhất, tạo/cập nhật **private Dataset**, Add Input đúng version,
đặt FIRST_RUN=False và Save & Run All. Giữ nguyên chế độ. Không dùng checkpoint cũ v1/v2/v3
để chạy bản love/hate v4; notebook dừng nếu policy không khớp và không xóa dữ liệu.
Nếu Kaggle đã tự giải nén .gz, giữ JSON và snapshot.sqlite3 theo cấu trúc Input gốc.

Bảng dương: preferences, listens. Bảng âm: hates, listens-hated. feedback gồm cả hai score;
hate-audit giữ cả dòng chưa mapping. hate-user-coverage có cả user không quan sát thấy hate.
Hate không có lịch sử trong snapshot vẫn có feedback với count=0, không sinh lượt nghe giả.

Hướng dẫn đầy đủ: https://github.com/UIT23521830/music-recommender-etl/blob/main/listenbrainz/docs/KAGGLE_V4.md
'''
    return {'cells': [cell('markdown', intro, 'intro'), cell('code', config, 'config'),
                      cell('code', bootstrap, 'prepare'), cell('code', run, 'run'), cell('markdown', after, 'resume')],
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python', 'version': '3.11'},
                         'kaggle': {'accelerator': 'none', 'isInternetEnabled': True}},
            'nbformat': 4, 'nbformat_minor': 5}


if __name__ == '__main__':
    for mode, with_demographics in (('with', True), ('without', False)):
        path = Path(__file__).parent / f'music_kaggle_{mode}_demographics.ipynb'
        path.write_text(json.dumps(notebook(with_demographics), ensure_ascii=False, indent=1) + '\n', encoding='utf-8', newline='\n')
