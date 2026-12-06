# Music Recommender ETL

Pipeline dữ liệu cho hệ khuyến nghị âm nhạc: thu thập và chuẩn hóa lịch sử nghe, phản hồi love, hồ sơ công khai, metadata bài hát và nghệ sĩ từ **ListenBrainz + MusicBrainz**.

Phạm vi dữ liệu không giới hạn quốc gia người nghe hoặc ngôn ngữ bài hát. Các điều kiện về số lượt nghe, khoảng thời gian và độ đầy đủ metadata được áp dụng trong bước làm sạch.

## Bắt đầu

- [Pipeline, cấu trúc và lệnh chạy](listenbrainz/README.md)
- [Mở notebook Colab CPU](https://colab.research.google.com/github/UIT23521830/music-recommender-etl/blob/main/listenbrainz/notebooks/listenbrainz_colab.ipynb)
- [Chuyển checkpoint và tiếp tục trên Colab](listenbrainz/docs/CLOUD.md)
- [Kaggle dự phòng: checkpoint và Save & Run All](listenbrainz/docs/KAGGLE.md)
- [Tối ưu hiệu năng](listenbrainz/docs/PERFORMANCE.md)
- [Đánh giá colab-cli-hub](listenbrainz/docs/COLAB_CLI_HUB.md)

```text
music-recommender-etl/
  listenbrainz/
    pyproject.toml       # Package và CLI
    lb_etl/              # Các bước ETL và checkpoint
    configs/             # Cấu hình mẫu, không có key
    notebooks/           # Colab CPU
    docs/                # Hướng dẫn vận hành
    tests/               # Kiểm thử và khôi phục
  .github/workflows/     # CI Linux/Windows
```

## Chạy local

Trong thư mục `listenbrainz`:

```text
python -X utf8 -m pip install .
listenbrainz-etl run --state state
```

Chương trình tiếp tục checkpoint hiện có, kiểm soát dung lượng và không tải toàn bộ dump lớn thành file local. Dữ liệu/checkpoint và key nằm ngoài Git; phiên Colab cần nơi lưu bền vững để tiếp tục giữa các lần chạy.

## Tài liệu lịch sử

Các script MLHD+ ở gốc repo thuộc prototype trước và dùng nguồn/checkpoint khác pipeline hiện tại. Hướng dẫn cũ được giữ riêng tại [docs/legacy-mlhd.md](docs/legacy-mlhd.md).
