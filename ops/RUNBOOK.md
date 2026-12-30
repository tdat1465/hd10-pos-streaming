# Vận hành và kiểm chứng v2

Dùng Docker Compose trên một máy, Python 3.10+ và volume Linux cục bộ. Khi nâng cấp, dừng project cũ, giữ bản sao lưu và tạo project mới. V1 thiếu manifest và chữ ký lô. Phát lại nguồn ban đầu vào project mới rồi đối chiếu trước khi đổi báo cáo. Không nối hai phiên bản đầy đủ của cùng dữ liệu. Tỷ giá ngày xử lý mới có thể làm tổng VND thay đổi.

## 1. Chốt nguồn và đối soát

Producer đăng ký hash tệp, giới hạn số dòng, topic và từng ID trước khi gửi. Chỉ đóng khi Kafka xác nhận đủ. Mỗi nguồn xác định bằng `--source-id`, mặc định là tên tệp. Dùng lại ID khi retry cùng tệp và giới hạn. Nếu dừng giữa chừng, chạy lại lệnh producer đó. ID được tính theo nguồn và thứ tự dòng vì CSV bài tập thiếu mã POS. Mỗi topic dành cho một luồng, bắt đầu offset 0, không compact hoặc xen producer ngoài hệ thống.

Với dữ liệu lịch sử, cấu hình `EXPECTED_SOURCES=review.csv` hoặc danh sách ID cách nhau bằng dấu phẩy. Để trống chỉ chờ những nguồn đã đăng ký. Với POS hằng ngày dùng `EXPECTED_SOURCES=hcm-{date},hn-{date}`. DAG thay ngày bằng ngày trước thời điểm cuối kỳ theo giờ Việt Nam. Ví dụ nguồn `hcm-2026-12-01` cho lần chốt ngày 02/12. Không coi ngày thiếu tệp hay tệp rỗng là ngày không có doanh thu.

Sensor chờ 30 giây mỗi lượt, tối đa 30 phút. Nó so offset cuối đã xác nhận từng partition với tiến độ lô liên tục và kiểm tra FX. Thiếu dữ liệu thì chờ. Có xung đột thì dừng. Spark đọc lại Silver đã ghi, so ID hai chiều, hash, trạng thái, cent, merchant, thời gian và quy đổi VND từng dòng. Bộ kiểm tra riêng đối chiếu CSV theo merchant/ngày, tổng từng chiều và số lượng, số tiền fraud. Nếu nguồn thay đổi khi tổng hợp, DAG chạy lại. Gateway đọc phiên bản trong published.json sau khi kiểm tra xong.

## 2. Phân lớp dữ liệu và xử lý FX

- Bronze ở events/batch-* giữ payload đã bỏ trường thẻ, hash, topic, partition và offset. Chỉ nhận chỉ số thẻ ngắn của bộ dữ liệu học tập. Tệp gốc thuộc vùng riêng của người vận hành.
- Silver lấy lần xuất hiện đầu khi payload giống hệt. Cùng ID khác nội dung sẽ chặn công bố. Giao dịch lỗi và invalid có chỉ mục truy vết riêng trong quarantine. Fraud giữ USD, không cộng vào doanh thu.
- Gold gồm [merchant](http://localhost:8090/merchants.csv), [phân tích](http://localhost:8090/analysis.csv) và [nghi ngờ theo ngày](http://localhost:8090/fraud.csv). Đọc đường dẫn /run-…/tên.csv để cố định phiên bản. Power BI dùng hai bảng đầu. Số tiền nghi ngờ chưa phải tổn thất xác nhận.
- Dịch vụ rates ưu tiên XML rồi HTML, thử lại sau 30 giây nếu lỗi. Khóa báo giá USD đầu tiên hợp lệ theo ngày xử lý tại Việt Nam, tuổi tối đa 3 ngày lịch. Không có FX thì vẫn ghi Bronze, để VND trống. Observer và lần chốt tiếp theo dùng đúng báo giá đã lưu. Nếu mất mạng qua ngày, khôi phục cache fx/YYYY-MM-DD.json từ bản sao tin cậy của ngày cần xử lý. Thiếu báo giá lịch sử thì tiếp tục chặn. Không thay bằng giá hôm nay. Tách project demo và dữ liệu thật.

## 3. File nhỏ, dữ liệu muộn và hiệu năng

Giới hạn 10.000 dòng/lô, một Parquet Bronze cho mỗi lô có dữ liệu. Tăng POS_TRIGGER từ 5 seconds lên 30 seconds nếu cần gom tệp. Lần chốt sau đọc Silver gần nhất và các lô mới, gộp theo năm vì dữ liệu lịch sử trải nhiều ngày thưa. Giới hạn 500.000 dòng/tệp Silver. Vẫn đối soát và ghi lại toàn bộ Silver và Gold cho mỗi phiên bản. Không xóa Bronze, checkpoint hoặc outbox riêng lẻ. Theo dõi dung lượng và lưu trữ ngoại tuyến các project đã đóng.

Observer đọc outbox đã commit, bỏ retry trùng, cập nhật chỉ số tăng dần và tính lại cửa sổ 5 phút cho user bị ảnh hưởng khi giao dịch đến muộn. Bảng mới được công bố vào lần chốt tiếp theo. Nếu observer dừng, khởi động lại để đọc tiếp từ cursor. Khi phục hồi chỉ mục live phải phục hồi cả cursor cùng phiên bản.

## 4. Giám sát và khôi phục

Kiểm tra [metrics](http://localhost:8090/metrics) và [health](http://localhost:8090/health). ready phản ánh tiến độ nguồn đã đăng ký tại observer. Sensor còn kiểm tra danh sách nguồn bắt buộc. Dashboard báo cũ sau 120 giây không cập nhật, kể cả khi đã chủ động dừng stream. Đặt GF_ADMIN_PASSWORD ngoài kho mã trước khi bật giám sát.

```powershell
docker compose -f compose.yaml -f ops/monitor.yaml up -d prometheus grafana
docker compose logs --tail 30 rates observer spark
docker compose exec observer python -c "import sys;sys.path.insert(0,'/app');import control;db=control.connect();print(db.execute('SELECT stage,details FROM audit ORDER BY rowid DESC LIMIT 10').fetchall())"
```

Grafana tại cổng 3000, Prometheus tại 9090. Xem Alerts để nhận biết dữ liệu cũ, kẹt công bố hoặc hàng đợi dài. Cần cấu hình thêm Alertmanager nếu muốn gửi thông báo ra ngoài. Chỉ mở các cổng trên localhost. HDFS bật quyền thư mục nhưng chưa có Kerberos. Dùng mạng tin cậy và bảo vệ volume, bridge, bản sao lưu và kho thông tin đăng nhập riêng.

Khi mất checkpoint, thủng offset hoặc sai hash, dừng ghi, giữ log và kiểm tra bảng incidents. Phục hồi trọn bộ ngoại tuyến vào tên project mới hoặc phát lại nguồn trong project mới. Không sửa cờ hoặc xóa checkpoint để bỏ qua lỗi. Ví dụ với project mặc định, lưu bản sao bên ngoài repo.

```powershell
docker compose -p hd10-v2 stop
python ops/backup.py save hd10-v2 ../backup-v2
python ops/backup.py restore restoredv2 ../backup-v2
docker compose -p restoredv2 up -d observer gateway
```

Chỉ khôi phục archive tin cậy. Đối chiếu SHA-256 ba CSV với log VERIFIED của lần chốt trước. Giữ cùng cấu hình đường dẫn, topic, FX. Sao lưu riêng CSV gốc, cấu hình, PBIP và thư mục bridge khi worker đã dừng. Kiểm tra lịch sử refresh trước khi bật lại Airflow. Worker desktop kiểm checksum hai tệp cùng snapshot, lưu biên nhận .post và so DAX gồm SnapshotVersion. Mất phiên thì đăng nhập lại Fabric CLI. Nếu mất biên nhận sau POST phải tra lịch sử trước khi chạy lại. Không xóa journal để tự gửi lại. Khi cần hoàn nguyên, dùng model thử nghiệm riêng và khôi phục từ bản PBIP được lưu trước khi chạy. Chế độ service principal dùng gateway và so bốn chỉ số DAX, yêu cầu chỉ một tiến trình công bố.

Cấu hình tùy chọn cho máy đủ RAM, dùng project mới và khởi động cả profile.

```powershell
docker compose --env-file ops/replicated.env --profile replicated up -d --build
```

Ba broker, ba DataNode và min ISR 2 chỉ tăng khả năng chịu lỗi tiến trình. NameNode, volume SQLite và máy chủ vẫn là điểm lỗi đơn. Mặc định một replica để chạy trên laptop.

## 5. Kiểm thử và phát hành

```powershell
$env:PYTHONPATH='app'
python -m unittest discover -s tests -v
python tests/local_spark.py
python tests/benchmark.py
python tests/review.py --local
```

Hai bài Spark cục bộ cần Java và PySpark 3.5.x. Benchmark đo phân loại, quy đổi giả lập, Parquet và kiểm tra số lượng, tổng tiền trong một JVM. Lượt thứ hai hưởng lợi từ JVM đã nóng. Không suy ra tốc độ Kafka hoặc Power BI. Xem [bằng chứng](../results/reliability.json). Để chạy thử 100.000 dòng qua Docker, tạo tệp bằng `python -c "from generate import generate,Path;generate(Path('data/load.csv'),100000)"` rồi dùng producer với /data/load.csv --fast trong project riêng. Đợi pos_received đạt 100000 và pos_ready bằng 1 trước khi chốt.

Review --local bỏ qua Power BI có chủ đích. Xem [README](../README.md) để chạy đủ với model riêng. GitHub Actions kiểm tra mã, Compose, Spark, tính tái lập CSV và đóng gói bản đã kiểm thử. Triển khai và đăng nhập Power BI do người vận hành quản lý để tránh cấp quyền cloud cho mã từ pull request.
