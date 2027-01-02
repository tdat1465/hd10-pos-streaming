# HD10 · Xử lý giao dịch POS

Đồ án CSC17106. Kafka phát lại CSV của máy POS, Spark Structured Streaming kiểm tra và quy đổi giao dịch sang VND, Hadoop HDFS giữ dữ liệu đã xử lý và các bảng CSV, Power BI hiển thị báo cáo, Airflow lập lịch cập nhật.

**V3** · Dùng project mới, mặc định `hd10-v3`. Đặt `EXPECTED_SOURCES` khớp với ID nguồn trước khi khởi động. [Kiểm tra Bronze, phân vùng ngày và ba lô](ops/RUNBOOK.md#kiem-tra-ba-lo) · [Kết quả 12 dòng](results/three-batches.json). [Kết quả 1 triệu dòng trên V3](results/million-v3.json) · [Commit đã kiểm thử](https://github.com/tdat1465/hd10-pos-streaming/commit/48673646a46f7e7a76c8c608179781b22307e738)

Bản clone V3 xử lý một lượt 1.000.000 giao dịch mô phỏng. Dashboard nhận đủ sau 821,97 giây, chưa gồm Airflow và Power BI. HDFS có 365 phân vùng ngày. Cả ba task thành công dù Airflow phải khởi động lại tiến trình đọc DAG sau khi mất tín hiệu. Power BI Service trả Completed. DAX khớp snapshot, 970.020 giao dịch thành công, 2.439.680.713.906 VND, 21.900 dòng merchant/ngày và 1.089 dòng phân tích. Tỷ giá Vietcombank là 25.820 VND/USD.

Các số đo và ảnh sau đây thuộc bản trước V3.

**[Thử tải 1 triệu giao dịch mô phỏng](results/million.json)** · Kafka → Spark → HDFS → Airflow → Power BI Service. Dashboard nhận đủ dữ liệu sau 634 giây, trung bình 1.577 giao dịch/giây. Thời gian này chưa gồm chốt báo cáo và refresh. DAX xác nhận 970.020 giao dịch thành công và 2.440.625.646.257 VND.

Hai lần chốt đầu thiếu bộ nhớ. Lần thứ ba thành công sau khi chia dữ liệu đối soát thành 40 phân vùng, lưu tạm Silver trên đĩa và chạy Airflow ở chế độ scheduler với Spark driver 640 MB. Để dùng cấu hình này khi chốt báo cáo, chạy `docker compose -f compose.yaml -f ops/low-memory.yaml up -d airflow` trong cùng project. Chế độ này không mở giao diện web Airflow. Bài thử phát dữ liệu một lần. Kiểm thử mất broker và DataNode được thực hiện riêng trên cùng máy.

[5 giai đoạn và quy trình phục hồi](ops/RUNBOOK.md) · [Đối soát 100.000 và benchmark Spark 1 triệu dòng](results/reliability.json)

Dùng project mới cho v2. Giữ nguyên volume cũ để phục hồi. Xem hướng dẫn chuyển dữ liệu trước khi chạy.

**Kiểm thử từ bản clone công khai [7e3371c](https://github.com/tdat1465/hd10-pos-streaming/commit/7e3371c)** · [Kết quả và SHA-256](results/review-v2.json) · [GitHub Actions](https://github.com/tdat1465/hd10-pos-streaming/actions/runs/52659030290)

Phát 25.000 giao dịch mô phỏng hai lần. Kafka nhận 50.000 lượt, Silver giữ 25.000 ID. Cả ba task theo lịch thành công. Power BI Service trả Completed và DAX khớp phiên bản, 24.256 giao dịch thành công, 60.613.036.816 VND, 14.597 dòng merchant/ngày và 639 dòng phân tích. Có 553 lỗi và 191 giao dịch nghi ngờ với 16.468,26 USD được giữ riêng. Tỷ giá lấy từ XML Vietcombank trong lần thử này. Kết quả VND có thể đổi khi chạy ngày khác.

[Kết quả bản trước và 10 nhận xét](results/REVIEW.md) · [Bản ghi kiểm thử](results/review.json)

![Dashboard POS trên dữ liệu mô phỏng](results/dashboard-v2.png)

Ảnh chụp sau khi script dừng Spark để dành RAM cho Airflow. Cảnh báo dữ liệu cũ xuất hiện sau 120 giây không có lô mới. Các ảnh Power BI phía dưới minh họa giao diện từ lần chạy trước.

[Tổng quan Power BI](results/overview.jpg) · [Biểu đồ rủi ro](results/risk.jpg)

## Chạy như người review

Dùng Python 3.10+, Docker Desktop Linux containers, internet (Maven, Vietcombank) và cổng 8090, 8080, 9870 trống. Tất cả lệnh bên dưới chạy từ thư mục gốc bản clone sạch. Không dùng chung thư mục bridge với worker khác.

```powershell
$env:PYTHONPATH = 'app'
python -m unittest discover -s tests -v
docker compose --env-file .env.example config --quiet
```

**Đủ 6 mục**. Cài Microsoft Fabric CLI (đã thử ms-fabric-cli 1.9.0), publish powerbi/POS.pbip vào My workspace dưới tên riêng để thử nghiệm. Worker thay định nghĩa model đó bằng hai CSV nhúng và TMDL của repo. Chỉ dùng model riêng có thể ghi đè. Thay hai UUID dưới đây bằng ID thật của My workspace và semantic model (khác report ID).

```powershell
fab auth login
$env:HD10_WORKSPACE = '<workspace UUID>'
$env:HD10_MODEL = '<semantic model UUID>'
python -u tests/review.py
```

**Chạy khi chưa có tài khoản** với `python -u tests/review.py --local`. Chế độ này kiểm tra tới HDFS và dashboard, ghi rõ skipped cho Power BI. Mặc định chạy đầy đủ và yêu cầu hai UUID. Không lưu token vào Git.

Mỗi lần chạy tạo project Compose riêng, phát 25.000 dòng [mô phỏng](data/review.csv) rồi phát lại toàn bộ, kiểm tra 50.000 đầu vào và 25.000 ID duy nhất. Script loại tỷ giá demo, kiểm tra nguồn VCB và tính lại từng dòng bằng Decimal. Script tạm dừng Spark và Kafka sau replay để dành RAM cho Airflow. Xem kết quả ở results/local-work/review.json. Thay PROJECT bằng tên in đầu log rồi chạy `docker compose -p PROJECT down` trước khi thử lại. Dashboard vẫn đọc lô cuối sau khi Spark dừng.

Sau khi chạy, có thể kiểm tra 9 tab bằng Edge và Python Playwright (`pip install playwright`, rồi `python tests/browser_review.py`). Khi thử nhiều chế độ hãy mở terminal mới để tránh giữ biến môi trường của bài test nhỏ.

### Đối soát tệp môn học

Dữ liệu do môn học cấp được giữ ngoài Git. Dùng lệnh `python tests/course.py data/transactions.csv PATH_TO_EXPORTS RATE` với thư mục chứa merchants.csv, analysis.csv của chính tệp đó và tỷ giá đã dùng. Công cụ dành cho CSV chuẩn một ngày xử lý, không có hàng sai định dạng. Nó kiểm tra từng tổng theo merchant và ngày, cùng số lượt, thành công và fraud trên năm chiều. Bộ mô phỏng công khai phục vụ đo tải, không thay thế tệp môn học.

Đặt `EXPECTED_SOURCES=review.csv` trong .env cho bộ 25.000 dòng. Chạy liên tục với `docker compose up -d --build` và worker bên dưới. Dùng `docker compose run --rm producer /data/review.csv --fast`. Dashboard tính lại 9 góc nhìn cho từng lô đã commit, độc lập với CSV. Nhóm 5 phút tính trên thời gian giao dịch kể cả khi dữ liệu đến sai thứ tự. Chọn tiêu đề cột để xếp hạng. Observer chỉ cộng ID mới và tính lại cửa sổ cho user có dữ liệu đến.

Dữ liệu mô phỏng được tạo lại bằng app/generate.py với seed 17106. Dân số 6 thành phố lấy từ [US Census QuickFacts năm 2020](app/population.json), ghép bằng tên thành phố và bang. Xem hệ số Pearson cho tổng và trung bình tại tab 2. Dữ liệu mô phỏng không đại diện cho hành vi ngoài thực tế.

## Giám sát trực tiếp

Sau khi Spark ghi lô đầu, mở [dashboard POS](http://localhost:8090/live). Trang đọc /live.json mỗi 3 giây. Observer đọc hàng đợi đã commit, đối chiếu hash rồi cập nhật SQLite. Mất chỉ mục live sẽ phát lại hàng đợi. Độ trễ còn phụ thuộc Kafka, Spark và nguồn tỷ giá. Kiểm tra thời điểm cập nhật trên trang để biết dữ liệu mới tới đâu. Power BI Import cập nhật theo DAG. Trang rủi ro có bốn biểu đồ và bảng chi tiết. Xóa bộ lọc Nhóm để xem cả bốn biểu đồ.

## Airflow và Power BI trong My workspace

Chỉ dùng với **semantic model HD10 riêng cho đồ án**. Worker ghi đè định nghĩa model bằng TMDL trong repo và nhúng hai CSV tổng hợp mới nhất từ gateway vào model trên tài khoản đã đăng nhập. PBIP gốc trên máy giữ Web.Contents. Chế độ này dành cho dữ liệu nhỏ và cần máy chạy Docker, worker cùng phiên Fabric CLI hợp lệ.

1. Publish PBIP vào My workspace. Lấy UUID của workspace và semantic model. Dùng Python có Microsoft Fabric CLI, chạy `fab auth login`.
2. Đặt `POWERBI_REFRESH=desktop` trong .env, chạy `docker compose up -d airflow`. Từ thư mục repo mở một terminal và chạy `python app/pbi_worker.py WORKSPACE_UUID MODEL_UUID` với hai UUID thật. Chỉ chạy một worker. Đăng nhập lại khi hết phiên và khởi động lại worker sau khi khởi động lại máy.
3. Trigger pos_daily hoặc đợi lịch 00:10 giờ Việt Nam. Airflow ghi yêu cầu trong results/local-work/bridge. Worker cập nhật model, theo dõi đúng mã refresh và đối chiếu DAX với CSV về số thành công, tổng VND và số dòng hai bảng. Task thất bại nếu sai hoặc không nhận phản hồi trong 30 phút.
4. Với bản clone chưa cấu hình tài khoản, disabled sẽ đánh dấu task refresh là skipped. Chế độ enabled cho workspace dùng service principal và gateway được mô tả ở mục 2.

```mermaid
flowchart LR
    CSV["CSV từ máy POS"] --> P["Producer · mỗi 1–5 giây"]
    P --> K["Kafka · pos-transactions"]
    K --> S["Spark Structured Streaming"]
    FX["Vietcombank · XML / HTML"] --> R["rates · cache ngày"] --> S
    S --> O["Outbox"] --> L["Observer · dashboard trực tiếp"]
    S --> H["HDFS · Parquet theo lô"]
    A["Airflow · 00:10 giờ Việt Nam"] --> W["Sensor · nguồn, offset, FX"] --> B["Spark · Silver, đối soát, Gold"]
    H --> B --> C["HDFS · CSV"]
    C --> G["WebHDFS · cổng đọc báo cáo"]
    G --> BI["Power BI · merchant và phân tích"]
    A -->|"Yêu cầu refresh sau khi công bố CSV"| BI
```


## Kiểm thử nhỏ riêng biệt với tỷ giá giả lập

Mở PowerShell hoặc PowerShell 7 ở thư mục repo. Khởi động Docker Desktop ở chế độ Linux containers rồi chạy các lệnh sau.

```powershell
$env:POWERBI_REFRESH = 'disabled'
$env:FX_DEMO_RATE = '25000'
docker compose up -d --build
docker compose build producer
python tests/compose_smoke.py
```

Kiểm thử phát 12 giao dịch mẫu qua Kafka, đợi Spark ghi HDFS, chạy DAG Airflow và đối chiếu cả hai bảng CSV qua HTTP. Kết quả mong đợi là 8 thành công, 2 fraud, 1 lỗi POS, 1 sai ngày và tổng 45.738.750 VND. Mở hai CSV qua cổng 8090 hoặc mở dự án Power BI theo mục 2.

## 1. Trình diễn 12 dòng với tỷ giá giả lập

Chạy PowerShell tại thư mục chứa `compose.yaml`. Dùng Docker Desktop ở chế độ Linux containers. Lần đầu cần tải image và connector Kafka của Spark.

```powershell
$env:POWERBI_REFRESH = 'disabled'
$env:FX_DEMO_RATE = '25000'
docker compose --env-file .env.example up -d --build
docker compose --env-file .env.example ps -a
docker compose --env-file .env.example run --rm producer /data/sample.csv
docker compose --env-file .env.example logs --tail 100 spark
```

Đợi log Spark cho thấy đã xử lý đủ 12 bản ghi. Producer mặc định chọn ngẫu nhiên khoảng nghỉ từ 1 đến 5 giây giữa hai dòng. Tham số `--fast` bỏ khoảng nghỉ để kiểm thử và `--limit 100` giới hạn số dòng trong một lượt chạy.

Chạy DAG một lần để tạo báo cáo ngay hoặc dùng nút **Trigger DAG** trên [Airflow](http://localhost:8080). Tài khoản mặc định là `admin`, mật khẩu do Airflow standalone tạo và có thể đọc bằng `docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt`.

```powershell
docker compose --env-file .env.example exec airflow airflow dags trigger pos_daily
docker compose --env-file .env.example exec airflow airflow dags list-runs -d pos_daily
docker compose exec namenode hdfs --config /hadoop-conf dfs -ls /pos/events /pos/reports
```

Mỗi ngày lúc **00:10 (Asia/Ho_Chi_Minh)**, DAG tạo một bản CSV mới từ toàn bộ các lô đã công bố. Hai URL đọc dữ liệu là [merchants.csv](http://localhost:8090/merchants.csv) và [analysis.csv](http://localhost:8090/analysis.csv). Airflow ghi log từng lần chạy, còn [NameNode](http://localhost:9870) hiển thị trạng thái HDFS.

Để chạy với CSV của môn học, đặt tệp vào `data/` và chọn topic cùng thư mục HDFS riêng bằng `POS_TOPIC` và `POS_HDFS_PATH` trong `.env`. Tạo `.env` từ `.env.example` nếu chưa có, rồi đổi hai giá trị này. Giữ `FX_DEMO_RATE` trống để lấy tỷ giá Vietcombank.

```powershell
Remove-Item Env:FX_DEMO_RATE,Env:POWERBI_REFRESH -ErrorAction SilentlyContinue
$env:EXPECTED_SOURCES='hd10-transactions-v1'
docker compose up -d
docker compose run --rm producer /data/transactions.csv --source-id hd10-transactions-v1
```

`--source-id` nhận diện một phiên bản CSV bất biến. Giữ nguyên ID và thứ tự dòng khi phát lại cùng tệp. Dùng ID khác cho dữ liệu bổ sung. Khi thay toàn bộ tệp, dựng project riêng để tránh cộng trùng. Log và bảng HDFS có thể ghi nhận lần phát lại. Bảng báo cáo giữ bản đầu theo `transaction_id`, nên phát lại cùng nguồn cho kết quả tổng hợp giống nhau. Hãy đổi topic và thư mục HDFS cùng nhau để chọn tập báo cáo. Cổng HTTP và lịch Airflow dùng tập dữ liệu được chọn trong cấu hình Compose.

## 2. Power BI

1. Mở [powerbi/POS.pbip](powerbi/POS.pbip) trong Power BI Desktop có hỗ trợ PBIP/PBIR. Nếu ứng dụng yêu cầu, bật **Power BI Project (.pbip)** và **Power BI enhanced report format (PBIR)** trong **Options → Preview features**.
2. Chọn **Refresh** và dùng xác thực **Anonymous** cho địa chỉ `http://localhost:8090`. Tham số Power Query `CsvBaseUrl` chứa địa chỉ gốc.
3. Trang **Giao dịch theo merchant** có bộ lọc năm, kỳ tháng, ngày và merchant. Hai biểu đồ hiển thị tổng VND và số giao dịch thành công. Ma trận có thể mở rộng từ năm xuống tháng, ngày và merchant.
4. Trang **Phân tích giao dịch** có bộ lọc chiều phân tích, đối tượng và cờ. Chọn một chiều để so sánh các hàng cùng loại. Hàng `User5m` hiển thị số lượt tối đa trong năm phút của mỗi tài khoản.

Để xem dữ liệu mẫu khi Docker dừng, chạy `python -m http.server 8090 --bind 127.0.0.1 --directory results` trong thư mục đồ án, rồi refresh PBIP.

### Cập nhật Power BI Service từ Airflow

Publish PBIP từ Power BI Desktop lên một workspace. Đăng ký ứng dụng Microsoft Entra, cho phép service principal gọi Power BI API trong tenant và cấp quyền ghi trong workspace. Cấu hình **On-premises data gateway** chuẩn trên máy có thể truy cập địa chỉ HTTP của cổng WebHDFS. Nếu gateway chạy cùng máy với Docker, dùng URL gốc mặc định. Nếu chạy trên máy khác, dùng URL nội bộ có thể truy cập từ gateway và chỉnh `CsvBaseUrl` tương ứng. Kết nối kiểu **Web**, chọn **Anonymous** cho cổng báo cáo và gán kết nối vào semantic model.

Trong `.env`, đặt `POWERBI_REFRESH=enabled` và điền `PBI_TENANT_ID`, `PBI_CLIENT_ID`, `PBI_CLIENT_SECRET`, `PBI_WORKSPACE_ID`, `PBI_DATASET_ID`. Chạy `docker compose up -d airflow` rồi trigger `pos_daily`. Task thứ ba gửi yêu cầu refresh sau khi tạo CSV và đợi đúng mã refresh chuyển sang **Completed**. Kiểm tra lần chạy trong Airflow và **Refresh history** trên Power BI Service. Mặc định sử dụng desktop với worker Fabric CLI.

- [Power BI Project](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview)
- [Power Query Web connector](https://learn.microsoft.com/en-us/power-query/connectors/web/web)
- [Power BI Gateway](https://learn.microsoft.com/en-us/power-bi/guidance/powerbi-implementation-planning-data-gateways)
- [Power BI API refresh dataset](https://learn.microsoft.com/en-us/rest/api/power-bi/datasets/refresh-dataset-in-group)

## 3. Quy tắc và dữ liệu

| Hạng mục | Triển khai |
| --- | --- |
| Dữ liệu vào | CSV UTF-8, có thể có BOM. Producer nhận 15 cột theo đề và dùng trình đọc CSV có hỗ trợ dấu phẩy nằm trong trường được đặt trong ngoặc kép. |
| Phân loại | `Is Fraud? = Yes` được ưu tiên và loại khỏi luồng tài chính. Giao dịch sai trường bắt buộc, ngày giờ, số tiền hoặc nhãn fraud là `invalid`. Giao dịch còn lại có `Errors?` là `error`. |
| Giao dịch thành công | Lưu mã HMAC của cặp User và Card trong `credit_card`, ngày `dd/mm/yyyy`, giờ `hh:mm:ss`, merchant, thành phố và số tiền. Chấp nhận số âm để phản ánh hoàn tiền. Ngày và giờ nguồn được giữ nguyên vì CSV thiếu múi giờ từng POS. |
| Tỷ giá | Giả định Amount bằng USD. Dùng tỷ giá USD mua chuyển khoản niêm yết bởi Vietcombank tại ngày xử lý theo giờ Việt Nam. Lấy XML trước, dự phòng bằng bảng HTML. Lưu nguồn, ngày lấy và thời điểm niêm yết nếu nguồn cung cấp. Tỷ giá được cache theo ngày. Nếu không lấy được cả hai nguồn và chưa có cache của ngày đó, Bronze vẫn nhận dữ liệu. Observer và Gold chờ tỷ giá hợp lệ. Số tiền được làm tròn đến một VND cho từng giao dịch. |
| HDFS | Một checkpoint giữ offset Kafka. Lô Parquet và bản báo cáo CSV được ghi vào thư mục tạm rồi đổi tên khi xong. Bản ghi bị loại giữ trạng thái, mã người dùng và chiều phân tích cần thiết. Trường thẻ và tiền quy đổi của bản ghi bị loại để trống. |
| Báo cáo | `merchants.csv` có một hàng cho mỗi ngày × merchant, chỉ tính giao dịch thành công. Power BI cộng theo kỳ. `analysis.csv` chứa số lượt thử, số thành công, fraud, lỗi, tổng VND, số giao dịch lớn, tỷ lệ fraud và cờ theo chiều phân tích. Bảng fraud.csv tách số tiền nghi ngờ bằng USD. |

Cấu hình dành cho lab chạy một máy. Kafka và HDFS dùng một broker và một DataNode. HDFS tắt kiểm tra quyền trong mạng Compose. Giao diện máy chủ chỉ bind loopback. Dùng CSV mô phỏng trong cấu hình trình diễn.

- [Tỷ giá Vietcombank](https://www.vietcombank.com.vn/en/personal/cong-cu-tien-ich/ty-gia)
- [Định dạng bộ dữ liệu giao dịch IBM TabFormer](https://github.com/IBM/TabFormer/blob/main/dataset/card.py)

## 4. Kết quả và dữ liệu minh chứng

### Bộ dữ liệu mô phỏng

Bộ mẫu được tạo để kiểm tra dấu phẩy trong CSV, hai định dạng giờ đầu vào, số tiền có phân cách hàng nghìn, giáp năm, cuối tuần, hoàn tiền, lỗi, fraud và ngày không hợp lệ. Tỷ giá thử cố định **25.000 VND/USD**.

| Chỉ tiêu | Kết quả Spark |
| --- | ---: |
| Số bản ghi đầu vào | 12 |
| Thành công | 8 |
| Fraud | 2 |
| Lỗi POS | 1 |
| Ngày không hợp lệ | 1 |
| Tổng giá trị thành công | 45.738.750 VND |
| Merchant có nhiều giao dịch thành công nhất | Metro, Market · 4 |
| Merchant có tổng giá trị lớn nhất | North Electronics · 30.864.000 VND |
| Thành phố có tổng giá trị lớn nhất | Oakland, CA · 43.989.000 VND |
| Giờ có nhiều lượt thử hợp lệ về thời gian nhất | 09:00–09:59 · 7 |
| Lượt thử tối đa trong năm phút của một người dùng | Mã 103 · 4 |

Tệp minh chứng [merchants.csv](results/merchants.csv) và [analysis.csv](results/analysis.csv). Hai lần ghi cùng dữ liệu vào hai lô vẫn cho 12 giao dịch duy nhất trong báo cáo.

## 5. Nhận xét từ bộ mô phỏng

1. Khung 09h có 7 lượt hợp lệ về thời gian, 19h có 4. Một ngày sai bị loại khỏi biểu đồ.
2. Oakland có 5 giao dịch thành công với trung bình 8.797.800 VND, San Jose có 3 với trung bình 583.250 VND. Hai khoản lớn ở Oakland làm lệch trung bình. Mẫu không có dân số để giải thích chênh lệch.
3. Metro, Market dẫn đầu về số lượt thành công (4), North Electronics dẫn đầu về tổng tiền nhờ một giao dịch lớn.
4. Green Cafe có một fraud, North Electronics có một fraud. Chưa nhóm nào đủ 20 lượt để bật cờ theo merchant.
5. User 103 có 4 lượt trong 5 phút, gồm cả lỗi và fraud. Nên rà soát chuỗi thử lại.
6. Hai giao dịch từ 10 triệu VND đều ở Oakland lúc 09h.
7. Fraud lúc 19h là 1/4, lúc 09h là 1/7. Mỗi nhóm chỉ có một vụ nên chưa thể kết luận về rủi ro theo giờ.
8. Hai nhóm ngày đều có 4 thành công. Cuối tuần có tổng cao hơn chủ yếu do một khoản 30.864.000 VND.
9. User 103 có cả lỗi và fraud. User 105 có một fraud. Cần thêm lịch sử trước khi phân loại rủi ro.
10. Ưu tiên kiểm tra các chuỗi dồn dập có lỗi hoặc fraud. Đo cảnh báo sai trên dữ liệu lớn hơn trước khi quyết định chặn.

### Cách đọc phân tích

| Câu hỏi trong đề | Bộ lọc hoặc tiêu chí |
| --- | --- |
| Giờ cao điểm và bất thường | `Hour`, sắp xếp theo `Lượt thử`. Cờ giờ cao hơn trung bình 24 giờ cộng hai độ lệch chuẩn. |
| Thành phố có giá trị cao | `City`, sắp xếp theo `Giá trị VND`. Thành phố được ghép với bang nếu nguồn có bang. Để so sánh với dân số cần thêm bảng dân số cùng kỳ, ghép theo thành phố và bang. CSV giao dịch mẫu không có dữ liệu này. |
| Merchant đứng đầu | `Merchant`, sắp xếp theo `Thành công` hoặc `Giá trị VND`. |
| City hoặc merchant có fraud cao | `City` hoặc `Merchant`, đối chiếu `Tỷ lệ fraud` và số lượt có nhãn. Chỉ bật cờ khi có ít nhất 20 lượt có nhãn và tỷ lệ cao hơn hai lần tỷ lệ chung. |
| Giao dịch dồn dập | `User5m`, nhóm user có ít nhất ba lượt trong một cửa sổ trượt 300 giây. Mỗi user hiển thị giá trị cực đại. |
| Giao dịch giá trị lớn | `Hour` và `City`, cột `Giá trị lớn` đếm giao dịch thành công từ 10 triệu VND. Mẫu có hai giao dịch lớn, đều tại Oakland trong khung 09 giờ. |
| Xu hướng fraud | So sánh `Hour`, `City`, `Merchant` qua số fraud, tỷ lệ và mẫu số. Tỷ lệ bằng fraud chia số lượt có nhãn Yes hoặc No trong nhóm. |
| Ngày thường và cuối tuần | `DayType`. So sánh cả số lượt, tỷ lệ và giá trị. Mẫu có 4 giao dịch thành công mỗi nhóm, tổng giá trị lần lượt 13.875.000 và 31.863.750 VND. |
| User có nhiều fraud hoặc lỗi | `User`. Cờ báo khi số fraud hoặc số lượt có lỗi vượt mức trung bình theo user. |
| Cải tiến | Kết hợp cảnh báo nhiều lượt trong 5 phút với giá trị giao dịch và lịch sử user để ưu tiên rà soát. Phân bổ tài nguyên theo giờ cao điểm đã quan sát trên dữ liệu đủ dài. |

Các cờ là quy tắc mô tả cho bước rà soát. Kết quả mẫu chỉ minh họa cách tính. Trang Power BI dùng lần nhập gần nhất. Dashboard /live tổng hợp lại theo từng lô Spark.

## 6. Kiểm thử

```powershell
$env:PYTHONPATH = 'app'
python -m unittest discover -s tests -v
docker compose config --quiet
python tests/local_spark.py
```

Lệnh cuối cần PySpark 3.5.x, Java và quyền kết nối loopback giữa Python và JVM. Trên Windows, nếu launcher Spark lỗi ở đường dẫn có dấu cách, đặt `TEMP`, `TMP` và `SPARK_LOCAL_DIRS` tạm thời về một thư mục ghi được có đường dẫn không chứa dấu cách. Kiểm thử phát hai micro-batch từ nguồn tệp, khởi động lại query qua checkpoint, rồi đối chiếu hai CSV. Lệnh xuất lại CSV trong `results/`.

Với stack Docker đang chạy, chỉ có dữ liệu mẫu và `FX_DEMO_RATE=25000`, chạy `python tests/compose_smoke.py` để gửi CSV qua Kafka, trigger Airflow và so khớp các CSV lấy qua WebHDFS với kết quả mẫu. Báo cáo mẫu dùng cùng `source-id=sample.csv` như lệnh trình diễn mặc định.
