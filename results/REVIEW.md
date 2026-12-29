# Kiểm thử từ GitHub và phân tích POS

Bản clone công khai tại commit `2db3319` dùng project Docker mới và bộ dữ liệu mô phỏng 25.000 dòng, 500 tài khoản và 60 merchant. Tệp sinh độc lập bằng seed 17106. Không có giao dịch cá nhân trong bộ này.

![Dashboard trực tiếp với tab địa lý](dashboard.png)

## Power BI Service

![Tổng quan trong Power BI Service](overview.jpg)

![Trang rủi ro với bốn biểu đồ trong Power BI Service](risk.jpg)

[Xem kết quả đối soát](review.json). Hai task theo lịch đều thành công. DAX kiểm tra số giao dịch thành công, tổng VND, số dòng merchant theo ngày và số dòng phân tích. Báo cáo Import dùng worker chạy ngoài Docker với phiên Fabric CLI. Power BI cập nhật theo lịch, còn dashboard trực tiếp đọc kết quả từng lô. Các mốc thời gian lưu theo đồng hồ máy chạy. Ngày chạy khác ngày trong dữ liệu mô phỏng.

Lần clone đầu có thêm một lượt thủ công do script cũ kích hoạt cùng lúc với lịch Airflow. Lượt theo lịch hoàn tất tự động. Bản sửa theo dõi run_id được tạo bởi scheduler, tránh gửi yêu cầu thứ hai.

## Mười nhận xét trên dữ liệu mô phỏng

1. **Cao điểm.** 18h có 3.490 lượt thử (13,96%), trong đó 3.399 thành công. Đây là khung giờ thích hợp để thử tăng tải.
2. **Địa lý.** Los Angeles đứng đầu với 5.510 lượt thành công và 13,54 tỷ VND, bình quân 2,46 triệu. Sacramento bình quân 2,58 triệu. Trên sáu thành phố, Pearson giữa dân số và tổng giá trị là +0,736, còn với giá trị bình quân là −0,587. Tần suất giao dịch có thể làm hai thước đo đi ngược chiều. Xác suất chọn thành phố do trình sinh quy định. Không suy ra quan hệ nhân quả hay hành vi dân cư từ sáu điểm này.
3. **Merchant.** Store 27 có 441 lượt thành công, Store 12 đứng đầu tổng tiền với 1.139.667.432 VND. Hai tiêu chí cho thứ hạng khác nhau.
4. **Fraud.** Store 03 có 26 lượt fraud. Trình sinh chủ động tăng xác suất ở merchant này để kiểm tra cờ bất thường. Cần xem cả mẫu số và tỷ lệ, đặc biệt với nhóm ít giao dịch.
5. **Giao dịch dồn dập.** 47 tài khoản đạt ít nhất ba lượt trong 300 giây. Cực đại là 4. Cửa sổ trượt tính theo thời gian nguồn và bao gồm hai biên.
6. **Giá trị lớn.** 360 giao dịch thành công từ 10 triệu VND, trong đó San Francisco có 78 và khung 18h có 54. Hai nhóm có thể giao nhau.
7. **Diễn biến fraud.** Tháng 8 có 22 vụ, cao nhất năm. Tháng 7 có nhiều lượt thử nhất (2.193). Cần so sánh tỷ lệ theo tháng trước khi kết luận mức rủi ro tăng.
8. **Ngày trong tuần.** Ngày thường có 150/17.796 lượt fraud (0,84%), cuối tuần có 41/7.204 (0,57%). Đây là chênh lệch mô tả trong một mẫu.
9. **Tài khoản.** Tài khoản 347 có 3 lượt fraud, tài khoản 491 có 5 lượt báo lỗi. Lỗi có thể đồng thời xuất hiện với fraud. Trạng thái phân loại ưu tiên fraud.
10. **Đề xuất.** Theo dõi độ trễ ở khung 18h, kiểm tra thủ công chuỗi giao dịch dồn dập có lỗi và đánh giá tỷ lệ báo sai trên dữ liệu độc lập trước khi đưa ra quyết định chặn.

## Dân số

Cột dân số lấy từ mục Population, Census, April 1, 2020 của US Census Bureau QuickFacts cho [Oakland](https://www.census.gov/quickfacts/oaklandcitycalifornia), [San Jose](https://www.census.gov/quickfacts/sanjosecitycalifornia), [San Francisco](https://www.census.gov/quickfacts/sanfranciscocitycalifornia), [Sacramento](https://www.census.gov/quickfacts/sacramentocitycalifornia), [Los Angeles](https://www.census.gov/quickfacts/losangelescitycalifornia) và [San Diego](https://www.census.gov/quickfacts/sandiegocitycalifornia). Chỉ đưa thành phố ghép được cả tên và bang, có giao dịch thành công vào phép tính. Bỏ ONLINE, giữ trống hệ số khi thiếu biến thiên.

## Tái lập

Chạy theo [README](../README.md). Thời gian tính từ khi gọi producer sau lúc Spark khởi động đến khi gateway trả lô cuối, gồm thời gian tạo container, tải tỷ giá và chờ lần thăm dò. Tốc độ này chỉ mô tả một lần chạy trên máy cá nhân. Lần chạy khác có thể thay đổi tỷ giá, tổng VND và số giao dịch vượt ngưỡng.
