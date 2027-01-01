# Tuần 3 — Đo lặp trên AWS Learner Lab

Ngày 27/12/2026, us-east-1. Giữ nguyên 5 tài nguyên của stack tuần 1. Sau một lượt khởi động 1.000 đơn, chạy xen kẽ 1.000 và 10.000 đơn hai lần trên cùng kết nối DynamoDB Streams. Không trộn số liệu của ngày 23 vào tập mới.

## Kết quả

| Giờ hẹn UTC+7 | Đơn | Tải S3 (s) | Athena (s) | Lô (s) | Ghi Orders (s) | Sự kiện (s) | Khớp |
|---|---:|---:|---:|---:|---:|---:|---:|
| 18:02 | 1.000 | 2,313 | 0,937 | 51,000 | 4,250 | 7,922 | 6/6 |
| 18:05 | 10.000 | 3,703 | 1,101 | 43,281 | 37,313 | 49,906 | 6/6 |
| 18:07 | 1.000 | 2,531 | 0,832 | 50,781 | 4,453 | 7,547 | 6/6 |
| 18:09 | 10.000 | 3,891 | 1,024 | 27,547 | 34,594 | 55,860 | 6/6 |

Lượt khởi động mất 178,313 giây. Bảng sau trình bày trung vị của từng mức tải, không tính lượt khởi động. Cột DynamoDB đã nằm trong tổng sự kiện.

| Đơn | Lô (s) | Sự kiện (s) | Lô (USD) | Sự kiện (USD) | DynamoDB (USD) | Lambda (USD) |
|---|---:|---:|---:|---:|---:|---:|
| 1.000 | 50,891 | 7,735 | 0,00005368 | 0,00428306 | 0,00419756 | 0,00008550 |
| 10.000 | 35,414 | 52,883 | 0,00005368 | 0,04177329 | 0,04092131 | 0,00085198 |

Ở mức 1.000 đơn, Lambda cập nhật đủ sáu nhóm trước cả giờ hẹn. Ở mức 10.000 đơn, riêng khâu ghi Orders mất 34,594–37,313 giây trong khi tệp S3 đã sẵn sàng sau chưa đầy 4 giây. Nhánh lô trả kết quả trước ở cả hai lượt tải lớn. Chênh lệch phụ thuộc cả tốc độ nạp và giờ hẹn. DynamoDB chiếm khoảng 98% chi phí xử lý sự kiện ước tính vì mỗi đợt ghi dữ liệu đầu vào còn phát sinh đọc trạng thái và ghi giao dịch vào Metrics.

Mỗi cặp dùng cùng danh sách sự kiện đã xáo trộn cho cả hai nhánh. Số đơn, chỉ tiêu và các khóa đối soát tái tạo được từ bộ sinh tuần 1. Mã đơn nghiệp vụ không đổi, còn khóa sự kiện, vùng Metrics, tệp S3 và lịch là riêng biệt theo lượt. Khi bắt đầu, máy phát đồng thời nạp S3 và ghi Orders, trước giờ hẹn khoảng 20 giây. Máy dùng đồng hồ đơn điệu đến lần đọc đầu tiên đủ cả bốn chỉ tiêu cho cả sáu nhóm. Sau đó đọc lại Metrics và đối chiếu số sự kiện trong log. Thời gian ghi và thời gian truy vấn đã nằm trong thời gian toàn trình. Dấu giờ do AWS trả về chỉ dùng với nhau.

[Lượt đo](pairs.json) gồm thời gian theo ms, số byte, kết quả từng nhóm, số lần gọi và các đơn vị sử dụng đã lọc. Không chứa ARN hay khóa đăng nhập. Mỗi mức chỉ có hai quan sát. Trung vị ở đây bằng trung bình cộng của hai số. Không suy rộng cho lịch chạy hằng đêm.

## Chi phí và phạm vi

Chạy lại `python week2/verify_prices.py` ngày 27/12, bảy mức giá đầu tiên có phí ở us-east-1 đều khớp với [hàm ước tính](../week2/audit_paired.py). Tổng hợp từ số đơn vị SDK trả về và Billed Duration trong log, trước hạn mức miễn phí.

- Lô gồm 1 PUT S3 (0,000005 USD), 1 lượt Scheduler (0,000001 USD), cộng Athena với 5 USD/TB, làm tròn lên MB, tối thiểu 10 MB. Cả hai tệp đều dưới ngưỡng. Mô hình dùng 1 TB = 1.048.576 MB.
- Sự kiện gồm số đơn vị ghi Orders và Metrics nhân 0,625 USD/triệu, số đơn vị đọc trạng thái nhân 0,125 USD/triệu, cộng lượt gọi Lambda nhân 0,20 USD/triệu và tổng giây tính phí × 0,25 GB × 0,0000166667 USD/GB-giây.
- Chi phí đọc thăm dò để đo được tách riêng. Chưa cộng log, cảnh báo, lưu trữ, Glue, các yêu cầu S3 khác, mức tiêu thụ không được API trả về, khởi động hoặc dọn dẹp. Xem [kết quả kiểm tra](review.json) của Cost Explorer theo ngày UTC, lọc Project rồi nhóm SERVICE. Chưa có dòng dịch vụ không đồng nghĩa với miễn phí.

## Kiểm tra ngoại tuyến

Dùng Python 3.11 và boto3 từ thư mục gốc của kho. Không chạy Python ở chế độ -O.

```sh
python -m unittest discover -s week2 -v
python -m unittest discover -s week3 -v
python week3/audit.py
```

## Chạy lại trong Lab đã cấp quyền

Thao tác sau dùng tài nguyên AWS có tính phí. Dùng cấu hình SDK tạm bên ngoài Git. Đảm bảo đúng stack, không có kết nối khác trên Orders, không còn phiên cũ và dùng đường dẫn trạng thái mới. Mỗi lệnh cần thành công rồi mới chạy lệnh tiếp. Dùng [mẫu CloudFormation](alarm.json) riêng cho cảnh báo với ActionsEnabled=false, không tạo IAM. Không đổi quyền LabRole. Truy vấn cấu hình chỉ đọc, không kết luận vai trò này có quyền tối thiểu.

```sh
python week2/lab.py setup --week3 --orders 1000 --state ../trial27.json
python week2/lab.py events --strategy reuse_tx --wait-seconds 480 --state ../trial27.json
python week3/control.py create --state ../trial27.json
python week3/review.py --state ../trial27.json
python week2/lab.py paired --orders 1000 --state ../trial27.json
python week2/lab.py paired --orders 10000 --state ../trial27.json
python week2/lab.py paired --orders 1000 --state ../trial27.json
python week2/lab.py paired --orders 10000 --state ../trial27.json
```

Đợi CloudWatch Logs nhận đủ bản ghi. Lần thử này tạo cảnh báo trong lúc chờ khởi động. Lần đọc đầu tiên thiếu bản ghi tính phí. Lần đọc lại đủ 769 lượt gọi gồm 31 lượt khởi động và 738 lượt trong bốn cặp. Nếu thiếu log, đợi và chạy lại measure. Không phát lại để thay đổi kết quả. Không tiêm lỗi vào cùng phiên đo.

```sh
python week2/lab.py measure --state ../trial27.json
python week3/audit.py --state ../trial27.json --out ../numbers27.json
python week3/control.py history --state ../trial27.json
```

Luôn dọn đúng phiên sau khi lưu bằng chứng, kể cả khi đo dở. Chỉ chạy remove nếu đã tạo stack cảnh báo. Tệp riêng giữ thông tin để xác minh phạm vi xóa.

```sh
python week3/control.py remove --state ../trial27.json
python week2/lab.py cleanup --state ../trial27.json
```

## Phạm vi ngày 27

Cảnh báo theo dõi Errors của đúng một Lambda theo chu kỳ 60 giây. Xem [lịch sử cảnh báo](baseline.json) từ chưa đủ dữ liệu sang OK. Việc thử lỗi thật và kiểm tra phục hồi được tách sang phiên sau để không làm sai thống kê độ trễ. Không đặt trạng thái thủ công.

## Kiểm tra cảnh báo trong phiên riêng ngày 01/01/2027

Phiên 28-29/12 dừng trước bước thử lỗi. Ngày 01/01 sử dụng một Lambda khác với ngày đo tải. Không trộn lỗi thử nghiệm vào bốn lượt đối chứng. Các lệnh kiểm tra ngoại tuyến bên dưới dùng Python 3.11 và boto3. Chạy từ thư mục gốc, không cần tài khoản AWS.

```sh
python -m unittest discover -s week2
python -m unittest discover -s week3
python week3/audit.py
python week3/alarm_audit.py
```

### Tái lập trong Learner Lab

Chỉ chạy khi được cấp quyền trên stack của đề tài tại us-east-1. Có phát sinh phí. Dùng cấu hình AWS tạm ngoài Git. Đảm bảo Orders không có mapping khác và chọn tệp trạng thái mới. Kiểm tra kết quả mỗi lệnh trước khi tiếp tục. Sau mỗi lệnh gọi Lambda, chạy lại **check** để đợi trạng thái tương ứng. Không lặp lệnh gọi Lambda khi dữ liệu giám sát chưa về.

```sh
python week2/lab.py setup --week3 --state ../monitor.json
python week3/control.py create --state ../monitor.json
python week3/control.py ok --state ../monitor.json
# Wait for OK
python week3/control.py check --state ../monitor.json
python week3/control.py error --state ../monitor.json
# Wait for ALARM
python week3/control.py check --state ../monitor.json
python week3/control.py ok --state ../monitor.json
# Wait for OK
python week3/control.py check --state ../monitor.json
python week3/control.py history --state ../monitor.json
python week3/alarm_audit.py --state ../monitor.json --out ../observations.json
python week3/cost_day.py 2026-12-27
```

Gọi trực tiếp Lambda với `{"Records":[]}`, rồi `{}`, rồi `{"Records":[]}`. Hai lượt hợp lệ trả về 0 nhóm. Lượt giữa thiếu trường Records nên dừng trước khi ghi dữ liệu. Đây là phép thử cảnh báo cho hàm, chưa kiểm tra phát lại một lô bị lỗi trên Streams. Không dùng SetAlarmState. Cảnh báo theo đúng tên hàm, Errors/Sum trong 60 giây, một điểm từ 1 trở lên kích hoạt, không gửi thông báo.

Nếu số liệu chưa đủ, đợi và đọc lại bằng alarm_audit.py. Kiểm tra từng điểm Invocations, Errors, số dòng REPORT, lỗi KeyError và thứ tự lịch sử. Mỗi lần gọi phải rơi vào một phút riêng. Bộ kiểm tra sẽ báo lỗi nếu thiếu dữ liệu hoặc có chuyển trạng thái ngoài dự kiến. Giữ log và ảnh để điều tra trước khi dọn.

Luôn dọn bằng đúng trạng thái của phiên ngay cả khi phép thử dở dang. Gỡ stack giám sát nếu đã tạo, sau đó gỡ tài nguyên thử. Không xóa stack tuần 1.

```sh
python week3/control.py remove --state ../monitor.json
python week2/lab.py cleanup --state ../monitor.json
```

### Kết quả kiểm tra lại

[Minh chứng đã lược thông tin tài khoản](alarm_run.json) ghi ba dòng REPORT, một KeyError liên quan đến Records và ba phút có dữ liệu. Trạng thái cập nhật theo đồng hồ AWS, giờ Việt Nam bằng UTC cộng 7 giờ.

| Lượt thử | REPORT (UTC) | Errors | Trạng thái | Mốc chuyển (UTC) | Từ REPORT (s) |
|---|---|---:|---|---|---:|
| Hợp lệ | 14:04:37.626 | 0 | OK | 14:05:33.968 | 56,342 |
| Thiếu Records | 14:05:53.996 | 1 | ALARM | 14:07:33.967 | 99,971 |
| Hợp lệ | 14:07:54.198 | 0 | OK | 14:09:33.969 | 99,771 |

Khoảng 120,002 giây ở ALARM bao gồm cả thời gian đợi đến lượt gọi phục hồi. Chu kỳ đánh giá 60 giây không bảo đảm trạng thái đổi trong 60 giây kể từ khi hàm trả kết quả. Các khoảng này không đo thời gian thực thi Lambda hay thời gian chuyển thông báo tới người dùng.

[Cost Explorer kiểm tra lại ngày 01/01](cost_recheck.json) vẫn không có nhóm SERVICE cho ngày UTC 27/12 theo thẻ Project, Estimated=true. Yêu cầu liệt kê thẻ phân bổ phí trả AccessDeniedException. Chưa xác định thẻ có được kích hoạt hay không. Ngay cả khi có nhóm dịch vụ, cả hai nhánh đều dùng chung thẻ và chi phí thử, dọn, khởi động có thể cùng xuất hiện trong ngày. Giữ ước tính theo lượng sử dụng ở bảng trên, không xem kết quả rỗng là hóa đơn 0 USD.
