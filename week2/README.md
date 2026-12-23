# Tuần 2 · Kiểm thử trên AWS Learner Lab

Thử nghiệm ngày 19/12/2026 ở us-east-1 với 1.000 đơn giả lập. Cùng 2.300 sự kiện sinh từ mã tuần 1 được đưa vào S3 và DynamoDB. Hai ngày và ba ngành hàng tạo thành sáu nhóm. Mỗi nhóm đối chiếu số đơn đã trả tiền, đơn hủy, doanh thu theo cent và sản phẩm bán.

## Ngày 23/12 · Đo hai nhánh từ cùng mốc phát

Trong [ba cặp đo hợp lệ](measurements_paired.json), cả hai nhánh đều khớp 6/6 nhóm với kết quả chuẩn. Với lịch hẹn cách giờ phát khoảng 20 giây, trung vị thời gian đọc đủ kết quả của nhánh sự kiện thấp hơn nhánh lô 36,703 giây. Chi phí thành phần ước tính theo giá niêm yết lại cao hơn ở nhánh sự kiện, chủ yếu do ghi DynamoDB.

| Giờ hẹn (UTC+7) | Tải lên S3 (s) | Riêng Athena (s) | Phát đến đọc đủ, lô (s) | Phát đến đọc đủ, sự kiện (s) | Gọi Lambda | Thử lại nội bộ |
|---|---:|---:|---:|---:|---:|---:|
| 15:28 | 2,735 | 0,688 | 59,281 | 7,750 | 57 | 44 |
| 15:30 | 2,594 | 0,727 | 44,141 | 7,438 | 52 | 33 |
| 15:32 | 2,828 | 0,782 | 40,141 | 7,391 | 50 | 29 |

| Thành phần ước tính (USD cho 1.000 đơn) | 15:28 | 15:30 | 15:32 | Trung vị |
|---|---:|---:|---:|---:|
| S3 PUT + Scheduler + Athena | 0,00005368 | 0,00005368 | 0,00005368 | 0,00005368 |
| DynamoDB + Lambda | 0,00437595 | 0,00428708 | 0,00424996 | 0,00428708 |
| Thăm dò Metrics của bộ đo, ngoài hai dòng trên | 0,00000075 | 0,00000075 | 0,00000075 | 0,00000075 |

Cả ba lượt có 0 dòng lỗi Lambda. Thử lại giao dịch trong mã không đồng nghĩa với lần gọi Lambda bị lỗi. Dùng thời gian đơn điệu trên máy để so sánh hai nhánh. Giờ AWS và đồng hồ máy có sai lệch, không lấy dấu giờ máy trừ giờ AWS để suy ra thời gian mạng.

### Phương pháp và giới hạn

Mỗi cặp dùng 1.000 đơn, 2.300 sự kiện, 351.757 byte JSONL và cùng thứ tự phát từ bộ sinh tuần 1. Trước khi đo, tạo lịch EventBridge một lần, chuẩn bị dữ liệu trong bộ nhớ và xác nhận vùng khóa sạch. Tại cùng một mốc trên đồng hồ đơn điệu, máy phát giao việc cho hai luồng. Một luồng tải tệp mới lên S3, sau đó tìm truy vấn theo lịch và đọc kết quả Athena. Luồng kia ghi vào Orders rồi đọc nhất quán Metrics. Mỗi luồng dừng khi bốn chỉ tiêu của cả sáu nhóm khớp SQLite. Kiểm tra lại bằng CloudWatch Logs và đọc Metrics cuối phiên.

Mốc phát cách giờ hẹn khoảng 20 giây. Phép đo bao gồm thời gian truyền, chờ lịch, gọi API, thăm dò và đọc kết quả. Mốc sẵn sàng thực tế có thể sớm hơn thời điểm máy quan sát. Athena dùng bảng Glue tuần 1 và lọc đúng đường dẫn từng tệp. Thời gian truy vấn riêng do Athena trả về không bao gồm phần chờ. Đây là mô phỏng lịch ngắn, không đại diện cho thời gian chờ trung bình của lịch chạy mỗi đêm. Ba cặp chưa đủ suy rộng cho tải khác.

Lượt khởi động Streams khớp sau 189,281 giây. Lượt pair2 có kết quả hai nhánh đúng nhưng trình thăm dò bỏ lỡ thời điểm đọc Athena vì khác dấu chấm phẩy cuối câu SQL. Đã xác minh truy vấn thành công, ghi riêng trong `excluded` và loại cả hai nhánh của lượt này khỏi thống kê. Chỉ bỏ qua dấu kết thúc và khoảng trắng ngoài cùng khi so khớp SQL. Lượt chạy mới bình thường không cần khôi phục.

### Cách ước tính USD

Đối chiếu bảy đơn giá tại us-east-1 ngày 23/12/2026 bằng [AWS Price List](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/index.json). Dùng bậc trả phí đầu tiên để so sánh trước hạn mức miễn phí.

- [Athena](https://aws.amazon.com/athena/pricing/) tính 5 USD/TB, làm tròn lên MB và tối thiểu 10 MB mỗi truy vấn. Mô hình dùng 1 MB = 2²⁰ byte và 1 TB = 1.048.576 MB. Cộng một [S3 Standard PUT](https://aws.amazon.com/s3/pricing/) 0,000005 USD và một [Scheduler](https://aws.amazon.com/eventbridge/pricing/) 0,000001 USD.
- [DynamoDB Standard](https://aws.amazon.com/dynamodb/pricing/on-demand/) tính 0,625 USD/triệu đơn vị ghi và 0,125 USD/triệu đơn vị đọc. Cộng lượng ghi Orders và lượng đọc, ghi Metrics mà SDK trả về. Tách lượt thăm dò của bộ đo ra khỏi chi phí xử lý.
- [Lambda x86](https://aws.amazon.com/lambda/pricing/) tính 0,20 USD/triệu lượt gọi và 0,0000166667 USD/GB-giây. Nhân tổng Billed Duration theo giây với 0,25 GB.
- Chưa tính lưu trữ, yêu cầu S3 khác, Glue, nhật ký, lần gọi không trả lượng tiêu thụ, khởi động, lượt bị loại và dọn dẹp. Cost Explorer lọc theo thẻ Project trong ngày chưa trả nhóm dịch vụ nào và đánh dấu dữ liệu tạm tính. Không suy ra chi phí bằng 0, cũng chưa thể phân bổ hóa đơn cho hai nhánh.

### Tái lập

Từ gốc repo với boto3, chạy `python -m unittest discover -s week2 -v` và `python week2/audit_paired.py` để kiểm tra ngoại tuyến. `python week2/verify_prices.py` truy vấn danh mục AWS công khai, có thể báo khác nếu giá thay đổi. Thử lại trên Lab đã cấp quyền với tệp trạng thái mới ngoài repo, chạy tuần tự và chờ log đến đủ trước khi đo.

```sh
python week2/lab.py setup --orders 1000 --state ../trial23.json
python week2/lab.py events --strategy reuse_tx --wait-seconds 480 --state ../trial23.json
python week2/lab.py paired --state ../trial23.json
python week2/lab.py paired --state ../trial23.json
python week2/lab.py paired --state ../trial23.json
python week2/lab.py measure --state ../trial23.json
python week2/audit_paired.py --state ../trial23.json --out ../paired23.json
python week2/lab.py cleanup --state ../trial23.json
```

Chỉ dùng `recover` nếu lần thăm dò cặp đầu tiên bị lỡ và Athena đã chạy thành công. Lệnh này đánh dấu cặp bị loại, không tạo thời gian quan sát. Luôn dọn phiên sau khi đã lưu minh chứng, kể cả khi thử nghiệm bị gián đoạn.

## Ngày 22/12 · Đối chiếu CloudWatch với log Lambda

Chạy một lượt `reuse_tx` với 1.000 đơn và 2.300 sự kiện ở us-east-1. DynamoDB khớp 6/6 nhóm với kết quả chuẩn. Sau khi nạp xong trong 4,906 giây, ứng dụng tiếp tục thăm dò. Tổng thời gian từ đầu phát đến khi đọc đúng sáu nhóm là 195,781 giây, bao gồm cả giai đoạn chờ kết nối mới bắt đầu xử lý. Thời gian này khác với thời gian chạy của từng lời gọi Lambda.

| Nguồn | Lần gọi | Lỗi | Bị giới hạn | Mẫu Duration | Trạng thái cảnh báo |
|---|---:|---:|---:|---:|---|
| [CloudWatch lúc đầu](measurements_monitor_early.json) | 16 | 0 | 0 | 16 | INSUFFICIENT_DATA |
| [CloudWatch sau cập nhật](measurements_monitor.json) | 31 | 0 | 0 | 31 | OK |
| CloudWatch Logs | 31 REPORT | 0 dòng [ERROR] | — | — | — |

Hai lần đọc thuộc cùng một lượt thử. Lần đầu thiếu 15 lời gọi so với log. Lần sau, cả Invocations và SampleCount của Duration đều bằng số REPORT. Tổng Duration đạt 4.366,9 ms, trung bình 140,868 ms và lớn nhất 333,26 ms. Tổng Billed Duration theo REPORT là 4.856 ms. Không dùng Duration để suy ra hóa đơn.

Cảnh báo theo dõi tổng Errors của hàm theo chu kỳ 60 giây, ngưỡng từ 1 lỗi trong một chu kỳ. Lịch sử ghi nhận chuyển từ INSUFFICIENT_DATA sang OK lúc 02:36:35 ngày 22/12 giờ Việt Nam (19:36:35 ngày 21/12 UTC). Đây là lượt chạy bình thường. Chưa kiểm tra chuyển sang ALARM bằng lỗi thật hay việc gửi thông báo. Không coi thiếu điểm đo là không có lỗi.

### Cách kiểm tra lại

Trong môi trường có boto3, từ gốc repo, hai lệnh sau chạy ngoại tuyến. Lệnh kiểm tra ảnh chụp số liệu đọc JSON đã lưu và đối chiếu số đếm. Phép kiểm tra sáu nhóm được thực hiện trực tiếp với DynamoDB khi chạy `lab.py measure`.

```sh
python -m unittest discover -s week2 -v
python week2/audit_monitor.py
```

Để đo lại trên Lab đã cấp quyền, dùng một tệp trạng thái mới ngoài repo và chỉ phát **một** lượt. Chờ CloudWatch nhận đủ log trước `measure`. Đợi các điểm số liệu theo phút xuất hiện trước `collect`. Nếu cần thu lại, đổi tên tệp kết quả và giữ nguyên trạng thái. Luôn dọn cảnh báo của lượt này trước khi xóa Lambda.

```sh
python week2/lab.py setup --orders 1000 --state ../trial22.json
python week2/monitor.py create --state ../trial22.json
python week2/lab.py events --strategy reuse_tx --wait-seconds 480 --state ../trial22.json
python week2/lab.py measure --state ../trial22.json
python week2/monitor.py status --state ../trial22.json
python week2/monitor.py collect --state ../trial22.json --out ../metrics22.json
python week2/audit_monitor.py ../metrics22.json
python week2/monitor.py remove --state ../trial22.json
python week2/lab.py cleanup --state ../trial22.json
```

`monitor.py` kiểm tra stack, vai trò và định danh thí nghiệm. Cảnh báo chỉ theo dõi hàm của phiên này, có thẻ Owner và Project, không có hành động hay người nhận. Nếu bị từ chối quyền, ghi lại thao tác và mã lỗi. Không thay đổi IAM. Dữ liệu bị thiếu được giữ riêng với giá trị 0. Thời gian trung bình dùng tổng Duration chia tổng SampleCount, không lấy trung bình các trung bình theo phút.

## Ngày 21/12 · Giảm số lần đọc lại trạng thái đơn hàng

Trên cùng một kết nối DynamoDB Streams, Lambda 256 MB nhận tối đa 80 sự kiện mỗi lô. Cả ba lượt đều phát lại cùng chuỗi 23.000 sự kiện của 10.000 đơn với khóa riêng, khớp 6/6 nhóm khi kiểm tra lại và không có dòng `[ERROR]`. [Dữ liệu đã lọc](measurements_retry.json) gồm kết quả từng nhóm và số đo từng lượt.

| Chỉ tiêu | Khởi động | Trước tối ưu | Sau tối ưu |
|---|---:|---:|---:|
| Thời gian nạp (s) | 31,578 | 31,313 | 33,125 |
| Từ đầu phát đến khi đọc đúng sáu nhóm (s) | 239,875 | 48,453 | 46,703 |
| Lần gọi Lambda | 290 | 305 | 321 |
| Tổng thời gian tính phí Lambda (ms) | 52.405 | 170.110 | 161.243 |
| Lần thử lại trong mã Lambda | 15 | 209 | 189 |
| Có lỗi điều kiện phiên bản | 13 | 99 | 91 |
| Số lần dùng lại giao dịch | 0 | 0 | 25 |
| Lần gọi BatchGetItem trong mã | 305 | 514 | 485 |
| Đơn vị đọc trạng thái được SDK trả về | 24.152 | 39.213 | 35.787 |
| Đơn vị ghi giao dịch thành công | 34.984 | 35.200 | 35.380 |

**Cơ chế.** `baseline` đọc lại trạng thái sau mỗi lần hủy có thể thử lại. `reuse_tx` chỉ gửi lại cùng giao dịch khi mọi lý do hủy có lỗi đều là `TransactionConflict`. Điều kiện ghi vẫn buộc phiên bản khớp với lần đọc hoặc khóa chưa tồn tại. Nếu phiên bản đã đổi, Lambda phải đọc lại và tính lại chênh lệch. Cập nhật trạng thái và tổng theo nhóm luôn nằm trong cùng giao dịch.

**Diễn giải.** Loại lượt khởi động khỏi phép so sánh. Trong cặp đo còn lại, thời gian chờ kết quả giảm 1,750 giây (3,61%), đơn vị đọc giảm 8,74% và thời gian tính phí cộng dồn giảm 5,21%. Số lần gọi tăng 16 và đơn vị ghi tăng 180. Cách mới bỏ qua 25 lần đọc trong 189 lần thử lại. Phân bố lô, thời gian nạp và mức tranh chấp khác nhau nên chưa thể quy toàn bộ chênh lệch cho thay đổi mã. Cần đo lặp. Số lần thử lại chỉ tính vòng lặp trong Lambda. Chưa tính thử lại nội bộ SDK hoặc chi phí không được phản hồi trả về.

**Đồng hồ.** Đo thời gian chờ bằng đồng hồ đơn điệu trên máy phát, thăm dò khoảng 0,3 giây cộng thời gian truy vấn. Độ lệch log đầu so với giờ máy là −201 và −330 ms ở hai lượt sau. Đây là sai lệch giữa hai nguồn giờ, không dùng làm độ trễ. Mã ghép log theo từng luồng, đối chiếu mã yêu cầu START/REPORT và lấy khóa lượt từ REPORT870. Một số dòng kết quả đến ngay sau REPORT nên ranh giới là START tiếp theo. Nếu thiếu log, lẫn lượt hoặc thiếu thông tin tính phí, phép kiểm tra dừng.

### Tái lập thử nghiệm ngày 21/12

Chạy từ thư mục gốc với boto3 và quyền Lab như hướng dẫn bên dưới. Dùng tệp trạng thái mới ngoài repo. Chờ ít nhất 7 giây giữa hai lượt và đợi CloudWatch nhận đủ log trước khi đo. Nếu thiếu log, kiểm tra lỗi rồi chạy lại `measure` trước khi dọn.

```sh
python week2/test_retry.py -v
python week2/test_invocations.py -v
python week2/audit_retry.py
python week2/lab.py setup --orders 10000 --state ../trial21.json
python week2/lab.py events --strategy baseline --state ../trial21.json
python week2/lab.py events --strategy baseline --state ../trial21.json
python week2/lab.py events --strategy reuse_tx --state ../trial21.json
python week2/lab.py measure --state ../trial21.json
python week2/audit_retry.py --state ../trial21.json --out ../result21.json
python week2/lab.py cleanup --state ../trial21.json
```

Năm kiểm thử ngoại tuyến dùng dữ liệu phản hồi giả lập để kiểm tra logic thử lại. Khi giả lập hai xung đột liên tiếp, cả hai cách đều gửi giao dịch ba lần. Cách mới đọc một lần thay vì ba lần. Nếu đơn đã bị hủy ở phiên bản mới trong lúc chờ, lần ghi cũ bị chặn và sự kiện PAID cũ bị bỏ qua sau khi đọc lại. Các số trong bảng trên lấy từ AWS.

## Ngày 20/12 · Tăng tải lên 10.000 đơn

[Tệp số liệu JSON](measurements_10000.json) lưu hai truy vấn Athena và hai lần phát riêng, mỗi lần có 23.000 sự kiện. Tệp đầu vào 3.537.833 byte chứa 2.000 đơn hủy và 1.000 bản phát lại PAID. Cả bốn phép chạy đều khớp đủ sáu nhóm với SQLite. Tổng doanh thu là 100.472.208 cent cho 8.000 đơn đã thanh toán và 24.086 sản phẩm.

| Lượt | Ghi xong (s) | Log lô đầu (s) | Đọc đủ nhóm (s) | Log lô cuối (s) | Gọi Lambda | Thử lại nội bộ |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 33,813 | 144,272 | 199,906 | 200,234 | 291 | 23 |
| 2 | 32,125 | 1,104 | 46,891 | 47,326 | 316 | 190 |

Cả hai lượt dùng cùng cấu hình 256 MB, 80 sự kiện/lô và điểm bắt đầu TRIM_HORIZON. Mốc 0 là thời điểm bắt đầu phát. Lần đọc nhất quán đầu tiên khớp cả sáu nhóm có thể đến trước log cuối do bản ghi cũ không làm thay đổi tổng. Thời gian ghi và đọc dùng đồng hồ đơn điệu trên máy. Hai cột log dùng giờ CloudWatch trừ thời điểm bắt đầu trên máy nên có thể lệch do đồng hồ. Tổng số bản ghi trong các lô hoàn tất là 23.000 cho mỗi lượt. Không có dòng [ERROR]. Hai lượt chưa đủ để suy ra nguyên nhân độ trễ hoặc ước lượng P95 ổn định.

Athena chạy trực tiếp mất 1.141 ms. Scheduler hẹn 13:21:00 UTC+7, Athena nhận sau 5,204 giây và hoàn tất sau 6,237 giây tính từ giờ hẹn. Truy vấn này chạy trong 1.033 ms trên tệp có sẵn nên không thể so trực tiếp với thời gian từ lúc phát sự kiện.

Kiểm tra cục bộ từ thư mục gốc, không cần tài khoản AWS:

```sh
python week2/test_load.py -v
python week2/dataset.py --orders 10000
python week2/audit_load.py
```

Để chạy lại trên Lab, dùng quy trình bên dưới với `setup --orders 10000 --state ../trial10k.json` và cùng tệp trạng thái này cho các lệnh tiếp theo. Chạy batch và schedule, chạy events hai lần riêng biệt, kiểm tra poll sau giờ hẹn rồi đợi log trước khi chạy measure. Dùng cleanup sau khi lưu minh chứng. Trạng thái riêng lưu số đơn đã chọn. Mỗi lượt có 100.000 vị trí khóa sự kiện để không chồng lấn và cho phép chờ tối đa 300 giây sau khi ghi xong. Mặc định vẫn là 1.000 đơn.

## Kiểm tra lại kết quả ngày 19/12, không cần AWS

Tại thư mục gốc, dùng Python 3.11 ở chế độ mặc định:

```sh
python week2/dataset.py
python week2/verify.py
```

Lệnh đầu tái lập sáu nhóm chuẩn bằng SQLite và Python. Lệnh sau so từng nhóm với dữ liệu xuất từ Lab trong [measurements.json](measurements.json), tính lại trung vị và ước tính chi phí thành phần. Ảnh AWS Console được nộp riêng. Script kiểm tra dữ liệu lưu sẵn không chứng thực nguồn gốc độc lập của ảnh hay dữ liệu.

## Nhật ký kỹ thuật

- [dataset.py](dataset.py) nhập bộ sinh tuần 1. Ngày trong dữ liệu là giả lập. Trên bảng Orders, `order_id` là khóa sự kiện riêng cho mỗi lần phát, `oid` là mã đơn nghiệp vụ. Cách này giữ được cả sự kiện lặp trong luồng INSERT.
- [lab.py](lab.py) dùng mẫu hạ tầng và SQL ở thư mục gốc. Điều kiện `$path` giới hạn đầu vào của Athena. Ba truy vấn trực tiếp và một truy vấn theo lịch đều trả đúng sáu dòng. Nhãn manual-3, manual-4 đếm cả truy vấn theo lịch ở vị trí thứ hai.
- [processor.py](processor.py) chọn phiên bản mới nhất trong từng lô tối đa 80 bản ghi. Đọc nhất quán, tính chênh lệch rồi ghi phiên bản và số tổng trong cùng giao dịch, có điều kiện kiểm tra phiên bản trước đó. Nếu có cạnh tranh hoặc giới hạn thông lượng, hàm chờ ngẫu nhiên rồi đọc lại trạng thái.
- Lượt 1 hết thời gian đợi, chưa có log xử lý. Lượt 2 có 2.220 bản ghi trong các lô hoàn tất, thiếu 80. Lượt 3–5 khớp sau khi sửa xung đột phiên bản, vẫn thấy lỗi phải thực thi lại. Lượt 6–8 xử lý thêm giới hạn tốc độ ghi, cả ba khớp đủ, không có dòng [ERROR]. Trường conflicts đếm số lần thử lại nội bộ gồm cả giới hạn thông lượng.
- Thời gian nhánh sự kiện từ trước khi phát tới lần đọc nhất quán đầu tiên khớp cả sáu nhóm, gồm truyền dữ liệu, mạng và thăm dò. Ba lượt cuối có trung vị 7.937 ms (7,937 giây). Thời gian Athena tính từ lúc dịch vụ nhận truy vấn trên dữ liệu đã có sẵn. Khoảng từ giờ hẹn đến lúc truy vấn hoàn tất là 46,958 giây trong một lần chạy. Không suy ra tỷ lệ tốc độ giữa các mốc khác nhau.

## Chạy mới trong Lab (có thể phát sinh chi phí)

Chỉ dùng một Lab riêng được cấp quyền. Cần stack tuần 1 đang hoạt động, hai bảng dành riêng cho thí nghiệm, bucket riêng và LabRole. Dùng thông tin phiên tạm thời qua cơ chế cấu hình mặc định của boto3. Không đưa tệp phiên, trạng thái riêng hay ảnh có mã tài khoản lên Git.

```sh
python -m pip install boto3==1.45.5
python week2/lab.py setup --state ../trial.json
python week2/lab.py batch --state ../trial.json
python week2/lab.py schedule --state ../trial.json
python week2/lab.py events --state ../trial.json
```

Đợi qua giờ hẹn UTC và chờ CloudWatch nhận log. Có thể chạy lại lệnh events với cùng tệp trạng thái để có lượt riêng và lặp batch để đo truy vấn trực tiếp. Dùng lần lượt từng lệnh, không chạy đồng thời. Chỉ gọi poll thành công một lần cho lịch. Kết quả chạy mới dùng phiên bản đã sửa nên không cần lặp lại các lỗi cũ.

```sh
python week2/lab.py poll --state ../trial.json
python week2/lab.py measure --state ../trial.json
python week2/lab.py cleanup --state ../trial.json
```

Lưu ảnh và số đo trước cleanup. Lệnh cuối xóa lịch, kết nối Streams, hàm, log, đối tượng S3 và các dòng DynamoDB của lần thử được định danh trong tệp trạng thái. Giữ nguyên stack tuần 1. Không dùng tệp trạng thái từ bên khác. Lần đo ban đầu dùng vị trí LATEST. Mã tái lập chọn TRIM_HORIZON cùng bộ lọc riêng để tránh bỏ qua sự kiện lúc khởi động.

## Phạm vi chi phí

Dùng [Athena](https://aws.amazon.com/athena/pricing/), [DynamoDB](https://aws.amazon.com/dynamodb/pricing/) và [Lambda](https://aws.amazon.com/lambda/pricing/) để quy đổi đơn vị đã đo. Với nhánh sự kiện, lấy đơn vị ghi đầu vào, đọc và ghi do SDK báo về, lượt thăm dò, số lần gọi và thời gian tính phí Lambda 256 MB. Không bao gồm yêu cầu bị hủy không trả thông số, lưu trữ, nhật ký, thao tác console, dọn dẹp và miễn phí. Nhánh lô chỉ ước tính phần quét Athena. Đây là ước tính thành phần, chưa phải hóa đơn hoặc phép so sánh tổng chi phí.

OpenAI Codex hỗ trợ triển khai, thử nghiệm, xử lý lỗi, xuất số đo và soạn báo cáo.
