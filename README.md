# Đề tài 870 · Báo cáo đơn hàng theo lô và theo sự kiện

- [Tuần 3 – Đo lặp 1.000 và 10.000 đơn, kiểm tra cấu hình, theo dõi CloudWatch](week3/README.md)
- [Tuần 2 – Tích hợp hai nhánh trên AWS và so sánh từ cùng mốc phát](week2/README.md)

Tuần 1 kiểm tra xem hai cách xử lý có trả về cùng kết quả khi nhận sự kiện trùng hoặc sai thứ tự hay không. Dữ liệu là giả lập. Các lệnh kiểm thử dưới đây chạy trên máy và không gọi AWS.

## Tái lập kết quả trang 2 của báo cáo

Dùng Python 3.11 (đã thử với 3.11.9) trong thư mục gốc của repo. Giữ các phép kiểm tra `assert` bằng cách chạy ở chế độ mặc định.

```sh
python kiem_thu_tuan_1.py
```

Chỉ cần thư viện chuẩn. Chương trình dừng với `AssertionError` nếu có sai lệch. Kết quả mong đợi:

```csv
orders,records,paid,cancelled,revenue_usd,items,matched_groups
1000,2300,800,200,104058.15,2410,6
10000,23000,8000,2000,1004722.08,24086,6
50000,115000,40000,10000,5028758.25,119739,6
```

Mỗi lần thử có 2 ngày và 3 ngành hàng. Mỗi nhóm phải khớp 4 chỉ số gồm số đơn đã thanh toán, số đơn đã hủy, doanh thu theo cent và số sản phẩm bán. Ba mức tải cho tổng cộng 18 phép so sánh nhóm.

- `generate()` dùng seed 870, hủy 1 trong 5 đơn, phát lại trạng thái PAID của 1 trong 10 đơn rồi xáo trộn toàn bộ sự kiện.
- `batch()` dùng SQLite chọn phiên bản cao nhất của mỗi đơn trước khi tổng hợp.
- `stream()` bỏ qua phiên bản cũ hoặc lặp. Khi gặp phiên bản mới, hàm trừ đóng góp cũ rồi cộng đóng góp mới. Ngày và ngành hàng của mỗi đơn cố định.
- Ca kiểm tra nhỏ trong `run()` xác nhận việc phát lại PAID sau CANCELLED không làm tăng doanh thu.

## Đối chiếu SQL trên máy (tùy chọn)

```sh
python -m pip install duckdb==2.0.1
python doi_chieu_sql.py
```

Script tạo lại dữ liệu JSON Lines và CSV trong `reproduced/`, chạy [truy vấn dự kiến cho Athena](bao_cao_athena.sql) bằng DuckDB rồi so từng nhóm với cả hai hàm trên. Ba cột in ra lần lượt là số đơn, số nhóm và doanh thu theo cent.

## Mẫu hạ tầng

[ha_tang_tuan_1.yaml](ha_tang_tuan_1.yaml) là mẫu CloudFormation của đợt triển khai tuần 1 ở us-east-1. Mẫu khai báo một bucket S3, một database và một bảng Glue, hai bảng DynamoDB. Orders bật Streams. Tham số LabVpc tham chiếu VPC có sẵn. ExistingLabRole mặc định là LabRole. Mẫu không tạo vai trò IAM.

Có thể kiểm tra tĩnh nếu đã cài cfn-lint:

```sh
cfn-lint -t ha_tang_tuan_1.yaml -r us-east-1 us-west-2
```

Các phép thử trên chưa đo độ trễ và chi phí khi chạy Athena, Lambda hoặc Scheduler trên AWS. Ảnh console trong báo cáo được nộp riêng cho giảng viên.

## Hỗ trợ AI

Antigravity hỗ trợ bản nháp và gợi ý thiết kế. OpenAI Codex hỗ trợ viết và chạy mã kiểm thử, soạn mẫu CloudFormation, thao tác triển khai qua AWS Console và soạn hướng dẫn tái lập.
