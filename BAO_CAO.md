# Lab 8: Gossip + Quorum Key-Value Store

## Đề (slide 36-38)
5 bản sao qua TCP; quorum Gifford cấu hình N_R, N_W; gossip push-pull mỗi 2 giây; tombstone.

## Chạy
`python main.py` (mất khoảng nửa phút do chu kỳ gossip)

## Thiết kế
- Bản ghi: key -> {val, ver, writer, tomb, at}.
- Điều kiện: N_R + N_W > N (đọc giao ghi) và N_W > N/2 (hai lần ghi giao nhau).
- Ghi: đọc version từ N_W node, tăng 1, ghi vào đúng các node đó. Đọc: lấy version lớn nhất trong N_R node.
- Anti-entropy: gửi trạng thái (push), nhận phần bên kia mới hơn (pull).
- Xoá là ghi một tombstone có version mới, nhờ đó bản cũ không "hồi sinh". Dọn sau TOMBSTONE_TTL = 30 giây.

## Lưu ý trong demo
Gossip được tắt lúc đầu để thấy node ngoài write quorum còn cũ. Mất 2 node vẫn ghi được (N_W=3); mất 3 node thì bị từ chối.

## Giới hạn
Ghi đồng thời được phân xử bằng (ver, writer), không phải vector clock. Ghi quorum không nguyên tử.
Node offline lâu hơn T_cleanup có thể làm dữ liệu đã xoá sống lại. Dữ liệu chỉ ở RAM.

Read quorum và write quorum được chọn ngẫu nhiên, nên có thể khác nhau nhưng luôn giao nhau vì N_R + N_W > N.
