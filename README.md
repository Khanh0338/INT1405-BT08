# Bài tập 08: Distributed Gossip & Quorum KV Store Simulator

## A. Thông tin chung

- **Trường:** Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh
- **Khoa:** Công nghệ Thông tin 2
- **Môn học phần:** INT1405 - Hệ thống Phân tán
- **Mã sinh viên:** N23DCCN097
- **Họ và tên:** Dương Quốc Khánh
- **Email trường:** n23dccn097@student.ptithcm.edu.vn

## B. Mô tả bài tập

Bài tập cuối **bài giảng 8** (nhóm bài tính điểm giữa kỳ).

**Ngôn ngữ / công nghệ yêu cầu:** Python, Java, or Go (TCP/UDP Sockets)

**Yêu cầu:** 5 replica servers (S1..S5) combining Gifford Quorums (NR, NW), 2s Push-Pull Anti-Entropy gossip, and Tombstones.

**Sản phẩm cần nộp:** Replica & proxy code, anti-entropy convergence & tombstone trace logs, design report.

**Tiêu chí chấm:**

- Gifford Quorum Voting Implementation (35%): Configurable NR/NW thresholds and highest-version read resolution.
- Anti-Entropy Sync Logic (30%): Periodic 2-second Push-Pull gossip synchronization between random peers.
- Tombstone Handling (25%): Death Certificates (is_tombstone) for reliable distributed key deletions.
- Documentation (10%): Clear code comments and architectural summary of convergence behavior.

Thiết kế và giải thích chi tiết: [BAO_CAO.md](BAO_CAO.md)

## Cài đặt và chạy

Cần Python 3.10 trở lên.

Không cần cài thư viện ngoài.

```bash
python main.py
```

Chương trình không cần dữ liệu đầu vào; dữ liệu mẫu được tạo sẵn trong mã. Kết quả mẫu: [output.log](output.log).

## Ảnh chụp màn hình

![Kết quả ](images/ket-qua.png)
