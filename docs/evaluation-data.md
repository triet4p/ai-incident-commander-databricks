# Dữ liệu đánh giá cục bộ

Mọi dữ liệu thực tế của dự án phải nằm trong thư mục `data/` ở gốc repository. `.gitignore` loại trừ toàn bộ thư mục này, bất kể file là input công khai, rubric riêng tư hay output sinh tự động. Dữ liệu vẫn ở cùng thư mục dự án; không chuyển sang repository, branch hay worktree khác.

## Phân loại dữ liệu

- `data/public/historical-agent-inputs.json`: input công khai hiện hành, đã khớp rubric; chỉ gửi object `agent_input` cho agent.
- `data/private/s02-t09-evaluator-only.json`: rubric evaluator riêng tư theo schema `incident-evaluator-rubric/v2`; không gửi vào prompt/runtime agent, corpus, Volume, log hoặc export.
- `data/generated/`: fixture, SQL preview, manifest, tài liệu/corpus sinh cục bộ và input staged.

Các file trên là dữ liệu cục bộ, không được track hoặc đưa vào Git history. Code validator, tài liệu hướng dẫn không nhạy cảm và test fixture synthetic khai báo inline vẫn được track. Không đặt case document thực tế trong `docs/`, `tests/fixtures/` hoặc notebook; không dùng `.gitignore` như biện pháp thay thế cho việc dựng history sạch.

## Kiểm tra bộ case

Từ thư mục gốc dự án, chạy validator với các đường dẫn mặc định:

```powershell
uv run python -m synthetic_incidents validate-eval-cases
```

Lệnh đọc rubric evaluator riêng tư và input công khai hiện hành theo đường dẫn mặc định ở trên, tái sinh fixture xác định, đối chiếu tham chiếu và rà sentinel trong source tree. `data/private/evaluation-agent-inputs.json` là tài liệu input-only cũ, không phải rubric; `data/public/agent-inputs.json` là input cũ thiếu metadata cần thiết cho schema CLI. `data/` bị loại khỏi lần rà cây vì đây là nơi lưu evaluator truth; validator vẫn kiểm tra trực tiếp input công khai để không cho sentinel lọt vào file đó. Kết quả được rút gọn, không in rubric hoặc ID chứng cứ kỳ vọng.

Có thể chỉ rõ đường dẫn khi dùng bộ case khác:

```powershell
uv run python -m synthetic_incidents validate-eval-cases `
  --evaluator-file data/private/s02-t09-evaluator-only.json `
  --public-inputs data/public/historical-agent-inputs.json
```

`--profile` và `--warehouse-id` chỉ cần khi chủ động yêu cầu đối chiếu Gold theo chế độ read-only. Không chạy validator hoặc đồng bộ source bằng cách đưa dữ liệu evaluator vào candidate commit.

## Xác nhận ignore

Trước khi làm việc với dữ liệu mới, kiểm tra Git đang bỏ qua các đường dẫn đại diện:

```powershell
git check-ignore data/generated/example/manifest.json
git check-ignore data/public/historical-agent-inputs.json
git check-ignore data/private/s02-t09-evaluator-only.json
```

Nếu một data file đã từng được track hoặc xuất hiện trong history dự kiến gửi đi, cần dựng candidate từ base không chứa data đó; xóa file khỏi snapshot cuối cùng là chưa đủ.
