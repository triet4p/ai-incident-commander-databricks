# Dữ liệu đánh giá cục bộ

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Các path `data/` và validator local chỉ ghi cách đã dùng trước S09. Lượt mới dùng input do Databricks tạo và nhãn chỉ ở phạm vi Databricks được duyệt cho scorer. Xem [luật hiện hành](../.agents/rules/execution-evidence.md).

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

## Bộ case đóng băng fleet-v2 (96 case)

Bộ oracle cho corpus v2 gồm đúng 96 case, sinh hoàn toàn từ batch đã sinh và nhãn riêng trước mọi lượt baseline: track `structured` 32 / `retrieval` 40 / `mixed` 24; nhóm `sufficient`/`insufficient`/`noisy_resolvable` mỗi nhóm 32. Chia dev/holdout 48/48 theo incident (structured/mixed) và theo họ tài liệu (retrieval), không bao giờ theo revision gần trùng; mỗi phía có structured 6/5/5, retrieval 6/5/9, mixed 4/6/2 (thứ tự sufficient/insufficient/noisy), nên mẫu số hit@3 dev là đúng 15 case retrieval ANSWERABLE (6 sufficient + 9 noisy) và mẫu số empty-correct dev là 11. Quota bẫy chính khớp ledger mục tiêu: S1–S12 cộng 56 theo cột dev/holdout của ledger, U1–U10 mỗi bẫy 4 case tách đúng 2 dev / 2 holdout. Ba bẫy sentinel (U6), cross-reference (U9) và near-metric (U10) có instance ở họ tài liệu thứ hai trên phía đối diện, nên cả hai phía đều đo được từng bẫy; các case cùng bẫy phân biệt nhau bằng cutoff/distractor/chữ ký chấm điểm, và validator từ chối mọi cặp case trùng nội dung chấm điểm ngoài `case_id`.

Schema và bộ dựng nằm trong code được track: `fleet_cases.py` (quota, schema, freeze), `fleet_case_validation.py` (kiểm khóa/chứng cứ/gap/rò rỉ/freeze), `fleet_case_context.py` + `fleet_case_documents.py` (khóa tài liệu/span theo họ), `fleet_case_build.py` (chọn case xác định + runner). Case thật chỉ nằm ở `data/private/fleet-v2-evaluation-cases.json`, freeze ở `data/private/fleet-v2-freeze.json`; cả hai đều bị ignore và không chứa câu trả lời trong `case_id` hay query. Freeze gồm `(batch_id, manifest_version=retrieval-corpus-v2, snapshot_sha256)`, chunk config `section/600/overlap 0` UTF-8, `k=3`, định nghĩa metric (hit@3 mẫu số 15, recall/full-set AND, empty-correct mẫu số 11, PARTIAL/ERROR không tính miss), filter pin theo `case.scope`, danh sách dev/holdout, `case_set_sha256` và `freeze_id`. `unit_id` không bị pin làm oracle; span bắt buộc không nằm trọn trong một chunk chuẩn thì tính miss ở bước chấm sau.

Tái sinh và kiểm chứng cục bộ (không chạy baseline, không hiệu chuẩn, không mở holdout):

```powershell
uv run python -m synthetic_incidents.fleet_case_build `
  --cases-out data/private/fleet-v2-evaluation-cases.json `
  --freeze-out data/private/fleet-v2-freeze.json `
  --report-json artifacts/sprint-5/s05-t11/case-report.json `
  --report-md artifacts/sprint-5/s05-t11/case-report.md
uv run pytest tests/test_fleet_cases.py -q
```

Runner sinh lại batch fleet-v2 xác định, dựng 96 case, chạy validator toàn bộ (quota, chia phía, độ phủ bẫy 2/2 cho mọi bẫy retrieval, phân giải khóa quan sát và span trên source bytes, lý do loại distractor, đúng một `missing_condition` cho case insufficient, danh tính freeze so với snapshot đã đo độc lập) rồi mới ghi file. Báo cáo ở `artifacts/` không chứa body, query hay khóa chứng cứ.
