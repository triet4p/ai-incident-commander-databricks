# Lọc ứng viên truy hồi theo scope và thời điểm

Notebook `notebooks/retrieval_filters.py` dùng lại **cùng snapshot đã xác minh**, chỉ số đoạn và metadata đã chiếu ở các bước trước để trả lời: tài liệu/đoạn nào được phép xếp hạng tại một cutoff UTC, với service/kind/topic nào. Đây là bước **lọc ứng viên**, không phải pass xếp hạng thứ hai, không sinh đáp án và không xác minh AI Search native.

> **Trạng thái bằng chứng:** module, test local và notebook đã có; notebook **chưa được chạy trên Databricks** trong bước này. Kết quả local chứng minh invariants trên fixture synthetic inline, không chứng minh quyền đọc, Spark/Volume hay dịch vụ native. Không có index, bảng hay file corpus nào được tạo/sửa.

## Thứ tự quyết định

`src/synthetic_incidents/retrieval_filters.py` gọi lại lựa chọn ứng viên dùng chung của baseline/chunk và ghi riêng phần accounting trước xếp hạng:

1. Snapshot: selector `(batch_id, manifest_version)`, allowlist `RUNBOOK`/`POSTMORTEM`, URI/hash đã được bước đọc snapshot kiểm.
2. Availability: chỉ giữ `source_available_at_utc <= as_of_utc`; **bằng đúng cutoff vẫn tính**. Dòng đến sau cutoff là `NOT_YET_AVAILABLE`, không được nhìn trước.
3. Validity: khoảng nửa mở `[valid_from_utc, valid_to_utc)`. `valid_from == cutoff` được tính; `valid_to == cutoff` đã hết hiệu lực. `NOT_YET_VALID` bị loại trong mọi policy; `EXPIRED` chỉ được trả với `INCLUDE_HISTORICAL` và mang `revision_state = HISTORICAL`.
4. Scope filter: `service_id`, `document_kinds`, `topic` áp **sau** availability/validity. Filter không cộng điểm và không nới khi ít kết quả.
5. Đơn vị và xếp hạng: chỉ chunk của tài liệu đủ điều kiện mới được tính điểm; score, tie-break và `unit_config_sha256` giữ nguyên từ bước chunking.

`filter_candidates` trả số manifest row, số tài liệu available/valid/historical, số bị loại theo từng lý do và `document_key` của ứng viên. `run_filtered_chunk_search` kiểm lại từng hit sau xếp hạng có nằm trong tập đó không; hit lọt ra ngoài là `FILTER_LEAK`, dừng thay vì sửa kết quả. Metadata (nếu truyền vào) chỉ được gắn sau cùng và không đổi rank.

## Quy ước lọc và các ca đã kiểm

| Ca | Kết quả quan sát được ở test local |
| --- | --- |
| Kind/service | Cùng câu hỏi/cutoff/`k`: filter `document_kinds=["RUNBOOK"]` hoặc `service_id="svc_payments"` chỉ trả đúng kind/service; mỗi hit vẫn có đủ `document_key`, span và `content_sha256`. |
| Service nullable | Filter vắng mặt giữ cả tài liệu có service lẫn `service_id = null`; `service_id: null` chỉ lấy tài liệu không gắn service (`service_binding = UNASSIGNED`); service tên rỗng bị từ chối. |
| Không match | Có ứng viên nhưng không term trùng → `EMPTY`, `NO_MATCH`, không độn thêm hit dù `k` lớn. |
| Lọc quá chặt | Mọi tài liệu bị filter loại → `EMPTY`, `ALL_FILTERED_OUT`, `FILTERED` > 0; khác với `NO_ELIGIBLE_DOCUMENTS` và khác với `ERROR`. |
| Biên cutoff | Availability đúng bằng cutoff và `valid_from` đúng bằng cutoff được tính; availability sau cutoff, `valid_from` sau cutoff và `valid_to` đúng bằng cutoff bị loại với lý do riêng. |
| Bản mới sau cutoff | Cùng `document_id`, version mới hơn có nhiều term trùng hơn nhưng `source_available_at_utc` sau cutoff → vẫn bị loại; hit là bản cũ đã khả dụng. |
| Bản lịch sử | Bản cũ đã hết hiệu lực và bản mới hơn (điểm cao hơn) chỉ khả dụng sau cutoff: policy hiện hành trả `NO_ELIGIBLE_DOCUMENTS`; `INCLUDE_HISTORICAL` trả đúng bản cũ với `EXPIRED`/`HISTORICAL`, không lấy bản mới. |
| Không nới scope | Scope hẹp hơn trả ít hit hơn `k` hoặc rỗng vẫn giữ nguyên kết quả đó; so sánh ghi `broadening_detected = false` và không score nào được dùng để kéo thêm hit. |
| Allowlist nghiêm | Filter lạ, kind ngoài `{RUNBOOK, POSTMORTEM}`, mảng kind rỗng, `k <= 0`, cutoff không có offset, scope chưa chuẩn hóa hoặc row kind cấm bị từ chối trước khi xếp hạng. |

## Lọc trước hay sau xếp hạng

- **Trước xếp hạng** (`PRE_RANKING`): là đường được dùng cho kết quả có thẩm quyền trong notebook này. Ứng viên ngoài scope không bao giờ vào danh sách tính điểm, nên rank trong cùng scope là rank thật của tập đủ điều kiện.
- **Sau xếp hạng** (`POST_RANKING_SIMULATION`): `simulate_postfilter` lấy kết quả của scope rộng, bỏ hit không còn đủ điều kiện và **không lấy hit thay thế**. Rank gốc được giữ; `returned` có thể nhỏ hơn `k`. Đây là mô phỏng tác động lên recall của một dịch vụ chỉ lọc được sau retrieval hoặc trả thiếu `k`, **không phải bằng chứng AI Search native**: trường `native_capability_claim` luôn là `NOT_VERIFIED`.

Không có đường nào trả đoạn ngoài allowlist/scope để "đủ `k`". Một hit cũng không cấp quyền đọc thêm URI hay trở thành chỉ dẫn cho agent; xem [hợp đồng chứng cứ](retrieval-evidence-contract.md) §6.

## Đối chiếu một yếu tố

`compare_filter_scopes` chỉ nhận scope hẹp hơn đúng các filter đã khai báo: thêm filter mới hoặc thu hẹp giá trị là được, nhưng **bỏ một filter đã có ở scope rộng là nới scope** và bị từ chối. Nó kiểm cùng snapshot/fingerprint, query hash, cutoff, policy, `k`, `unit_config_sha256` và ranking config, rồi ghi observation (trạng thái, reason code, khóa/span, số đếm) của scope rộng/hẹp và của phép lọc sau xếp hạng. Không so score thô giữa hai scope; `changed_factor = FILTERS_ONLY`. Nếu scope không phải thu hẹp thật hoặc có hit mới lọt vào, đó là `FILTER_COMPARISON_INVALID`/`FILTER_LEAK`, không phải kết quả so sánh.

## Widget

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id`, `manifest_version` | Có | Đúng cặp selector của Gold manifest. |
| `expected_snapshot_sha256` | Không | Pin fingerprint; lệch là `SNAPSHOT_DRIFT` trước khi đọc. |
| `project_src_path` | Không | Thư mục `src` (hoặc gốc repo) đã đồng bộ cùng notebook; nếu trống, notebook tìm package từ thư mục làm việc và các thư mục cha. |
| `as_of_utc` | Có | Cutoff UTC có offset, dùng chung cho mọi case. |
| `k`, `validity_policy` | Có | Số kết quả tối đa; `CURRENT_AT_AS_OF` hoặc `INCLUDE_HISTORICAL`. |
| `strategy`, `max_bytes`, `overlap_bytes` | Có | Phải khớp cấu hình chunk đã dùng ở bước trước. |
| `filter_case_path` | Không | JSON trong `data/` bị ignore: chỉ `case_id`, `query_text` và `filters` được phép. |

Mỗi case chạy ở scope rộng (không filter) và scope hẹp khai báo, với cùng module snapshot/chunk/metadata. Kết quả in và `dbutils.notebook.exit` dưới dạng JSON body-free gồm `snapshot`, `chunk_config`, `filter_config`, và `cases`: trạng thái ứng viên, `filter_stage` của ba đường, danh sách khóa/span đã quan sát và `filter_comparison`. Không có body, sentinel, nhãn hay ground truth trong output.

## Tái lập và giới hạn

Local (không đọc `data/` hay workspace):

```powershell
uv run pytest tests/test_retrieval_filters.py tests/test_retrieval_metadata.py tests/test_retrieval_chunking.py tests/test_retrieval_baseline.py tests/test_retrieval_snapshot.py -q
```

Trên Databricks, sau khi snapshot/chunk/metadata đã chuẩn bị: đồng bộ cùng phiên bản mã và notebook theo [quy trình Git](git-sync-runbook.md), cài dependency từ `requirements.txt` trong phiên sạch, chốt widget rồi chạy. Kiểm `snapshot_sha256` và `unit_config_sha256` không đổi giữa các cấu hình trong một lần chạy; mọi hit của scope hẹp phải nằm trong danh sách khóa của scope rộng; rerun cùng cấu hình phải giữ khóa/span và số đếm. `PARTIAL` không được chấm mặc định, `ERROR` dừng cell và không tính là miss.

Chưa có lượt chạy notebook, quyền UC/Volume, index native, sync hay query thật trong bước này; không có `hit@k`, recall số học, latency hay so sánh engine. Việc xác minh runtime và (nếu được phép) native thuộc các bước sau với phê duyệt riêng.

- [Hợp đồng chứng cứ truy hồi](retrieval-evidence-contract.md) — thứ tự as-of, trạng thái rỗng/thiếu/lỗi và ranh giới tin cậy.
- [Đọc snapshot allowlist](retrieval-snapshot.md) — nguồn manifest/bytes đã xác minh.
- [Chia tài liệu thành đoạn](retrieval-chunking.md) — chunk, span và so sánh document/chunk.
- [Chiếu metadata](retrieval-metadata.md) — service nullable và lineage hai revision.
- [Tách thay đổi ranking](retrieval-ranking.md) — pass thứ hai chỉ sắp xếp lại đúng tập ứng viên đã lọc; candidate generation đổi phải báo pipeline comparison.
