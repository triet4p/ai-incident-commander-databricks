# Tách thay đổi xếp hạng khỏi lọc ứng viên

Notebook `notebooks/retrieval_ranking.py` lấy lại snapshot đã xác minh ở T03, chỉ số đoạn ở T05, chiếu metadata ở T06 và **quyết định ứng viên đã lọc** ở T07, rồi chạy hai lần xếp hạng trên đúng một tập ứng viên. Lần một là điểm lexical đã khóa từ baseline T04; lần hai là pass xếp hạng thứ hai trên chính các unit đó. Đây là bài lab tách yếu tố ranking (A2), không phải agent, không chấm chất lượng, không gọi AI Search hay native reranker.

> **Trạng thái bằng chứng:** module, notebook và test local đã có; `12 passed` trên fixture synthetic inline. Notebook **chưa chạy trên Databricks** trong bước này. Không có index, bảng, file dữ liệu hay resource native nào được tạo/sửa; không có số `hit@k`, `recall@k`, latency hay quota được suy ra.

## Thuật toán đã khóa

Tokenization dùng chung với baseline: `casefold()`, regex ASCII `[a-z0-9]+`, giữ token có ít nhất 3 ký tự; mỗi query token chỉ đếm một lần. Chỉ đọc span byte đã xác minh của unit, không đọc metadata để tính điểm.

| Pass | Điểm | Ý nghĩa |
| --- | --- | --- |
| Đầu (`LEXICAL_DISTINCT`) | `số query token distinct có mặt trong span` | Đúng công thức baseline T04, dùng làm đối chứng. |
| Thứ hai (`LEXICAL_PROXIMITY`) | `distinct × 10 + đoạn liền dài nhất` | `đoạn liền` là chuỗi dài nhất các token liên tiếp trong span đều thuộc tập query token; bị chặn ở số query token distinct. |

Hệ số `10` và cách chặn được công bố trong config; điểm của pass thứ hai không cộng thêm từ service/topic/kind, `source_version`, `ingested_at_utc`, rank hay kết quả chấm. Lặp lại một term không thể nhận bonus vô hạn: query có 2 term distinct thì bonus tối đa là 2, dù span lặp term đó sáu lần.

Thứ tự cuối cùng của **cả hai** pass là tie-break hợp đồng:

```text
-score giảm dần, document_id, document_version, content_sha256,
byte_start, unit_id tăng dần
```

Vì vậy cùng điểm thì thứ tự do identity quyết định, không phải thứ tự đọc file hay thời gian chạy. Config được băm bằng canonical JSON:

| Pass | `score_kind` | `config_sha256` |
| --- | --- | --- |
| Đầu | `LEXICAL` | `2a7617a85ff5529e21bb4c8c9be23ba7bfe3dec4384a5cc96ddf9956d9e27d8a` |
| Thứ hai | `LEXICAL_PROXIMITY` | `3681d83a082ae06b76f21c7281c3f8ecc2660fc7bf9a678278212c040e247244` |

Config pass đầu bằng đúng `ranking.config_sha256` đã công bố ở baseline; điều đó cho phép khẳng định chỉ chiến lược xếp hạng đổi, không phải scoring rule của baseline.

## Đây là pass thứ hai thật, không phải thay engine

`build_ranked_pool` chỉ tạo pool từ `filter_candidates` của T07 và các chunk đã back-map từ T05: availability `<= cutoff`, validity nửa mở, service/kind/topic, selector/allowlist và hash đều đứng trước ranking. Mỗi candidate mang sẵn hai điểm được tính từ cùng span; `rerank_candidates` chỉ sắp xếp lại tuple candidate đó và không sinh unit, không kéo thêm document, không đổi `unit_id`, span, filter, cutoff hay `k`.

`compare_ranking_pools` kiểm cùng query id/hash, cutoff, policy, filter, `k`, snapshot fingerprint, `unit_config_sha256`, filter stage và **tập identity candidate trước khi cắt `k`**. Tập khác nhau thì dừng với `PIPELINE_COMPARISON_REQUIRED`: phải báo so sánh `PIPELINE_COMPARISON` cho toàn pipeline, không được gán thay đổi cho riêng rerank. ANN/hybrid làm đổi candidate generation cũng rơi vào nhóm đó; notebook này không có đường đó. Gọi là rerank ở đây vì có pass tính điểm/sắp xếp thứ hai trên cùng ứng viên; không có model reranker native, embedding hay endpoint nào được dùng (`native_reranker_claim = NOT_VERIFIED`).

Envelope của mỗi pass giữ shape hợp đồng: `ranking.pass`, `ranking.config_sha256`, `ranking.score_kind`, khóa document/version, URI/hash, span, `validity_state`/`revision_state`, `filter_stage`, `evidence_accounting` và `hits`. Metadata T06 được gắn sau khi đã lập envelope; thứ tự trước/sau phải giống nhau, nếu lệch là `METADATA_RANK_CHANGED`. Điểm chỉ so sánh trong cùng run/config; bảng đối chiếu báo rank theo `unit_id`, không so điểm thô giữa hai pass và không tính metric chất lượng.

## Các ca đã quan sát trên fixture inline

| Ca | Kết quả local quan sát được |
| --- | --- |
| Đổi thứ tự | Query `checkout latency`, hai document có cùng điểm control `2`: `doc_a` (`checkout service latency`) đứng trước do tie-break; `doc_z` (`checkout latency`) có bonus 2 nên điểm `22` so với `21` và đứng trước sau pass hai. `rank_changes` ghi đúng hai `unit_id`, `changed_factor = RANKING_ONLY`, `candidate_generation = UNCHANGED`. |
| Không cải thiện / không đổi | Query một term `checkout`: cả hai document có điểm `10 + 1`, thứ tự `doc_a`, `doc_z` giữ nguyên; báo `order_changed = false`. Thay đổi điểm không tự ý nghĩa là chất lượng tốt hơn. |
| Bonus bị chặn | Span lặp `checkout` sáu lần với query hai term: điểm control `1`, điểm pass hai `12` (`10 + 2`), không cộng sáu lần. |
| Overlap không nhân chứng cứ | Config `size`, `max_bytes = 60`, `overlap_bytes = 20`, span `[0,60)` và `[40,77)` đều khớp: `matched_units = 2`, `overlap_matches = 1`, `evidence_count = 1` revision. Hai chunk vẫn là hai unit xếp hạng, nhưng một revision chỉ đếm một lần. |
| Filter/Lật scope | `service_id = svc_missing` cho `ALL_FILTERED_OUT`; pass hai không có candidate và không padding. Query `shard quorum rebalance` cho `EMPTY`/`NO_MATCH`, `hits = []`. |
| Bản sau cutoff | Document version 2 có cụm từ liền nhau nhưng `source_available_at_utc` sau cutoff; cả hai pass chỉ trả version 1. |
| Rerun | Cùng snapshot/scope/index và config cho cùng `unit_id`, span, điểm và rank dù `run_id`/`created_at_utc` đổi; gắn metadata không đổi thứ tự. |

`evidence_count` ở đây là số **revision nội dung** riêng trong tập candidate đã khớp, không phải số expected unit đã chấm. Quy tắc "một expected unit chỉ tính một lần dù nhiều chunk overlap" thuộc scorer riêng tư T10; notebook chỉ ghi số đếm để không tự nhân bản chứng cứ. `order_changed` là quan sát thứ tự, không phải khẳng định pass hai tốt hơn: không có nhãn, ground truth hay scorer trong phạm vi này.

## Widget

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id`, `manifest_version` | Có | Đúng cặp selector của Gold manifest. |
| `expected_snapshot_sha256` | Không | Pin fingerprint; lệch là `SNAPSHOT_DRIFT` trước khi đọc. |
| `project_src_path` | Không | Thư mục `src` (hoặc gốc repo) đã đồng bộ cùng notebook; nếu trống, notebook tìm package từ thư mục làm việc và các thư mục cha. |
| `as_of_utc` | Có | Cutoff có offset ISO-8601, dùng cho mọi case. |
| `k`, `validity_policy` | Có | Số kết quả tối đa; `CURRENT_AT_AS_OF` hoặc `INCLUDE_HISTORICAL`. |
| `strategy`, `max_bytes`, `overlap_bytes` | Có | Phải khớp cấu hình chunk đã dùng ở T05. |
| `ranking_case_path` | Không | JSON trong `data/` bị ignore: chỉ `case_id`, `query_text`, `filters`. |

Notebook in và trả qua `dbutils.notebook.exit` JSON body-free gồm `snapshot`, `chunk_config`, `ranking_config` và `cases`. Mỗi case có trạng thái ứng viên, `ranking`/`hits` của hai pass, `evidence_accounting` và `ranking_comparison` với `control_order`, `reranked_order`, `returned_*`, `rank_changes`, `quality_claim = NOT_ASSESSED`, `native_reranker_claim = NOT_VERIFIED`. `PARTIAL` không được chấm mặc định; `ERROR` dừng cell, không tính là miss.

## Tái lập và giới hạn

Local, không đọc `data/` hay workspace:

```powershell
uv run pytest tests/test_retrieval_ranking.py tests/test_retrieval_filters.py tests/test_retrieval_metadata.py tests/test_retrieval_chunking.py tests/test_retrieval_baseline.py tests/test_retrieval_snapshot.py -q
```

Trên Databricks, sau khi snapshot/chunk/metadata đã chuẩn bị: đồng bộ cùng phiên bản mã theo [quy trình Git](git-sync-runbook.md), cài dependency từ `requirements.txt`, chốt widget rồi chạy notebook bằng compute dự án. Kiểm fingerprint/`unit_config_sha256` không đổi giữa hai pass, mọi hit nằm trong tập ứng viên đã lọc, rerun cùng cấu hình giữ khóa/span/rank. Không chạy bằng SQL Warehouse rồi gọi là notebook đã chạy.

Chưa có lần chạy notebook, xác minh quyền UC/Volume, index native, embedding, sync/query hay UI trong bước này. Không có tuyên bố cải thiện độ đúng, không so điểm giữa engine, không đưa nhãn/ground truth vào workspace/Git, và retrieved text vẫn là dữ liệu không đáng tin, không phải chỉ dẫn hay quyền truy cập.

- [Hợp đồng chứng cứ truy hồi](retrieval-evidence-contract.md) — tie-break, as-of, trạng thái rỗng/thiếu/lỗi và §7.3 chống tính lặp overlap.
- [Lọc ứng viên](retrieval-filters.md) — nguồn duy nhất của tập ứng viên trước xếp hạng.
- [Baseline tài liệu](retrieval-baseline.md) — scoring rule được giữ làm pass đầu.
- [Chia đoạn](retrieval-chunking.md) và [chiếu metadata](retrieval-metadata.md) — span/hash/ID và bất biến metadata không đổi rank.
