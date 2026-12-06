# Hai guard cho candidate native trước khi vào context

Trang này giải thích cách một kết quả AI Search **có điều kiện** được xem là candidate, không phải chứng cứ. Đây là phần nối tiếp [hướng dẫn retrieval tool](retrieval-evidence-tool.md) và [hợp đồng chứng cứ](retrieval-evidence-contract.md); runtime vẫn sở hữu scope, policy, registry công cụ và citation. Mã trong dự án **không gọi Databricks hay model**: nó nhận một observation chỉ đọc và một nguồn candidate do runtime cung cấp.

## Quyết định phạm vi: phát triển được, bật baseline thì chưa

| Câu hỏi | Kết luận từ bằng chứng hiện có | Hệ quả |
| --- | --- | --- |
| Có đường native được phép để phát triển guard không? | Có, ở mức **logic và fixture**. Preflight đã đọc metadata index do dự án sở hữu ở trạng thái `ONLINE_NO_PENDING_UPDATE`, đồng bộ `TRIGGERED`; S03 đã có một lần query read-only có đối chiếu và thấy bản hết hạn ở hạng cao. | Viết được hai guard, test được bằng candidate synthetic inline; không cần endpoint hay quota mới. |
| Có đủ điều kiện đưa native vào baseline không? | Chưa. Preflight không chứng minh identity/quota notebook, marker freshness tại cutoff hay lọc as-of an toàn; S03 chỉ có một lần chạy query read-only được ghi nhận. | `native_retrieval` mặc định `false`; policy mặc định `enabled=false`; guard dừng trước query cho đến khi gate runtime riêng PASS. |
| Có viết adapter giả để báo đạt không? | Không. `NativeCandidateSource` chỉ là giao diện; fixture nằm trong test và được ghi rõ là oracle. | Không có client native, không có `query-index`, không có payload giả vờ là kết quả thật. |

## Trách nhiệm từng module

| Module | Làm gì | Không làm gì |
| --- | --- | --- |
| `src/incident_investigation/native_policy.py` | Giữ policy runtime-owned, mặc định tắt; chuẩn hóa observation; chạy guard readiness/freshness. | Đoán marker từ tên index, coi `ONLINE` là đủ, thực hiện query. |
| `src/incident_investigation/native_candidates.py` | Định nghĩa candidate, request chỉ có equality filter và giao diện nguồn chỉ đọc. | Tin snippet/index metadata như provenance; nhận SQL/range/cutoff từ model. |
| `src/incident_investigation/native_guard.py` | Chạy hai guard theo thứ tự, đối chiếu candidate với snapshot đã verify, phát envelope cùng dạng tool khác. | Trả candidate bị loại, fallback sang engine khác, tự nới `k`/scope/cutoff. |
| `src/incident_investigation/native_context.py` | Chiếu **kết quả đã guard** thành hai chế độ context và so leak theo ID/snippet. | Nhận raw candidate làm đầu vào payload; chèn text, role hay quyền. |

## Guard 1 — readiness/freshness, trước mọi query

Policy chỉ được bật khi có đầy đủ: tên index ba cấp đúng project gold schema, bảng nguồn, version bảng nguồn từ marker REST của đường `TRIGGERED`, snapshot/config hash, số hàng, principal được duyệt và quyền `CAN_QUERY`, kèm nguồn của từng marker. Observation là tập giá trị chỉ đọc do runtime cung cấp cho **lần điều tra này**.

Thứ tự dừng (không query best effort):

1. `native_retrieval=false` hoặc policy tắt → `NATIVE_DISABLED`.
2. Thiếu nguồn marker (kể cả thiếu provenance của version) → `SYNC_MARKER_MISSING`.
3. Principal hoặc quyền lệch → `SCOPE_DENIED`.
4. Index không có `ready=true` được chuẩn hóa, version/snapshot/config/số hàng lệch → `INDEX_NOT_READY` hoặc `INDEX_STALE`.
5. Policy khác snapshot/chunk pin của scope → `SNAPSHOT_DRIFT` / `SCOPE_DENIED`.

Guard dùng lại `check_index_readiness` của S03 thay vì tự định nghĩa lại khái niệm "index đã sync đúng version". `ONLINE_NO_PENDING_UPDATE` truyền nguyên dạng raw không được tính là ready; state `ONLINE` mà thiếu `ready=true` cũng dừng. Không có giả định đồng bộ nguyên tử giữa sync và query.

## Guard 2 — application as-of, sau query nhưng trước tool result/context

Request gửi đi chỉ chứa `query_text`, `k`, tên index và equality filter mà API đã quan sát hỗ trợ (service/topic/kind/snapshot/config). **Không** gửi cutoff hay range predicate: API native không có cột trạng thái `CURRENT`/`EXPIRED` và không tự áp `CURRENT_AT_AS_OF`.

Với mỗi candidate, guard dựng tập tin cậy từ `filter_candidates` của S03 trên snapshot đã verify, rồi kiểm tra:

- `document_key`, service/kind/topic, availability, validity, span byte, `content_sha256` và `chunk_text_sha256` phải khớp **hàng/bytes đã verify**; mọi field của candidate lệch đều bị loại, dù rank cao.
- Nhiều revision `CURRENT` cùng `document_id` bị cô lập trước khi có hit; xung đột là `PARTIAL`, không phải "bản mới nhất".
- Availability `source_available_at_utc <= cutoff` kể cả bằng đúng; validity là nửa mở `[valid_from, valid_to)`; `valid_to == cutoff` đã hết hạn. Không dùng `ingested_at_utc`.
- Hit được **tạo lại từ dữ liệu verify**, với `score_kind = NATIVE_RANK_ONLY` (xếp theo rank, không phải điểm relevance có thể so với engine khác). Snippet của candidate không bao giờ nằm trong hit.

Kết quả: `HIT` khi có đủ `k` hit hợp lệ; `EMPTY` chỉ khi snapshot phủ đầy đủ và thực sự không có đơn vị đủ điều kiện (kèm lý do riêng); `PARTIAL` khi có xung đột, hash lệch, marker lệch hoặc **lọc sau top-k làm thiếu `k` dù vẫn còn đơn vị hợp lệ**. Trường hợp cuối gắn `top_k_all_filtered=true` khi mọi candidate bị loại; không backfill, không nới filter và không tuyên bố `EMPTY` có thẩm quyền.

## So payload trước/sau guard cho hai chế độ context

`compare_context_payloads` nhận danh sách candidate thô **chỉ để kiểm tra** và trả về ID bị loại, ID được nhận cùng cờ leak theo từng chế độ; text của candidate không được copy vào kết quả so sánh. `build_context_payloads` chỉ nhận `NativeGuardResult`, nên raw candidate không có đường vào payload:

- `PRELOADED`: mang envelope hash, query ID và con trỏ chứng cứ body-free đã guard.
- `ON_DEMAND`: chỉ mang envelope hash/query ID; không có evidence key hay body trước lượt gọi tool.

Cả hai chế độ đều dùng chung một envelope đã guard, nên citation sau này vẫn truy về cùng nguồn thẩm quyền.

## Tự chạy và kiểm lại

Từ gốc repo:

```powershell
uv run pytest tests/test_native_candidate_guard.py tests/test_retrieval_evidence_tool.py -q
```

Bộ test synthetic kiểm: mặc định tắt và không query, expired ở hạng cao, future revision, availability/validity đúng biên, sai service/ID/hash/span/snapshot/config, xung đột revision, marker thiếu/stale, principal lệch, top-k bị lọc hết, thiếu `k` có coverage gap, `EMPTY` có thẩm quyền, và ID/snippet bị loại không xuất hiện ở cả hai payload context. Không đọc `data/`, không gọi Databricks hay model.

Ví dụ tối giản (runtime đã có observation và nguồn candidate được phép):

```python
from incident_investigation import (
    NativeBranchPolicy,
    NativeEvidenceGuard,
    NativeReadinessObservation,
)

guard = NativeEvidenceGuard()
result = guard.guard(
    scope=scope,                       # runtime đóng băng, native_retrieval=True
    args=args,                         # đối số đóng, k có trần
    policy=NativeBranchPolicy(),       # mặc định tắt: result.ERROR, không query
    observation=observation,           # marker chỉ đọc do runtime cung cấp
    candidate_source=source,           # giao diện, không phải adapter giả
    retrieval_source=retrieval_source, # snapshot đã verify của S03
    call_id="call-native-local-01",
)
print(result.envelope.status.value, result.query_calls)
```

Trong notebook đích, runtime phải tự cung cấp observation từ API/REST được phép và hiện thực nguồn candidate bằng đường query đã được duyệt ở gate riêng. Chưa có bước đó thì giữ ví dụ trên ở trạng thái tắt; không thay fixture bằng một client "giống thật" để tuyên bố native đã chạy.

## Giới hạn hiện tại

- Chỉ kiểm local deterministic; chưa query index, chưa xác nhận quota/identity notebook và chưa chứng minh cutoff/drift trên runtime đích.
- Baseline `search_evidence` vẫn dùng `LOCAL_CHUNK` và từ chối `native_retrieval=True`; nhánh native là module riêng, chưa nối vào demo.
- Đây không phải trace, tool-calling, streaming hay phán đoán chất lượng; những phần đó thuộc các bước runtime riêng.
- Config hash trong ví dụ là giá trị của fixture; runtime phải pin hash do mã S03 đang dùng, lệch là `SCOPE_DENIED`.

## Tài liệu liên quan

- [Hướng dẫn retrieval tool](retrieval-evidence-tool.md) — đường baseline as-of và đọc lại unit.
- [Hợp đồng chứng cứ](retrieval-evidence-contract.md) — snapshot, span, trạng thái và xung đột revision.
- [Hướng dẫn tái tạo retrieval](retrieval-reproduction.md#26-syncquery-native--chỉ-phần-đã-kiểm-và-được-phép) — phần native đã quan sát và cảnh báo expired hit.
- [Hợp đồng điều tra](agent-investigation-contract.md) — scope, citation và hai chiến lược context.
