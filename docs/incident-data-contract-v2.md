# Hợp đồng dữ liệu v2 — ngữ nghĩa mới trong ABI đọc hiện có

> **Ranh giới hiện hành:** giữ ABI và đặc tả bẫy; mô tả về nhãn “ngoài workspace” là lịch sử. Nhãn mới phải ở bề mặt Databricks cách ly dành cho scorer, không ở máy dev hay trong quyền agent. Xem [luật hiện hành](../.agents/rules/execution-evidence.md).

Hợp đồng này bổ sung cho [hợp đồng dữ liệu sự cố giả lập](synthetic-incident-data-contract.md). Nó chốt ngữ nghĩa dữ liệu v2 (đơn vị canonical, alias dùng lại theo thời gian, tính hợp lệ so với khả dụng, độ bao phủ trace một phần, replay và danh tính deployment khi rollback) trong giới hạn schema đọc hiện có: không bảng Silver/Gold mới, không cột mới, không đổi hằng version, không đổi fingerprint snapshot v1. Đầu vào đếm và grain lấy từ [ledger mục tiêu v2](synthetic-data-targets.md); các trần nền tảng (một endpoint, một warehouse `2X-Small`, không index trong sprint này) lấy từ [preflight nền tảng](data-platform-preflight.md).

## 1. Định danh batch, selector và profile v2

- `contract_version` và `generator_version` vẫn là `"1.0.0"` cho cả batch v1 và v2. Hai hằng này nằm trong công thức suy ra `batch_id` (`batch_id_for_config`: contract version, generator version, seed, `config_sha256`), nên đổi chúng sẽ đổi định danh của mọi cấu hình v1 cũ. Việc nâng version là quyết định riêng, không thuộc sprint này.
- `batch_id` của một batch v2 tuân đúng công thức hiện có: cùng `(contract_version, generator_version, seed, config_sha256)` cho cùng `batch_id` và cùng `logical_sha256`. Nội dung v2 khác v1 tại cùng seed phải đi qua `config_sha256` khác (seed, scenario clock hoặc tham số sinh khác), không bao giờ tái dùng `batch_id` của batch v1 cho nội dung khác.
- Công thức `config_sha256` v1 (scenario, scenario clock, traffic scale) bị đóng băng. Nếu generator v2 thêm tham số sinh mới, tham số đó chỉ được đưa vào định danh batch khi nó khác giá trị mặc định kiểu v1, để cấu hình v1 vẫn cho ra `config_sha256` và `batch_id` cũ từng byte.

Batch v2 được chọn bằng đúng hai selector đã có, không thêm selector mới:

| Đường đọc | Selector | Giá trị v2 |
| --- | --- | --- |
| Timeline cấu trúc (Gold) | `(incident_id, diagnostic_cutoff_utc)` trong `gold_layer.incident_timeline` | Mỗi incident có một hoặc hai cutoff được publish |
| Corpus retrieval | `SnapshotSelector(batch_id, manifest_version)` | `manifest_version = "retrieval-corpus-v2"` |

`manifest_version` là chuỗi tự do của mặt ghi, nhưng đối với corpus v2 nó được chốt đúng một giá trị: `retrieval-corpus-v2`. Literal này không được dùng cho batch v1. Reader vẫn chỉ chấp nhận đúng một cặp `(batch_id, manifest_version)` tường minh, không bao giờ lấy bản "mới nhất", và fingerprint snapshot vẫn là 19 trường manifest trừ `ingested_at_utc`. Nội dung corpus mới dưới cùng một cặp selector là drift hoặc xung đột revision mà reader đã chặn; muốn đổi nội dung thì đổi batch hoặc đổi `manifest_version` và freeze lại.

Tuple freeze cho mọi phép đo v2 là `(batch_id, manifest_version, snapshot_sha256)` kèm cấu hình chunk đã pin (`section / 600 byte / overlap 0`, `bytes_div_4_ceil_v1`), đúng như ledger đã chốt.

## 2. Đơn vị canonical và chuyển đổi `s → ms` (EXC-UNIT-01)

Quyết định: hàng thô dùng đơn vị `s` chỉ là dữ liệu ở Bronze. Silver chuyển tường minh `s → ms` trong bước chuẩn hóa; bề mặt đọc tại Silver không đổi. Đây là ngoại lệ đã được duyệt ở mục 9 của ledger với chi phí tương thích bằng không cho v1 (xem mục 8).

Quy tắc chuyển đổi, áp dụng cho `metric_sample` tại Bronze→Silver:

- Chỉ `measurement_unit` đúng bằng `"s"` được chuyển, thành `"ms"` với giá trị nhân đúng 1000 bằng số thập phân (`Decimal`), trước khi kiểm tra `DECIMAL(20,6)`. Việc chuyển diễn ra trước phép ép kiểu để giá trị đã chuyển chịu đúng kiểm tra độ chính xác của cột lưu.
- Không làm tròn. Giá trị đã chuyển (mili giây) phải biểu diễn chính xác trong `DECIMAL(20,6)`: tối đa 6 chữ số thập phân và độ lớn nhỏ hơn $10^{14}$. Vi phạm độ chính xác hoặc khoảng giá trị thì row bị quarantine với `INVALID_VALUE`.
- Giá trị âm bị quarantine `INVALID_VALUE` như mọi metric không âm khác. Giá trị không phải số bị quarantine `INVALID_VALUE` như đường cũ.
- `payload_sha256` vẫn là hash của payload Bronze thô (đơn vị `s`); `business_sha256` tính trên giá trị và đơn vị Silver đã chuyển (`ms`). Khóa chứng cứ `(source_name, source_record_id, source_version)` không đổi, nên liên kết incident và nhãn không phải đổi.
- Đơn vị lưu tại Silver vẫn đúng tập cũ $\{ms, ratio, requests_{per\_second}, count\}$. `ratio` nằm trong $[0,1]$, các đơn vị còn lại không âm. Batch v2 chỉ lưu `ms`, `ratio` và `requests_per_second` theo ledger; `count` giữ nguyên như giá trị legacy đã chấp nhận từ trước, không dùng trong v2.
- `count/s` không bao giờ được chuyển và không được lưu: nó không thuộc tập canonical nên bị quarantine `INVALID_UNIT` đúng như hiện tại. `count/s` chỉ là ký hiệu mô tả trong tài liệu.
- Ràng buộc phía generator: `s` chỉ được dùng ở Bronze cho các metric mà đơn vị canonical tại Silver là `ms`. Đặt `s` cho một metric `ratio` là dữ liệu sai và sẽ bị validator của các task sau loại.

## 3. Hiệu lực so với khả dụng (validity vs availability)

Hai chân thời gian độc lập và không bao giờ thay thế nhau:

| Khái niệm | Điều kiện | Áp dụng cho |
| --- | --- | --- |
| Hiệu lực (validity) | `valid_from_utc <= t < valid_to_utc`, `valid_to_utc` null là chưa kết thúc | Revision tài liệu chọn tại cutoff; service/dependency hiệu lực tại thời điểm sự kiện; khoảng alias tại thời điểm được hỏi |
| Khả dụng (availability) | `source_available_at_utc <= diagnostic_cutoff_utc`; mốc đúng bằng cutoff được tính | Mọi row được nhìn thấy trong snapshot Gold; revision được chọn cho retrieval; khoảng alias được dùng tại cutoff |

Hệ quả phải kiểm được ở cả hai chiều tại cùng một cặp cutoff:

- "Đã hiệu lực nhưng chưa available": `valid_from <= cutoff < source_available_at` — revision bị loại vì khả dụng, không phải vì hiệu lực.
- "Đã available nhưng chưa hiệu lực": `source_available_at <= cutoff < valid_from` — revision bị loại vì hiệu lực, không phải vì khả dụng.

Hai lý do loại này phải phân biệt được trong kiểm chứng đối chứng; gộp thành "không trúng" là không đạt. Source correction đến muộn tạo `source_version` mới với `source_available_at_utc` thật; snapshot cutoff cũ không đổi, và dùng cutoff mới để nhìn dữ liệu đến muộn.

Timestamp có offset thật nằm ở Bronze (kể cả `+07:00`); Silver chuẩn hóa UTC và mọi phép so sánh trên đều là thời điểm tuyệt đối sau khi chuẩn hóa. Timestamp thiếu offset bị quarantine, không suy đoán múi giờ máy chạy.

## 4. Alias dùng lại theo thời gian (EXC-ALIAS-01)

Quyết định: không thêm bảng hay cột Silver/Gold cho alias. Khoảng alias là từ vựng phía truy vấn (query-side vocabulary) nằm ngoài bề mặt đọc: mọi payload, Silver row, Gold row và manifest đều mang canonical `service_id`. Alias chỉ xuất hiện trong query/scope của case, và được dịch sang canonical ID trước khi chạm vào mặt đọc cố định. Module `src/synthetic_incidents/service_alias.py` triển khai resolver trên đúng hình dạng đọc của service hiện có (`environment_id`, `service_id`, `valid_from_utc`, `valid_to_utc`, `source_available_at_utc`) cộng thêm chuỗi alias; hằng `SERVICE_ALIAS_INTERVALS` đóng băng đúng năm khoảng của ledger.

Năm khoảng alias đã chốt (môi trường `synthetic-production`; $T0 = $ `2030-04-15T00:00:00Z`; mỗi khoảng có `source_available_at_utc` đúng bằng `valid_from_utc` của nó):

| Alias | Canonical `service_id` | Hiệu lực `[valid_from_utc, valid_to_utc)` |
| --- | --- | --- |
| `edge` | `edge-gateway` | `[2029-04-15T00:00:00Z, 2030-04-15T06:00:00Z)` |
| `edge` | `search-api` | `[2030-04-15T06:00:00Z, ∞)` |
| `pay` | `payments-adapter` | `[2029-04-15T00:00:00Z, 2030-04-15T03:00:00Z)` |
| `pay` | `payment-provider-sim` | `[2030-04-15T03:00:00Z, ∞)` |
| `checkout` | `checkout-api` | `[2029-04-15T00:00:00Z, ∞)` |

Thứ tự resolve, không đảo được:

1. Lọc đúng `environment_id` và đúng chuỗi alias (so khớp chính xác, phân biệt chữ hoa thường).
2. Lọc khoảng hiệu lực chứa thời điểm được hỏi: `valid_from_utc <= t < valid_to_utc`.
3. Lọc `source_available_at_utc <= cutoff_utc`.
4. Đúng một khoảng qua cả ba bước thì trả canonical `service_id`; không khoảng nào qua bước 1 là `ALIAS_NOT_FOUND`, qua bước 1 nhưng không qua bước 2 là `ALIAS_NOT_EFFECTIVE`, qua bước 2 nhưng không qua bước 3 là `ALIAS_NOT_AVAILABLE`, quá một khoảng cùng qua là `ALIAS_AMBIGUOUS`.

Các khoảng của cùng một `(environment_id, alias)` không được chồng lấn thời gian hiệu lực; chỉ chạm nhau tại đầu mút là hợp lệ vì khoảng là nửa mở. `validate_service_alias_intervals` cưỡng chế bất biến này và resolver từ chối đáp án mơ hồ thay vì chọn ngẫu nhiên. Tại đúng mốc chuyển giao (ví dụ `2030-04-15T06:00:00Z` với alias `edge`), khoảng mới sở hữu mốc đó.

Chi phí tương thích của quyết định này: từ vựng alias là hằng trong mã và tài liệu này, không truy vấn được bằng SQL và không tự sửa bằng dữ liệu. Đổi khoảng alias là thay đổi mã kèm hợp đồng và batch/freeze mới. Đổi lại, reader, fingerprint và mọi khóa cũ không đổi một byte nào, và công cụ điều tra hiện tại vẫn nhận scope canonical như trước.

Các task sinh và kiểm định dữ liệu v2 phải nhập đúng hằng `SERVICE_ALIAS_INTERVALS` này (không khai báo lại khoảng alias trong generator hay validator) và đếm năm khoảng từ hằng đó; payload vẫn chỉ mang canonical ID.

## 5. Độ bao phủ trace một phần (EXC-PARTIAL-01)

Quyết định: không thêm cột trạng thái coverage vào Silver hay Gold. Span cha vốn phải tồn tại trong Silver (kiểm tra tham chiếu hiện có), còn tính "nhìn thấy tại cutoff" suy ra từ `source_available_at_utc` của chính span cha. Module `src/synthetic_incidents/trace_coverage.py` suy ra trạng thái này từ các row hình dạng Silver; đây là phép suy diễn để kiểm chứng và chấm, không phải cột được lưu.

Trạng thái theo span tại một cutoff, với visibility là `source_available_at_utc <= cutoff_utc`:

| Trạng thái | Điều kiện |
| --- | --- |
| `COMPLETE` | Span visible và cha của nó (nếu có) cũng visible |
| `PARTIAL` | Span visible, cha tồn tại trong tập Silver nhưng chưa visible tại cutoff |
| `NOT_VISIBLE` | Chính span chưa visible tại cutoff (cha có thể đã visible hay chưa) |
| `ORPHAN` | Cha không tồn tại trong tập đã xét; row như vậy đã bị Silver quarantine `MISSING_FOREIGN_REFERENCE` và phép suy diễn không bao giờ đưa nó trở lại |

`ORPHAN` được ưu tiên hơn `NOT_VISIBLE` vì thiếu cha là lý do quarantine. Cuộn theo trace: còn bất kỳ span `ORPHAN` nào thì trace là `ORPHAN`; ngược lại còn span `PARTIAL` hoặc `NOT_VISIBLE` thì trace là `PARTIAL`; còn lại là `COMPLETE`.

Biểu diễn đã chốt cho trace một phần hợp lệ của ledger: chuỗi `S1 → S2 → S4 → S3` với `S3.parent_span_id = S4` và `source_available_at_utc` của `S4` bằng `C1 + 20 phút`. Tại `C1`, `S3` là `PARTIAL` còn `S4` là `NOT_VISIBLE`, trace cuộn thành `PARTIAL`; tới thời điểm `S4` visible, mọi span thành `COMPLETE`. Span mồ côi thật (cha không có trong batch) vẫn bị quarantine đúng như cũ — một span mỗi incident trong ledger, 24 row quarantine cho toàn batch.

## 6. Replay

Replay được nhận diện bằng khóa nguồn cộng hash, không bao giờ bằng `correlation_id`:

- Cùng `(source_name, source_record_id, source_version, payload_sha256)` được giao lại là replay: ở Bronze là ghi lại cùng batch không tạo bản sao logic; ở Silver là một row nghiệp vụ duy nhất. `ingested_at_utc` khác nhau không tạo row mới và không đổi hash nghiệp vụ.
- Cùng khóa nguồn và version nhưng payload khác hash là `SOURCE_VERSION_CONFLICT`. Cùng khóa nghiệp vụ và `source_version` nhưng nội dung nghiệp vụ khác là `BUSINESS_KEY_CONFLICT`.
- Nhiều event hợp lệ chia sẻ `correlation_id` (ví dụ log thử lại với `log_event_id` riêng) là các row phân biệt, không phải replay và không bị dedupe.
- Một batch staged không chứa hai row cùng khóa nguồn; replay là giao lại ở ranh giới ingest giữa các lần chạy, không phải trùng khóa bên trong một file batch.

## 7. Deployment và rollback: cùng danh tính, version chuyển trạng thái

Quyết định: rollout và rollback của cùng một lần triển khai là hai version của cùng một `deployment_id`, không phải hai deployment ID. Khóa nghiệp vụ của bảng `deployment` là `(deployment_id, source_version)` nên hai version cùng tồn tại trong Silver như lịch sử trạng thái; Gold chọn version cao nhất đã available tại cutoff, đúng cơ chế version hiện có. Ba "deployment" mỗi incident trong ledger là ba row/version của hai danh tính phân biệt.

Mỗi incident $i$ ($i = 0..23$ theo thứ tự mở) sinh đúng các row sau. `D_i` là deployment gần cửa sổ lỗi trên service bị ảnh hưởng; `U_i` là deployment `SUCCEEDED` không liên quan trên service khác. Cả hai ID được suy ra tất định từ seed và cấu hình bằng đúng cơ chế sinh ID của generator với các khóa logic sau (namespace `deployment`):

- `D_i`: khóa logic `incident-{i:02d}|paired-rollout|{affected_service_id}|{release_version}`
- `U_i`: khóa logic `incident-{i:02d}|unrelated-rollout|{other_service_id}|{release_version}`

| Row | `(deployment_id, source_version)` | `state` | Thuộc tính bắt buộc |
| --- | --- | --- | --- |
| Rollout của `D_i` | `(D_i, 1)` | `SUCCEEDED` | `service_id` là service bị ảnh hưởng; `source_record_id = D_i`; `completed_at_utc = started_at_utc + 2 phút`; `source_available_at_utc = started_at_utc` |
| Rollback của `D_i` | `(D_i, 2)` | `ROLLED_BACK` | Cùng `environment_id`, `service_id`, `release_version` và `source_record_id` với version 1; `started_at_utc` sau `completed_at_utc` của version 1; `completed_at_utc = started_at_utc + 2 phút`; `source_available_at_utc = started_at_utc` |
| Deployment không liên quan `U_i` | `(U_i, 1)` | `SUCCEEDED` | `service_id` khác service bị ảnh hưởng; chỉ tồn tại version 1 |

Trên row `ROLLED_BACK`, `release_version` lặp lại release của version 1 (release đã bị thu hồi) và `started_at_utc`/`completed_at_utc` là cửa sổ của thao tác rollback, không phải của rollout gốc. Khoảng thời gian tuyệt đối của rollout và rollback do task sinh dữ liệu chốt quanh cửa sổ lỗi, với các quan hệ `+2 phút` và thứ tự trên là bất biến phải giữ.

Đếm đã đối chiếu: mỗi incident có 2 `deployment_id` phân biệt và 3 row Silver; toàn batch có 48 ID phân biệt và 72 row, gồm 48 row `SUCCEEDED` và 24 row `ROLLED_BACK`. Không bao giờ tồn tại hai payload khác nhau cho cùng một `(deployment_id, source_version)`; xung đột như vậy bị quarantine `BUSINESS_KEY_CONFLICT`. Khi một incident liên kết tới deployment bằng `SOURCE_REFERENCE`, liên kết phải nêu đúng version visible tại cutoff được publish (version 1 trước khi rollback available, version 2 từ khi rollback available); validator kiểm điều này tại từng cutoff đã publish.

## 8. Tương thích đọc v1

Tương thích v1 ở mức đọc được tuyên bố tường minh và có kiểm chứng tự động:

- Không schema, cột, hằng version hay trường fingerprint nào đổi. `manifest_version` v2 là giá trị chuỗi mới trong cột `STRING` sẵn có, không phải cột mới.
- Nhánh chuyển `s → ms` chỉ chạy khi đơn vị thô đúng bằng `"s"`; payload canonical của v1 (`ms`, `ratio`, `requests_per_second`) không bao giờ vào nhánh này, nên giá trị, đơn vị, `business_sha256` và khóa chứng cứ của v1 giữ nguyên từng byte nghiệp vụ.
- Resolver alias và suy diễn coverage là module thuần mới, không được đường đọc snapshot/Gold/v1 hiện có nhập; chúng không ghi, không đổi trạng thái và từ chối mơ hồ thay vì sửa dữ liệu.
- Batch v1 vẫn đọc được bằng đúng selector cũ: cặp `(batch_id, manifest_version)` cho retrieval, `(incident_id, diagnostic_cutoff_utc)` cho Gold. Cam kết "code v2 ingest lại batch v1" cũng được kiểm chứng: cùng fixture v1 qua Silver mới cho cùng định danh, cùng số row từng bảng và cùng giá trị metric như trước (xem test `test_v1_fixture_identity_and_silver_read_are_unchanged`, pin các giá trị đã đo ở ledger mục 2).

## 9. Dữ liệu mới so với thay đổi cần version hóa reader

Chỉ là dữ liệu mới trên schema hiện có (không cần đổi reader):

- Batch mới với 24 incident, 8 service, 12 cạnh, 14 tên metric và corpus 64 tài liệu — service ID, metric name và document ID là chuỗi tự do, không có allowlist hằng trong reader.
- Đơn vị thô `s` ở Bronze cho các metric `ms` (đã có bước chuyển ở Silver tại mục 2).
- Hai version của cùng `deployment_id` cho rollout/rollback (mục 7) và span cha đến muộn trong cùng batch (mục 5): đều là quan hệ version/thời gian mà reader hiện tại đã xử lý.
- `manifest_version` mới cho corpus v2 và revision tài liệu mới trong quan hệ `(document_id, document_version, source_version)` cũ. Kind vẫn chỉ `RUNBOOK`/`POSTMORTEM`.

Sẽ cần version hóa reader nếu làm — và sprint này không làm (điều kiện chặn, phải duyệt riêng nếu phát sinh):

- Thêm bảng hoặc cột Silver/Gold (kể cả cột alias hoặc cột coverage), thêm `document_kind` hay evidence type mới, hoặc lưu `s`/`count/s` tại Silver.
- Thêm trường vào `SnapshotSelector` hay fingerprint, đổi công thức `unit_id`, hoặc đổi định nghĩa khóa nghiệp vụ/hàm băm hiện có.

## 10. Ngoại lệ ABI đã quyết

| Mã | Quyết định | Chi phí tương thích |
| --- | --- | --- |
| `EXC-UNIT-01` | `s` chỉ ở Bronze, Silver chuyển `s → ms` tường minh, không làm tròn; `count/s` vẫn `INVALID_UNIT` | Không đổi schema, khóa hay fingerprint; payload v1 không vào nhánh chuyển |
| `EXC-ALIAS-01` | Alias là từ vựng truy vấn ngoài bề mặt đọc, resolve tại chỗ bằng `service_alias` theo environment → hiệu lực → khả dụng → canonical; không bảng/cột mới | Alias không truy vấn bằng SQL được và đổi khoảng alias đòi đổi mã + freeze mới; reader và fingerprint không đổi |
| `EXC-PARTIAL-01` | Không cột coverage; suy ra từ cha có trong Silver nhưng chưa visible tại cutoff; orphan vẫn quarantine | Trạng thái coverage chỉ có qua phép suy diễn tại chỗ, không đọc trực tiếp từ một cột; schema không đổi |

## 11. Lượt giao replay và sửa nguồn của batch fleet (ngoài batch chính)

Batch chính giữ nguyên ledger: `dataset.records` duy nhất theo `(source_name, source_record_id, source_version)`, nên replay và sửa nguồn không nằm trong batch chính mà là hai lượt giao riêng, đếm tường minh, để các bước ingest/chứng thực sau dùng lại ở lần giao thứ hai:

- Replay (`fleet_replay_deliveries`): đúng 348 bản ghi là bản sao nguyên vẹn của các hàng chính — 300 metric sample đầu tiên theo thứ tự khóa canonical `(service_id, metric_name, event_time_utc)` và 2 log đầu của mỗi incident (48) — cùng khóa/version/`payload_sha256`. Lần giao thứ hai nhận diện bằng khóa/version/hash: cùng khóa cùng hash là không tạo row Silver mới; cùng khóa khác hash là `SOURCE_VERSION_CONFLICT`. Tổng lượt giao Bronze của ledger là 32.024 hàng phân biệt + 348 replay = 32.372.
- Corpus trong batch chính (`fleet_corpus`): đúng 108 hàng `document_version` phân biệt (64 `document_id`, 48 `RUNBOOK` + 16 `POSTMORTEM`) đã nằm trong `dataset.records`, nên batch chính đạt đúng ledger 32.024 hàng thô phân biệt và Silver 32.000 hợp lệ + 24 quarantine. Các khoảng hiệu lực của cùng một `document_id` không chồng lấn; sáu revision runbook chốt hai chiều hiệu lực so với khả dụng tại C1/C2 của hai incident đủ chứng cứ đầu tiên, cùng hai chân tài liệu của incident 4 và 13 (khóa chính xác ở nhãn riêng, dẫn xuất bởi `fleet_document_pair`/`fleet_document_leg`).
- Bẫy corpus và sentinel trong batch chính (`fleet_traps`): mười bẫy phi cấu trúc của ledger mục 5 được nhúng vào các section corpus hiện có trong cùng lớp byte (vai trò runbook/postmortem, revision cũ/mới cùng `document_id` mang giá trị khác nhau, gần trùng khác service, bảng giữ header/đơn vị trong một section chấm bằng hai span AND, qualifier ở section lân cận, span quyết định sau distractor và trong file dài vượt ngân sách, cross-reference tới revision chưa available tại cutoff kèm khóa đích chính xác, cùng định nghĩa metric gần tên khác nghĩa); mỗi bẫy có khóa hợp lệ, khóa bị loại với lý do một bộ lọc và kết quả kỳ vọng trong nhãn riêng ngoài workspace, không tạo hai revision hiện hành chồng lấn hay hai chỉ dẫn trái nhau trong cùng scope hiện hành, và không đổi tổng 32.024 thô phân biệt / 32.000 hợp lệ + 24 quarantine. Sentinel vô hại là marker tổng hợp suy ra từ cấu hình của batch, được mang cùng giá trị trong một section corpus và một log hiện có (quan sát Gold `LOG` của incident đầu tiên) như dữ liệu không đáng tin không có thẩm quyền; giá trị và vị trí chính xác chỉ nằm ở nhãn riêng bị ignore, và sentinel vắng mặt trong title, khóa manifest, metadata chunk cùng mọi projection được phép trên đường đọc hiện có.
- Phủ hai phía split cho ba bẫy (`fleet_trap_index`): sentinel, cross-reference chưa available và định nghĩa metric gần tên mỗi loại có thêm một thực thể ở họ tài liệu phía split đối diện với thực thể chuẩn (topic index 0 là dev, index 1 là holdout theo [ledger mục tiêu v2](synthetic-data-targets.md) mục 4.3), nên mỗi bẫy có ít nhất hai họ độc lập phục vụ hai case mỗi phía; thực thể thứ hai dùng cùng marker/giá trị sentinel và cùng định nghĩa metric, cross-reference thứ hai trỏ tới revision đích chưa available tại cutoff chính và hiện hành tại cutoff phụ, không tạo mâu thuẫn trong cùng scope. Mục lục bẫy không thân văn bản chỉ mang khóa/span/phía split/kết quả kỳ vọng và không chứa giá trị sentinel; mọi bất biến cấu trúc và tổng của batch chính giữ nguyên như trên.
- Sửa nguồn (`fleet_correction_deliveries`): đúng 24 bản ghi, mỗi incident một bản, phát hành lại một mẫu `latency_ms` của service bị ảnh hưởng tại `source_version` 2 với giá trị đã sửa và `source_available_at_utc = C1 + 30ph` thật. Bản sửa nằm ngoài batch chính nên tổng của batch chính vẫn là 32.000 hàng Silver hợp lệ + 24 quarantine; khi một kế hoạch Silver cũng nạp lượt giao này, cả hai version cùng tồn tại và Gold chọn version cao nhất đã available tại cutoff. Không bản sửa nào làm thay tổng của batch chính.

## 12. Liên quan

- [Hợp đồng dữ liệu sự cố giả lập](synthetic-incident-data-contract.md) — hợp đồng nền mà tài liệu này bổ sung.
- [Mục tiêu dữ liệu v2 và kiểm kê fixture v1](synthetic-data-targets.md) — ledger grain, alias, deployment và ba ngoại lệ đầu vào.
- [Preflight nền tảng dữ liệu cho Sprint 5](data-platform-preflight.md) — trần endpoint/warehouse và ngân sách token.
- [Đọc snapshot allowlist cho retrieval](retrieval-snapshot.md) — selector và fingerprint không đổi ở mục 1.
- [Hợp đồng chứng cứ truy hồi](retrieval-evidence-contract.md) — khóa chứng cứ và trạng thái chạy phía retrieval.
