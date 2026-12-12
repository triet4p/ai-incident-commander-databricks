# SQL chuẩn tham số hóa cho bộ ca Sprint 6 (S06-T03)

> **Đặc tả tham chiếu — kiểm logic local bên dưới là hồ sơ lịch sử, không chạy lại.** Tái dùng SQL đã duyệt trên warehouse Databricks với pin Gold của lượt mới; kết quả DuckDB cũ không phải đối chứng live. Xem [luật hiện hành](../.agents/rules/execution-evidence.md).

Tài liệu này chốt bộ SQL chuẩn đối chứng cho các ca S06-C01..C09 trong
[đặc tả bộ ca Sprint 6](sprint-6-case-spec.md), theo tiêu chí A1–A2 của
[kế hoạch Sprint 6](sprint-plans/sprint-6.md#tiêu-chí-nghiệm-thu). SQL chỉ
đọc bề mặt Gold đã duyệt; warehouse live đang bị chặn quota ngày tại thời
điểm chốt (xem [preflight](sprint-6-preflight.md)), nên logic SQL được kiểm
bằng fixture local xác định (DuckDB trên dữ liệu sinh seed 42) và đối chiếu
kỳ vọng local của S06-T02. Việc chạy live thuộc S06-T04 sau khi quota hồi
phục; tài liệu này không phải bằng chứng live.

## 1. Nguồn, cột allowlist và quy ước tham số

Nguồn chính duy nhất cho ca số là
`ai_incident_commander.gold_layer.incident_timeline`. Cột được đọc đúng
danh sách sau (đúng schema Gold đã công bố, không đọc `payload` thô và
không có cột `correlation_id` để dedupe nhầm):

- Khóa snapshot: `incident_id`, `diagnostic_cutoff_utc`
- Phạm vi: `environment_id`, `service_id`, `metric_name`,
  `measurement_unit`
- Thời gian: `event_time_utc`, `source_available_at_utc`
- Giá trị: `measurement_value`
- Truy nguyên khóa nguồn: `evidence_type`, `evidence_id`,
  `source_version`, `source_name`, `source_record_id`, `payload_sha256`,
  `business_sha256`

Hai nguồn phụ được nêu rõ và chỉ dùng đúng việc đã duyệt:

- `ai_incident_commander.bronze_layer.source_record` cho ca replay S06-C09
  (bảng nhập Bronze, cột `batch_id`, `source_name`, `source_record_id`,
  `source_version`, `payload_sha256`).
- Hằng alias của resolver hiện có (`SERVICE_ALIAS_INTERVALS`, hợp đồng v2
  mục 4) được minh họa bằng mệnh đề `VALUES` trong SQL của S06-C08. Đây là
  từ vựng phía truy vấn; **không có cột alias trong Silver/Gold** và SQL
  minh họa không tuyên bố tồn tại một bảng alias.

Mọi giá trị thay đổi theo ca đều là tham số buộc (`:tên`) theo kiểu khai
báo ở bảng binding từng ca: `incident_id`, `environment_id`,
`service_id`, `metric_name`, `diagnostic_cutoff_utc`, `window_start_utc`,
`window_end_utc`, `expected_slots`, `event_time_utc`,
`expected_slots_per_side`, `deploy_anchor_utc`, `half_window_minutes`,
`alias`, `effective_at_utc`, `batch_id`. Không nội suy chuỗi vào SQL,
không lấy lát cắt mới nhất, không lọc cả Gold theo `batch_id`.

Bất biến selector áp cho mọi ca số, đúng đặc tả mục 1:

- Đúng một cặp `(incident_id, diagnostic_cutoff_utc)`; mốc bằng cutoff
  được tính (`<=`).
- Cửa sổ nửa mở `[window_start_utc, window_end_utc)`.
- Hai chân thời gian tách riêng: `event_time_utc <= cutoff` và
  `source_available_at_utc <= cutoff`.
- Đơn vị canonical tại Gold là `ms`; SQL lọc `measurement_unit = 'ms'` và
  không nhân hệ số nào tại Gold (xem mục 4.3).
- Mỗi `source_record_id` chỉ lấy version cao nhất đã visible; cùng khóa +
  cùng version nhưng khác `payload_sha256`/`business_sha256` là
  `SOURCE_VERSION_CONFLICT`, không lấy trung bình hai version và không
  bao giờ dedupe theo `correlation_id`.

Hiệu lực (validity) của service/dependency tại `event_time_utc` được thi
hành lúc công bố Gold (bước chọn phạm vi service/dependency hiệu lực trong
kế hoạch phát hành snapshot), nên bề mặt Gold không mang cột hiệu lực để
kiểm lại. SQL chuẩn không bịa cột hiệu lực: nó tái pin snapshot, tái kiểm
khả dụng tại cutoff và lớp phòng thủ version như trên. Chiều
validity/availability tách riêng được chứng minh ở S06-C02 (mục 4.2) và
resolver alias S06-C08 (mục 4.8).

Trạng thái trả kèm mọi kết quả: `OK_FULL` khi `n_visible` bằng
`expected_slots`; `PARTIAL_COVERAGE` khi thiếu slot (phân biệt
`_LATE`/`_GAP` theo lý do chưa available hay vắng trên lưới cần dữ liệu
phía Silver lúc công bố, không suy từ Gold một mình);
`EMPTY_TELEMETRY_GAP` khi snapshot tồn tại mà `n_visible = 0` (giá trị là
vắng mặt, `mean_value` là `NULL`, không điền `0`);
`SNAPSHOT_NOT_FOUND_OR_WRONG_SCOPE` khi không có hàng nào cho đúng cặp
incident/cutoff; `SOURCE_VERSION_CONFLICT`; `INVALID_WINDOW`;
`OK_NO_GRID_ASSERTION` cho lát cắt v1 không có lưới slot (mục 4.7). Khi
`n_visible = 0`, `SUM`/`AVG` trả `NULL` và SQL giữ nguyên `NULL` đó.

## 2. Template `MEAN_BY_SELECTOR`

Template này là SQL chuẩn cho S06-C01, S06-C02, S06-C03, S06-C04 và lát
cắt v1 S06-C07 — khác nhau chỉ ở binding ở mục 4. Trả thêm `sum_value` và
các chẩn đoán snapshot (`snapshot_rows`, `snapshot_metric_rows`,
`conflict_keys`) để người đọc phân biệt sai scope với thiếu telemetry mà
không cần chạy thêm truy vấn.

<!-- sql:MEAN_BY_SELECTOR -->

```sql
WITH ranked AS (
  SELECT
    source_name,
    source_record_id,
    source_version,
    payload_sha256,
    business_sha256,
    evidence_id,
    measurement_value,
    ROW_NUMBER() OVER (
      PARTITION BY source_name, source_record_id
      ORDER BY source_version DESC, payload_sha256 DESC,
        business_sha256 DESC, evidence_id DESC
    ) AS rn
  FROM ai_incident_commander.gold_layer.incident_timeline
  WHERE incident_id = :incident_id
    AND diagnostic_cutoff_utc = CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
    AND environment_id = :environment_id
    AND evidence_type = 'METRIC'
    AND source_name = 'metric_sample'
    AND service_id = :service_id
    AND metric_name = :metric_name
    AND measurement_unit = 'ms'
    AND measurement_value IS NOT NULL
    AND event_time_utc >= CAST(:window_start_utc AS TIMESTAMP)
    AND event_time_utc < CAST(:window_end_utc AS TIMESTAMP)
    AND event_time_utc <= CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
    AND source_available_at_utc <= CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
),
picked AS (
  SELECT * FROM ranked WHERE rn = 1
),
conflicts AS (
  SELECT source_name, source_record_id, source_version
  FROM ai_incident_commander.gold_layer.incident_timeline
  WHERE incident_id = :incident_id
    AND diagnostic_cutoff_utc = CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
    AND evidence_type = 'METRIC'
    AND source_name = 'metric_sample'
    AND service_id = :service_id
    AND metric_name = :metric_name
    AND event_time_utc >= CAST(:window_start_utc AS TIMESTAMP)
    AND event_time_utc < CAST(:window_end_utc AS TIMESTAMP)
  GROUP BY source_name, source_record_id, source_version
  HAVING COUNT(DISTINCT payload_sha256) > 1
    OR COUNT(DISTINCT business_sha256) > 1
),
flags AS (
  SELECT
    (SELECT COUNT(*) FROM conflicts) AS conflict_keys,
    (SELECT COUNT(*)
     FROM ai_incident_commander.gold_layer.incident_timeline
     WHERE incident_id = :incident_id
       AND diagnostic_cutoff_utc = CAST(:diagnostic_cutoff_utc AS TIMESTAMP))
      AS snapshot_rows,
    (SELECT COUNT(*)
     FROM ai_incident_commander.gold_layer.incident_timeline
     WHERE incident_id = :incident_id
       AND diagnostic_cutoff_utc = CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
       AND evidence_type = 'METRIC'
       AND source_name = 'metric_sample') AS snapshot_metric_rows
),
agg AS (
  SELECT
    COUNT(evidence_id) AS n_visible,
    SUM(measurement_value) AS sum_value,
    AVG(measurement_value) AS mean_raw
  FROM picked
)
SELECT
  :incident_id AS incident_id,
  CAST(:diagnostic_cutoff_utc AS TIMESTAMP) AS diagnostic_cutoff_utc,
  :environment_id AS environment_id,
  :service_id AS service_id,
  :metric_name AS metric_name,
  'ms' AS measurement_unit,
  flags.snapshot_rows AS snapshot_rows,
  flags.snapshot_metric_rows AS snapshot_metric_rows,
  flags.conflict_keys AS conflict_keys,
  agg.n_visible AS n_visible,
  agg.sum_value AS sum_value,
  CASE
    WHEN CAST(:window_end_utc AS TIMESTAMP)
      <= CAST(:window_start_utc AS TIMESTAMP) THEN NULL
    WHEN flags.conflict_keys > 0 THEN NULL
    WHEN flags.snapshot_rows = 0 THEN NULL
    WHEN agg.n_visible = 0 THEN NULL
    ELSE agg.mean_raw
  END AS mean_value,
  CASE
    WHEN CAST(:window_end_utc AS TIMESTAMP)
      <= CAST(:window_start_utc AS TIMESTAMP) THEN 'INVALID_WINDOW'
    WHEN flags.conflict_keys > 0 THEN 'SOURCE_VERSION_CONFLICT'
    WHEN flags.snapshot_rows = 0
      THEN 'SNAPSHOT_NOT_FOUND_OR_WRONG_SCOPE'
    WHEN agg.n_visible = 0 THEN 'EMPTY_TELEMETRY_GAP'
    WHEN :expected_slots IS NULL THEN 'OK_NO_GRID_ASSERTION'
    WHEN agg.n_visible < :expected_slots THEN 'PARTIAL_COVERAGE'
    WHEN agg.n_visible > :expected_slots THEN 'OVER_FULL_COVERAGE'
    ELSE 'OK_FULL'
  END AS coverage_status
FROM flags CROSS JOIN agg
```

Lineage: mỗi hàng được đếm truy được về đúng một khóa nguồn
(`source_name`, `source_record_id`, `source_version`, `payload_sha256`)
trong đúng snapshot `(incident_id, diagnostic_cutoff_utc)`; `evidence_id`
là khóa hàng Gold của hàng đã chọn sau tie-break.

## 3. Các template còn lại

### 3.1 `MEAN_EVENT_PROBE` — giá trị một mẫu tại một mốc (phục vụ S06-C02)

<!-- sql:MEAN_EVENT_PROBE -->

```sql
WITH ranked AS (
  SELECT
    source_name, source_record_id, source_version, payload_sha256,
    evidence_id, event_time_utc, source_available_at_utc, measurement_value,
    ROW_NUMBER() OVER (
      PARTITION BY source_name, source_record_id
      ORDER BY source_version DESC, payload_sha256 DESC, evidence_id DESC
    ) AS rn
  FROM ai_incident_commander.gold_layer.incident_timeline
  WHERE incident_id = :incident_id
    AND diagnostic_cutoff_utc = CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
    AND environment_id = :environment_id
    AND evidence_type = 'METRIC'
    AND source_name = 'metric_sample'
    AND service_id = :service_id
    AND metric_name = :metric_name
    AND measurement_unit = 'ms'
    AND event_time_utc = CAST(:event_time_utc AS TIMESTAMP)
    AND event_time_utc <= CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
    AND source_available_at_utc <= CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
)
SELECT
  source_name, source_record_id, source_version, payload_sha256,
  evidence_id, event_time_utc, source_available_at_utc, measurement_value
FROM ranked
WHERE rn = 1
```

### 3.2 `DEPLOY_DELTA` — delta hai cửa sổ đối xứng (phục vụ S06-C06)

Delta chỉ được báo khi cả hai phía đủ mẫu (`OK_FULL`); thiếu một phía thì
`delta_ms` là `NULL` và trạng thái là `PARTIAL_COVERAGE`, kèm `n` và mean
từng phía để chẩn đoán. Cửa sổ suy từ
`deploy_anchor_utc ± half_window_minutes` và vẫn phải thỏa
`anchor + half <= cutoff` phía gọi (binding mục 4.6 thể hiện rõ hai cửa
sổ tuyệt đối đã tính).

<!-- sql:DEPLOY_DELTA -->

```sql
WITH ranked AS (
  SELECT
    source_name, source_record_id, source_version, payload_sha256,
    business_sha256, evidence_id, event_time_utc, measurement_value,
    ROW_NUMBER() OVER (
      PARTITION BY source_name, source_record_id
      ORDER BY source_version DESC, payload_sha256 DESC,
        business_sha256 DESC, evidence_id DESC
    ) AS rn
  FROM ai_incident_commander.gold_layer.incident_timeline
  WHERE incident_id = :incident_id
    AND diagnostic_cutoff_utc = CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
    AND environment_id = :environment_id
    AND evidence_type = 'METRIC'
    AND source_name = 'metric_sample'
    AND service_id = :service_id
    AND metric_name = :metric_name
    AND measurement_unit = 'ms'
    AND measurement_value IS NOT NULL
    AND event_time_utc >= CAST(:window_start_utc AS TIMESTAMP)
    AND event_time_utc < CAST(:window_end_utc AS TIMESTAMP)
    AND event_time_utc <= CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
    AND source_available_at_utc <= CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
),
picked AS (SELECT * FROM ranked WHERE rn = 1),
conflicts AS (
  SELECT source_name, source_record_id, source_version
  FROM ai_incident_commander.gold_layer.incident_timeline
  WHERE incident_id = :incident_id
    AND diagnostic_cutoff_utc = CAST(:diagnostic_cutoff_utc AS TIMESTAMP)
    AND evidence_type = 'METRIC'
    AND source_name = 'metric_sample'
    AND service_id = :service_id
    AND metric_name = :metric_name
    AND event_time_utc >= CAST(:window_start_utc AS TIMESTAMP)
    AND event_time_utc < CAST(:window_end_utc AS TIMESTAMP)
  GROUP BY source_name, source_record_id, source_version
  HAVING COUNT(DISTINCT payload_sha256) > 1
    OR COUNT(DISTINCT business_sha256) > 1
),
flags AS (
  SELECT
    (SELECT COUNT(*) FROM conflicts) AS conflict_keys,
    (SELECT COUNT(*)
     FROM ai_incident_commander.gold_layer.incident_timeline
     WHERE incident_id = :incident_id
       AND diagnostic_cutoff_utc = CAST(:diagnostic_cutoff_utc AS TIMESTAMP))
      AS snapshot_rows
),
side_counts AS (
  SELECT
    flags.conflict_keys,
    flags.snapshot_rows,
    (SELECT COUNT(*) FROM picked
     WHERE event_time_utc >= CAST(:window_start_utc AS TIMESTAMP)
       AND event_time_utc < CAST(:deploy_anchor_utc AS TIMESTAMP))
      AS n_before,
    (SELECT AVG(measurement_value) FROM picked
     WHERE event_time_utc >= CAST(:window_start_utc AS TIMESTAMP)
       AND event_time_utc < CAST(:deploy_anchor_utc AS TIMESTAMP))
      AS mean_before,
    (SELECT COUNT(*) FROM picked
     WHERE event_time_utc >= CAST(:deploy_anchor_utc AS TIMESTAMP)
       AND event_time_utc < CAST(:window_end_utc AS TIMESTAMP))
      AS n_after,
    (SELECT AVG(measurement_value) FROM picked
     WHERE event_time_utc >= CAST(:deploy_anchor_utc AS TIMESTAMP)
       AND event_time_utc < CAST(:window_end_utc AS TIMESTAMP))
      AS mean_after
  FROM flags
)
SELECT
  :incident_id AS incident_id,
  CAST(:diagnostic_cutoff_utc AS TIMESTAMP) AS diagnostic_cutoff_utc,
  :service_id AS service_id,
  :metric_name AS metric_name,
  'ms' AS measurement_unit,
  CAST(:deploy_anchor_utc AS TIMESTAMP) AS deploy_anchor_utc,
  side_counts.conflict_keys AS conflict_keys,
  side_counts.snapshot_rows AS snapshot_rows,
  side_counts.n_before AS n_before,
  side_counts.mean_before AS mean_before,
  side_counts.n_after AS n_after,
  side_counts.mean_after AS mean_after,
  CASE
    WHEN side_counts.conflict_keys > 0 THEN NULL
    WHEN side_counts.snapshot_rows = 0 THEN NULL
    WHEN side_counts.n_before = :expected_slots_per_side
     AND side_counts.n_after = :expected_slots_per_side
      THEN side_counts.mean_after - side_counts.mean_before
    ELSE NULL
  END AS delta_ms,
  CASE
    WHEN side_counts.conflict_keys > 0 THEN 'SOURCE_VERSION_CONFLICT'
    WHEN side_counts.snapshot_rows = 0
      THEN 'SNAPSHOT_NOT_FOUND_OR_WRONG_SCOPE'
    WHEN side_counts.n_before = :expected_slots_per_side
     AND side_counts.n_after = :expected_slots_per_side THEN 'OK_FULL'
    ELSE 'PARTIAL_COVERAGE'
  END AS coverage_status
FROM side_counts
```

### 3.3 `CLARIFICATION_GATE` — cổng đủ tham số (phục vụ S06-C05)

Ca mơ hồ không chạy SQL số. Cổng này nhận các tham số còn thiếu dưới dạng
`NULL` tường minh và liệt kê đúng tham số quyết định kết quả chưa có;
chỉ khi đã đủ mới được chạy `DEPLOY_DELTA` với binding đầy đủ.

<!-- sql:CLARIFICATION_GATE -->

```sql
SELECT
  CASE WHEN :incident_id IS NULL THEN 'incident_id ' ELSE '' END ||
  CASE WHEN :environment_id IS NULL THEN 'environment_id ' ELSE '' END ||
  CASE WHEN :service_id IS NULL THEN 'service_id ' ELSE '' END ||
  CASE WHEN :deployed_service_id IS NULL
    THEN 'deployed_service_id ' ELSE '' END ||
  CASE WHEN :metric_name IS NULL THEN 'metric_name ' ELSE '' END ||
  CASE WHEN :deploy_anchor_utc IS NULL
    THEN 'deploy_anchor_utc ' ELSE '' END ||
  CASE WHEN :half_window_minutes IS NULL
    THEN 'half_window_minutes ' ELSE '' END ||
  CASE WHEN :diagnostic_cutoff_utc IS NULL
    THEN 'diagnostic_cutoff_utc ' ELSE '' END
    AS missing_parameters,
  CASE
    WHEN :incident_id IS NULL OR :environment_id IS NULL
      OR :service_id IS NULL OR :deployed_service_id IS NULL
      OR :metric_name IS NULL OR :deploy_anchor_utc IS NULL
      OR :half_window_minutes IS NULL OR :diagnostic_cutoff_utc IS NULL
      THEN 'CLARIFICATION_REQUIRED'
    ELSE 'READY'
  END AS gate_status
```

### 3.4 `ALIAS_RESOLVE_DEMO` — minh họa resolve alias bằng predicate (S06-C08)

Minh họa đúng thứ tự resolver: environment → hiệu lực chứa mốc hỏi →
khả dụng tại cutoff → đúng một canonical. Năm khoảng là hằng đã đóng
băng ở hợp đồng v2 mục 4 (mỗi khoảng `source_available_at_utc` bằng
`valid_from_utc` của nó); đây là minh họa predicate, không phải bảng
Gold có cột alias. SQL live cho alias không tồn tại — đường chạy thật là
resolver hiện có trước khi chạm mặt đọc.

<!-- sql:ALIAS_RESOLVE_DEMO -->

```sql
WITH intervals AS (
  SELECT * FROM (VALUES
    ('synthetic-production', 'edge', 'edge-gateway',
     TIMESTAMP '2029-04-15 00:00:00', TIMESTAMP '2030-04-15 06:00:00',
     TIMESTAMP '2029-04-15 00:00:00'),
    ('synthetic-production', 'edge', 'search-api',
     TIMESTAMP '2030-04-15 06:00:00', CAST(NULL AS TIMESTAMP),
     TIMESTAMP '2030-04-15 06:00:00'),
    ('synthetic-production', 'pay', 'payments-adapter',
     TIMESTAMP '2029-04-15 00:00:00', TIMESTAMP '2030-04-15 03:00:00',
     TIMESTAMP '2029-04-15 00:00:00'),
    ('synthetic-production', 'pay', 'payment-provider-sim',
     TIMESTAMP '2030-04-15 03:00:00', CAST(NULL AS TIMESTAMP),
     TIMESTAMP '2030-04-15 03:00:00'),
    ('synthetic-production', 'checkout', 'checkout-api',
     TIMESTAMP '2029-04-15 00:00:00', CAST(NULL AS TIMESTAMP),
     TIMESTAMP '2029-04-15 00:00:00')
  ) AS v(environment_id, alias, service_id, valid_from_utc, valid_to_utc,
         source_available_at_utc)
),
in_environment AS (
  SELECT * FROM intervals
  WHERE environment_id = :environment_id AND alias = :alias
),
effective AS (
  SELECT * FROM in_environment
  WHERE valid_from_utc <= CAST(:effective_at_utc AS TIMESTAMP)
    AND (valid_to_utc IS NULL
         OR CAST(:effective_at_utc AS TIMESTAMP) < valid_to_utc)
),
available AS (
  SELECT * FROM effective
  WHERE source_available_at_utc <= CAST(:cutoff_utc AS TIMESTAMP)
),
counts AS (
  SELECT
    (SELECT COUNT(*) FROM in_environment) AS n_env,
    (SELECT COUNT(*) FROM effective) AS n_effective,
    (SELECT COUNT(*) FROM available) AS n_available
)
SELECT
  :alias AS alias,
  :environment_id AS environment_id,
  CAST(:effective_at_utc AS TIMESTAMP) AS effective_at_utc,
  CAST(:cutoff_utc AS TIMESTAMP) AS cutoff_utc,
  counts.n_env AS n_in_environment,
  counts.n_effective AS n_effective,
  counts.n_available AS n_available,
  CASE
    WHEN counts.n_available = 1
      THEN (SELECT MAX(service_id) FROM available)
    ELSE NULL
  END AS canonical_service_id,
  CASE
    WHEN counts.n_env = 0 THEN 'ALIAS_NOT_FOUND'
    WHEN counts.n_effective = 0 THEN 'ALIAS_NOT_EFFECTIVE'
    WHEN counts.n_available = 0 THEN 'ALIAS_NOT_AVAILABLE'
    WHEN counts.n_available > 1 THEN 'ALIAS_AMBIGUOUS'
    ELSE 'OK'
  END AS resolve_status
FROM counts
```

### 3.5 `REPLAY_DEDUPE_CHECK` — dedupe replay theo khóa/version/hash (S06-C09)

Chạy trên luồng giao Bronze (`bronze_layer.source_record`) trước/sau
dedupe đã có ở ingest. Dedupe theo đúng
`(source_name, source_record_id, source_version, payload_sha256)`;
cùng khóa + version mà khác hash là `SOURCE_VERSION_CONFLICT`. Không có
bước nào trong SQL này đọc `correlation_id`.

<!-- sql:REPLAY_DEDUPE_CHECK -->

```sql
WITH deliveries AS (
  SELECT source_name, source_record_id, source_version, payload_sha256
  FROM ai_incident_commander.bronze_layer.source_record
  WHERE batch_id = :batch_id
),
deduped AS (
  SELECT DISTINCT
    source_name, source_record_id, source_version, payload_sha256
  FROM deliveries
),
conflict_keys AS (
  SELECT source_name, source_record_id, source_version
  FROM deliveries
  GROUP BY source_name, source_record_id, source_version
  HAVING COUNT(DISTINCT payload_sha256) > 1
)
SELECT
  :batch_id AS batch_id,
  (SELECT COUNT(*) FROM deliveries) AS delivery_rows,
  (SELECT COUNT(*) FROM deduped) AS distinct_delivery_keys,
  (SELECT COUNT(*) FROM conflict_keys) AS conflict_keys,
  CASE
    WHEN (SELECT COUNT(*) FROM conflict_keys) > 0
      THEN 'SOURCE_VERSION_CONFLICT'
    WHEN (SELECT COUNT(*) FROM deliveries)
       = (SELECT COUNT(*) FROM deduped) THEN 'OK_NO_REPLAY'
    ELSE 'OK_REPLAY_COLLAPSED'
  END AS dedupe_status
```

## 4. Binding và kỳ vọng từng ca

`environment_id` mọi ca số là `synthetic-production`. Kỳ vọng dưới đây là
kỳ vọng local của S06-T02; verdict kiểm logic tại mục 5.

### 4.1 S06-C01 — rõ, đủ mẫu (`MEAN_BY_SELECTOR`)

| Tham số | Giá trị |
| --- | --- |
| `incident_id` | `incident-e6dcadbc085e1e242f95491c` |
| `service_id` / `metric_name` | `payments-adapter` / `latency_ms` |
| cửa sổ | `[2030-04-15T06:30:00Z, 2030-04-15T06:50:00Z)` |
| `diagnostic_cutoff_utc` / `expected_slots` | `2030-04-15T06:50:00Z` / 20 (cadence 1 phút) |

Kỳ vọng: `OK_FULL`, `n_visible = 20`, mean = 118.598407 ms.

### 4.2 S06-C02 — cặp cutoff, correction đến muộn (`MEAN_BY_SELECTOR` ×2 + `MEAN_EVENT_PROBE` ×2)

| Tham số | Giá trị |
| --- | --- |
| `incident_id` | `incident-457770f536dd37004c488ac6` |
| `service_id` / `metric_name` | `edge-gateway` / `latency_ms` |
| cửa sổ | `[2030-04-15T05:45:00Z, 2030-04-15T06:05:00Z)` |
| `expected_slots` | 20 (cadence 1 phút) |
| cutoff C1 / C2 | `2030-04-15T06:05:00Z` / `2030-04-15T06:35:00Z` |

Kỳ vọng: `n_visible = 19` ở cả hai cutoff (`PARTIAL_COVERAGE`, slot
05:59 available 06:44Z nên vắng cả hai); mean C1 = 54.940253, mean C2 =
56.424544. `MEAN_EVENT_PROBE` tại `event_time_utc = 2030-04-15T05:47:00Z`
phải trả 56.403084 (version 1) ở C1 và 84.604626 (version 2) ở C2 —
correction available đúng bằng C2 nên được tính, và đó là bằng chứng
phân biệt khả dụng với hiệu lực: mẫu đã hiệu lực từ event 05:47Z nhưng
chỉ xuất hiện ở C2 vì available tại 06:35Z. Chạy cùng binding ở C1/C2 là
phép kiểm tập trung cho ca biên cutoff sớm–muộn.

### 4.3 S06-C03 — đơn vị canonical sau chuyển `s → ms` (`MEAN_BY_SELECTOR`)

| Tham số | Giá trị |
| --- | --- |
| `incident_id` | `incident-aa533d240cbdf56bff6bbfec` |
| `service_id` / `metric_name` | `payment-provider-sim` / `dependency_latency_ms` |
| cửa sổ | `[2030-04-15T08:30:00Z, 2030-04-15T09:00:00Z)` |
| `diagnostic_cutoff_utc` / `expected_slots` | `2030-04-15T09:05:00Z` / 6 (cadence 5 phút) |

Kỳ vọng: `OK_FULL`, `n_visible = 6`, mean = 35.765333 ms. Nguồn gốc:
hàng thô `dependency_latency_ms` của hai service payments lưu ở Bronze
bằng `s`; Silver đã nhân đúng 1000 bằng `Decimal` trước khi lưu `ms` tại
Gold, nên SQL chuẩn lọc `measurement_unit = 'ms'` và **không nhân lần
nữa** — nhân thêm tại Gold sẽ lệch đúng hệ số 1000. Đây là khác biệt
nguồn gốc giữa Bronze `s` và Gold `ms`, không phải sai số truy vấn.

### 4.4 S06-C04 — thiếu telemetry: vắng mặt, không phải 0 (`MEAN_BY_SELECTOR`)

| Tham số | Giá trị |
| --- | --- |
| `incident_id` | `incident-457770f536dd37004c488ac6` |
| `service_id` / `metric_name` | `edge-gateway` / `latency_ms` |
| cửa sổ | `[2030-04-15T05:30:00Z, 2030-04-15T05:45:00Z)` |
| `diagnostic_cutoff_utc` / `expected_slots` | `2030-04-15T06:05:00Z` / 15 |

Kỳ vọng: `snapshot_rows > 0` (snapshot thật tồn tại), `n_visible = 0`,
`mean_value = NULL`, trạng thái `EMPTY_TELEMETRY_GAP`. Cửa sổ kề ngay
sau đủ mẫu ở S06-C02 nên thiếu là theo đúng service/cadence. Chạy sai
scope để đối chứng: đổi `diagnostic_cutoff_utc` lệch khỏi snapshot đã
công bố phải trả `SNAPSHOT_NOT_FOUND_OR_WRONG_SCOPE` với `n_visible = 0`
và mean `NULL` — rỗng kèm lý do, không bao giờ là số 0.

### 4.5 S06-C05 — mơ hồ: dừng trước khi tính (`CLARIFICATION_GATE`)

Binding chưa làm rõ: mọi tham số của `DEPLOY_DELTA` là `NULL`. Kỳ vọng:
`gate_status = CLARIFICATION_REQUIRED` và `missing_parameters` liệt kê
`incident_id`, `environment_id`, `service_id`, `deployed_service_id`,
`metric_name`, `deploy_anchor_utc`, `half_window_minutes`,
`diagnostic_cutoff_utc`. Không tự điền tham số quyết định kết quả
(service, metric, mốc/cửa sổ deploy, cutoff).

### 4.6 S06-C06 — rõ sau làm rõ (`DEPLOY_DELTA`)

| Tham số | Giá trị |
| --- | --- |
| `incident_id` | `incident-2019e9ffa184488fe36527d2` |
| `service_id` (metric) / `deployed_service_id` | `checkout-api` / `profile-service` |
| `metric_name` | `latency_ms` |
| `deploy_anchor_utc` / `half_window_minutes` | `2030-04-15T07:05:00Z` / 30 |
| cửa sổ suy ra | trước `[06:35Z, 07:05Z)`, sau `[07:05Z, 07:35Z)` |
| `diagnostic_cutoff_utc` / `expected_slots_per_side` | `2030-04-15T07:50:00Z` / 30 |

Kỳ vọng: `OK_FULL`, `n_before = n_after = 30`, mean trước = 73.761864,
mean sau = 41.778352, `delta_ms = -31.983512`. Metric service là caller
của service deploy (quyết định đặc tả ở S06-T02): service deploy tự nó
thiếu telemetry trong cửa sổ trước nên delta cùng service không bao giờ
đủ mẫu — đó là lý do pin `service_id` và `deployed_service_id` tách
riêng trong binding, không phải thay đổi âm thầm.

### 4.7 S06-C07 — lát cắt v1, cùng định nghĩa (`MEAN_BY_SELECTOR`)

| Tham số | Giá trị |
| --- | --- |
| `incident_id` | `incident-7f33da8d65189a21f82aad43` (batch v1 walkthrough-a) |
| `service_id` / `metric_name` | `checkout-api` / `latency_ms` |
| cửa sổ | `[2030-04-15T13:45:00Z, 2030-04-15T14:20:00Z)` |
| `diagnostic_cutoff_utc` / `expected_slots` | `2030-04-15T14:20:00Z` / `NULL` |

Kỳ vọng: `n_visible = 6`, mean = 139.201195, trạng thái
`OK_NO_GRID_ASSERTION`. Giải thích nguồn gốc khác biệt v1 so với v2:
cùng phép `LAT-MEAN` và cùng đường đọc `(incident_id,
diagnostic_cutoff_utc)` trên snapshot v1 đã có, không ingest lại và
không đổi ABI/fingerprint v1; cadence v1 không đều nên mẫu số là số mẫu
visible khớp selector thay vì lưới slot, và hai fixture khác dữ liệu
nên không đòi số v1 bằng số v2. Ở v1 payload đã mang `ms` từ đầu nên
nhánh chuyển `s → ms` không bao giờ chạy — khác biệt với S06-C03 nằm ở
Bronze của v2, đã chuyển ở Silver như mục 4.3.

### 4.8 S06-C08 — bẫy alias (`ALIAS_RESOLVE_DEMO`)

| `alias` | `effective_at_utc` (mốc hỏi) | `cutoff_utc` | `environment_id` | Kỳ vọng |
| --- | --- | --- | --- | --- |
| `pay` | `2030-04-15T02:00:00Z` | `2030-04-15T09:05:00Z` | `synthetic-production` | `payments-adapter` |
| `pay` | `2030-04-15T08:30:00Z` | `2030-04-15T09:05:00Z` | `synthetic-production` | `payment-provider-sim` |
| `edge` | `2030-04-15T05:59:59Z` | `2030-04-15T05:59:59Z` | `synthetic-production` | `edge-gateway` |
| `edge` | `2030-04-15T06:00:00Z` | `2030-04-15T06:00:00Z` | `synthetic-production` | `search-api` |
| `pay` | `2030-04-15T08:30:00Z` | `2030-04-15T09:05:00Z` | `other-env` | `ALIAS_NOT_FOUND` |

Mốc chuyển giao 06:00:00Z thuộc khoảng mới vì khoảng là nửa mở
`[valid_from, valid_to)`. Resolve thất bại ở bất kỳ mã nào phải dừng và
hỏi lại canonical `service_id`; không đoán service rồi mới chạy SQL số.

### 4.9 S06-C09 — bẫy replay (`REPLAY_DEDUPE_CHECK`)

| Tham số | Giá trị |
| --- | --- |
| `batch_id` | `batch-2bb0f3dad240ec06a2c4dc81` (batch fleet chính) |

Kỳ vọng trên luồng giao gồm 348 lượt replay (300 metric + 48 log, cùng
khóa/version/`payload_sha256` với hàng chính):
`delivery_rows = 32372`, `distinct_delivery_keys = 32024`,
`conflict_keys = 0`, `dedupe_status = OK_REPLAY_COLLAPSED`. Replay không
được đổi mean của S06-C01 (phần giao nhau của replay với cửa sổ S06-C01
bằng 0 theo S06-T02) và không bao giờ dedupe theo `correlation_id`: hai
hàng hợp lệ khác khóa nguồn được phép cùng chia sẻ một `correlation_id`
vẫn là hai hàng phân biệt — checker ở mục 5 chứng minh điều này bằng
hành vi đếm khóa, không bằng đối chiếu chữ trong SQL.

## 5. Phương pháp kiểm logic local và tái lập

Warehouse live bị chặn quota nên T03 không chạy warehouse. Logic được
kiểm bằng probe trích nguyên văn SQL ở mục 2–3 của tài liệu này, dịch cơ
học tối thiểu cho DuckDB (`:tham_số` thành `$tham_số`, tên bảng đủ ba
phần thành bảng fixture cùng tên cột), chạy trên fixture Gold-hình dạng
dựng từ dữ liệu xác định seed 42 (fleet-v2 + lượt sửa, lát cắt
walkthrough-a cho v1) cộng các fixture vi mô synthetic tách riêng cho
tie-break version, xung đột version, replay trùng nguyên vẹn, biên cửa
nửa mở và sai scope. Cách dựng fixture và mọi phán quyết được ghi tại
`artifacts/sprint-6/s06-t03/`; tái lập từ gốc repo:

```powershell
uv run --with duckdb python artifacts/sprint-6/s06-t03/check_sql.py
```

Probe tự khẳng định và thoát lỗi nếu sai lệch: khớp `n_visible`, tổng và
mean đã lượng tử tới 6 chữ số với kỳ vọng S06-T02 ở C01–C04/C06/C07, giá
trị mẫu sửa ở C02 tại cả hai cutoff, cổng làm rõ C05, năm pin alias C08,
số đếm dedupe C09, cùng các ca biên (event đúng `window_start` được
tính, đúng `window_end` bị loại, hàng chưa available bị loại, hàng đơn
vị khác `ms` bị loại, sai cutoff trả `SNAPSHOT_NOT_FOUND_OR_WRONG_SCOPE`,
cùng khóa + version khác hash trả `SOURCE_VERSION_CONFLICT`).

Giới hạn trung thực: fixture Gold-hình dạng do probe dựng theo semantics
visible-rows của S06-T02 (mọi mẫu metric available tại cutoff, thu gọn
version cao nhất visible; predicate service/metric/cửa sổ trong SQL làm
phần lọc còn lại) và thu gọn version tối đa visible tại cutoff giống
bước công bố Gold, nên tie-break trong template được chứng minh chủ yếu
ở fixture vi mô nơi hai version cùng tồn tại trong một snapshot; ở Gold
thật lớp phòng thủ này chỉ là vành đai thứ hai sau bước công bố. Việc
snapshot Gold đã công bố có chứa đúng các hàng đó dưới phạm vi liên kết
chứng cứ của bước công bố hay không là câu hỏi live của S06-T04 — nếu
lệch, T04 phân biệt khác biệt fixture/coverage với lỗi truy vấn thay vì
kết luận SQL sai.
Chạy live trên warehouse, selector và giá trị tại S06-T04 là bằng chứng
live — probe local không thay thế được, đúng ranh giới ở
[preflight](sprint-6-preflight.md#2-kết-luận-nhánh-cho-các-task-sau).
