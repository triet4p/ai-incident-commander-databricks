# Đồng bộ Git folder Databricks an toàn

Hướng dẫn này đồng bộ một snapshot đã được duyệt theo thứ tự **local → GitHub → Databricks Git folder**. Chỉ đồng bộ code, notebook và cấu hình không nhạy cảm; không upload fixture, data, output hay notebook rời. Chạy code nghiệp vụ và bộ kiểm từ đúng Git folder/branch/SHA; không trỏ `project_src_path` hay dependency sang checkout khác. Lệnh Git dưới đây chạy từ PowerShell tại gốc repository và chỉ thao tác source/metadata. Xem [luật thực thi và evidence](../.agents/rules/execution-evidence.md).

## Điều kiện và nguyên tắc dừng

- Có Git remote `origin` trỏ đúng repository GitHub, nhánh đích đã được duyệt (ví dụ `main`), và checkpoint/SHA chính xác đã được review. Chỉ push khi có quyền/ủy quyền tương ứng.
- Có Databricks CLI đã xác thực bằng profile đã được duyệt, và Git folder/repo ID/path đích đã được xác nhận trong workspace. Profile chỉ là tên tham chiếu credentials; không in hoặc chia sẻ secrets.
- Git folder sẽ lấy toàn bộ cây và lịch sử Git của ref được đồng bộ; `.gitignore` không lọc file đã track hoặc xóa dữ liệu khỏi lịch sử. Không đưa dữ liệu, evaluator/rubric/nhãn riêng, secrets, `.env` hay file ngoài allowlist vào commit/lịch sử.
- Không dùng `--force`, `--force-with-lease`, `dangerously_force_discard_all`, `reset`, `clean`, `stash`, hoặc xóa/tạo lại Git folder để vượt qua trạng thái không rõ. Nếu bất kỳ bước kiểm tra nào không khớp, có thay đổi local/workspace chưa bảo toàn, branch phân kỳ, hoặc không thể xác nhận snapshot/identity/path thì **dừng**; bảo toàn thay đổi và xử lý theo quy trình review, không ghi đè.

## 1. Kiểm tra local trước khi push

Đặt SHA checkpoint đã duyệt và kiểm tra rằng checkout đúng repository, nhánh, Git directory, upstream và snapshot. Dùng SHA đầy đủ, không dùng SHA rút gọn:

```powershell
$expectedSha = "<approved-full-commit-sha>"
$expectedBranch = "main"

if ((git rev-parse --show-toplevel).Trim() -ne (Get-Location).Path) { throw "Not at repository root" }
if ((git branch --show-current).Trim() -ne $expectedBranch) { throw "Unexpected branch" }
if ((git rev-parse HEAD).Trim() -ne $expectedSha) { throw "HEAD is not the approved snapshot" }
git status --porcelain=v2 --branch --untracked-files=all
git remote get-url origin
git rev-parse --abbrev-ref --symbolic-full-name '@{u}'
```

Status phải không có record thay đổi (chỉ có dòng header branch là bình thường). Xác nhận URL remote là GitHub repository dự kiến; nếu URL chứa credential, không chia sẻ output. Nếu có staged/unstaged/untracked thay đổi, dừng và review từng thay đổi; không tự stash hay bỏ chúng.

Kiểm tra lịch sử và ranh giới dữ liệu trước khi gửi. Những lệnh sau chỉ đọc:

```powershell
git ls-tree -r --name-only HEAD
git ls-files data/
git check-ignore -v data/
git log --format='commit %H%nparent %P%nsubject %s' --name-status origin/main..HEAD
```

`git ls-files data/` phải rỗng; `git check-ignore` có thể báo không có path khớp nếu thư mục chưa có dữ liệu local. Kiểm tra cây `HEAD` và mọi commit sẽ truyền qua (phần sau `origin/main`) không chứa `data/`, `.env`, evaluator/rubric/nhãn riêng, secrets hay nội dung không được duyệt. Ignore chỉ ngăn file chưa track; nó không gỡ file đã được commit trước đây. Nếu dữ liệu hoặc nội dung không rõ xuất hiện ở bất kỳ commit nào cần push, dừng và yêu cầu xử lý lịch sử theo quyết định được duyệt; không tự viết lại lịch sử.

Cập nhật tham chiếu remote và xác nhận push sẽ chỉ tiến theo fast-forward:

```powershell
git fetch origin
git ls-remote origin refs/heads/main
git merge-base origin/main HEAD
git rev-list --left-right --count origin/main...HEAD
```

`rev-list` in `behind ahead`. Chỉ tiếp tục nếu remote không đi trước local (behind `0`), candidate là hậu duệ của `origin/main` (merge-base bằng SHA hiện tại của `origin/main`), và outgoing commits đã được duyệt. Nếu remote tiến lên, có divergence, hoặc kết quả bất ngờ, dừng và tái đánh giá; không rebase/merge/force trong quy trình này. Xác nhận lại `HEAD` bằng `$expectedSha` sau fetch.

Khi commit chưa được tạo, chỉ stage các đường dẫn đã review bằng tên cụ thể (`git add <approved-paths>`); xem `git diff --cached` và `git status` trước khi tạo commit. Không dùng `git add .`/`-A`. Sau khi commit/checkpoint được duyệt, kiểm tra `HEAD` là SHA đúng và status sạch như trên. Push bình thường, không force:

```powershell
git push origin main
```

Nếu push bị từ chối, dừng; không đổi sang force-push. Xác nhận GitHub ref khớp SHA checkpoint:

```powershell
git ls-remote origin refs/heads/main
```

SHA từ lệnh này phải bằng `$expectedSha`. Chạy `git fetch origin` rồi `git rev-list --left-right --count origin/main...HEAD`; kết quả phải là `0 0` sau push.

## 2. Kiểm tra Git folder trước khi cập nhật

Xác minh lại workspace/profile, repo ID, Git URL, đường dẫn Git folder, branch và SHA hiện tại bằng Databricks CLI (điền repo ID/profile đã được cấp; không dùng ID/đường dẫn từ workspace khác):

```powershell
databricks auth profiles
databricks current-user me --output json
databricks repos get <repo-id> --profile <profile>
```

Không chia sẻ credentials; identity/workspace phải là đích được phép. Ghi nhận branch, `head_commit_id`, URL và path. Trước khi cập nhật, xác nhận Git folder sạch, đang ở branch được duyệt và `head_commit_id` là tổ tiên của SHA mới. Nếu Git CLI được bật trong Git folder, có thể kiểm tra ở notebook Serverless riêng, **không chạy notebook nằm trong Git folder**:

Lấy `head_commit_id` hiện tại từ kết quả `repos get` và kiểm tra local rằng commit đó là tổ tiên của snapshot định đẩy:

```powershell
$databricksHead = "<current-head-commit-id-from-repos-get>"
if ((git merge-base $databricksHead $expectedSha).Trim() -ne $databricksHead) {
  throw "Databricks Git folder HEAD is not an ancestor of the approved snapshot"
}
```

Nếu Git folder có branch/HEAD khác hoặc ancestry không đúng, dừng; không ép cập nhật.


```python
import json
import subprocess

repo_path = "/Workspace/Users/<user>/<repo-folder>"  # path lấy từ repos get
expected_branch = "main"
expected_parent_sha = "<current-approved-git-folder-sha>"

def git(*args):
    return subprocess.run(
        ["git", "-C", repo_path, *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()

status_lines = git("status", "--porcelain=v2", "--branch", "--untracked-files=all").splitlines()
status_records = [line for line in status_lines if not line.startswith("#")]
staged = git("diff", "--cached", "--name-only").splitlines()
unstaged = git("diff", "--name-only").splitlines()
untracked = git("ls-files", "--others", "--exclude-standard").splitlines()
branch = git("branch", "--show-current")
head = git("rev-parse", "HEAD")

result = {
    "branch": branch,
    "head": head,
    "status_record_count": len(status_records),
    "staged_count": len(staged),
    "unstaged_count": len(unstaged),
    "untracked_count": len(untracked),
}
if branch != expected_branch or head != expected_parent_sha:
    raise RuntimeError("Git folder ref differs from the approved pre-update state")
if any((status_records, staged, unstaged, untracked)):
    raise RuntimeError("Git folder is not clean; preserve changes and stop")
print(json.dumps(result, sort_keys=True))
```

Cell chỉ trả số lượng và metadata ref, không trả đường dẫn hoặc nội dung file. Nếu Git CLI không khả dụng, notebook không truy cập được đúng path, hoặc output không đầy đủ, không kết luận folder sạch; dùng cách kiểm tra trạng thái Git folder chỉ đọc được hỗ trợ hoặc dừng. Không cập nhật khi Git folder dirty/chưa xác minh.

## 3. Cập nhật từ GitHub và xác minh

Chỉ sau khi ref GitHub local và preflight Git folder sạch đều khớp kế hoạch đã duyệt, mới cập nhật Git folder hiện có về branch được duyệt bằng lệnh CLI thông thường:

```powershell
databricks repos update <repo-id> --branch main --profile <profile>
```

Không thêm tùy chọn force/discard. Nếu lệnh báo conflict, non-fast-forward hoặc local changes, dừng và bảo toàn trạng thái Git folder; không thử lại bằng tùy chọn phá hủy thay đổi.

Đọc trạng thái repo lần nữa và xác nhận branch `main`, `head_commit_id` bằng SHA đầy đủ đã duyệt, cùng Git URL/path/workspace identity:

```powershell
databricks repos get <repo-id> --profile <profile>
```

Chạy lại probe status/count của Serverless, đổi `expected_parent_sha` thành SHA đã duyệt. Mong đợi 0 status, staged, unstaged và untracked record. Kiểm tra các notebook đã duyệt được nhận dạng là notebook và mở được từ Git folder. Để xác minh nội dung chặt hơn, so sánh hash các source file đã duyệt với commit local đã duyệt bằng Workspace export chỉ đọc hoặc Serverless hash probe chỉ đọc; đối chiếu đầy đủ allowlist, gồm `requirements.txt`, không chỉ tên notebook. Không in hoặc export dữ liệu/secrets thật trong lúc xác minh.

Với notebook compute, dùng file requirements **nằm trong Git folder đã đồng bộ** tại Environment pane của notebook:

```text
-r /Workspace/Users/<user>/<repo-folder>/requirements.txt
```

Apply environment rồi chạy lại các cell trong Python process mới khởi động. File hiện khai báo `pydantic>=2.11,<3`; Spark/PySpark và `dbutils` do Databricks runtime cung cấp, không thêm chúng vào file requirements này. Xem [hướng dẫn notebook: cài dependency](notebook-pipeline.md#0-cài-dependency-trên-notebook-compute) để kiểm tra import/version.

## Kết quả T21 đã ghi nhận và trạng thái runtime

Hồ sơ nghiệm thu T21 ghi nhận rằng tại lần đồng bộ đó, local `HEAD`, GitHub `refs/heads/main` và Databricks Git folder `head_commit_id` cùng bằng commit đã duyệt `9a07b981f0345e1a10ca54b4d9c83c56dcbe487495f356ebcc3b7137e5d35134`; Git folder sạch trước/sau update. Năm notebook được nhận dạng/export và 41 hash source/dependency trong allowlist khớp nhau. Push là fast-forward thông thường và Repo update không dùng force/discard. Đây là kết quả lịch sử được tóm tắt tại đây, không khẳng định ref hiện vẫn ở cùng SHA.

T21 **không** chạy notebook nghiệp vụ hay pipeline. Đồng bộ code không chứng minh notebook đã chạy; dùng [kế hoạch replay S09](sprint-plans/sprint-9.md) để xác minh compute, sinh raw trong Databricks và chạy lại các gate. [Hồ sơ notebook T23](notebook-pipeline.md) chỉ mô tả cách đã chạy trước đây; không làm lại bước stage/upload local.
