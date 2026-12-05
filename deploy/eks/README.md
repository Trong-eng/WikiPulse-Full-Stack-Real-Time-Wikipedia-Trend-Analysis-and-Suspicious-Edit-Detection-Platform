# EKS LIVE overlay — đang triển khai

## Vận hành demo Ohio

Demo đang dùng profile `default`, region `us-east-2` và cluster
`wikipulse-demo`. Dashboard công khai qua [HTTPS](https://wikipulse.recruitai.io.vn/)
và lấy dữ liệu LIVE của cả viwiki và enwiki. Kho lịch sử bắt đầu từ
26/08/2026 09:28:16 UTC. Gap cũ giữ T_x ở đầu khoảng, còn Kafka và worker bù
tiếp tục xử lý dữ liệu sau Gap. Khi T_x chạm Gap, worker gọi RecentChanges từ
đúng T_x. Kết quả nghiệm thu tại [plan Pha 5](../../docs/plans/thanh-eks-pha5-van-hanh.md#kết-quả).

### Kiểm tra nhanh

Dùng kubeconfig Ohio và tunnel SSM đã mở. Kiểm cửa sổ LIVE, mốc T_x và
Full/Data/Gap trên cả hai wiki.

```powershell
aws sts get-caller-identity --profile default --region us-east-2 --query Account --output text
$k = @('--kubeconfig', 'artifacts/eks-ohio/kubeconfig', '--context', 'wikipulse-ohio', '-n', 'wikipulse')
kubectl @k get nodes
kubectl @k get deploy dashboard api enwiki-continuity enwiki-continuity-workers viwiki-continuity-workers spark collector
kubectl @k get svc dashboard api private-publication-serving enwiki-continuity
kubectl @k logs deployment/viwiki-continuity-workers -c repair --since=10m
kubectl @k logs deployment/enwiki-continuity-workers -c repair --since=10m
curl.exe -fsS https://wikipulse.recruitai.io.vn/_stcore/health
```

Gateway chuyển TCP tới hai node trên 32080/32443. Từ phiên SSM trên
gateway, kiểm `systemctl is-active haproxy` và thử HTTPS từng IP backend với
`curl --connect-to wikipulse.recruitai.io.vn:443:<node-ip>:32443 https://wikipulse.recruitai.io.vn/_stcore/health`.
Dùng URL HTTPS khi review. Nếu node đổi IP, đối chiếu backend HAProxy với
`kubectl get nodes -o wide` rồi xin duyệt thay đổi Terraform trước khi apply.

### Triển khai, quay lui và phục hồi

- Khi collector báo `observations_unavailable`, kiểm tra filesystem tại
  `/var/lib/wikipulse/collector`. Ohio dùng PVC `collector-live-ledger` 5 GiB.
  Nếu PVC đang `FileSystemResizePending` và collector lỗi, khởi động lại riêng
  deployment collector để mount lại, rồi kiểm ACK và các cửa sổ Phút của hai wiki.
  Xem [plan khôi phục](../../docs/plans/thanh-eks-khoi-phuc-live-ledger.md).

- `scripts/dev.ps1 -Component dashboard -Profile default -Region us-east-2 -Cluster wikipulse-demo -DryRun`
  cho biết tên deployment theo component. Với dashboard, script đang chọn
  `dashboard-private-v1-rootless`, còn Ohio đang phục vụ bằng `dashboard`.
  Giữ rollout dashboard Ohio thủ công cho đến khi script hỗ trợ tên này.
  `-Component api` chọn `api`. API continuity và publication có đường triển khai
  riêng. Collector và Spark chỉ hỗ trợ `-BuildOnly`. Worker continuity cũng
  có đường triển khai riêng.
- Trước khi rollout, lưu image digest và cấu hình đang chạy của đúng deployment.
  Khi có lỗi, xác nhận revision hiện tại rồi đưa deployment về digest và cấu hình
  đã lưu. Kiểm `kubectl rollout status`, HTTPS và dữ liệu hai wiki. Nếu lỗi liên
  quan canonical, kiểm T_x, Gap và checkpoint cùng một snapshot trước khi quyết
  định khôi phục. Giữ PostgreSQL LIVE để đối chiếu.
- Sao lưu mỗi schema wiki bằng `pg_dump -Fc --schema` từ snapshot chỉ đọc.
  Dùng `pg_restore --exit-on-error --no-owner --no-privileges` vào PostgreSQL
  thử tách biệt. So state, T_x, biên Gap, ba offset Kafka và số revision với
  tổng đếm theo phút cho cùng một khoảng mẫu. Kiểm quyền riêng khi chuẩn bị
  khôi phục vào một môi trường phục vụ.
- Phần bên dưới ghi lại cấu hình overlay và script của demo ban đầu. Khi
  vận hành Ohio, dùng workload và hướng dẫn ở mục này.

## Triển khai dashboard thủ công

Từ repo trên Windows, sau khi cài Docker Desktop, AWS CLI, kubectl, Session
Manager plugin và `.venv`, dùng profile AWS được phép truy cập EKS:

```powershell
powershell -ExecutionPolicy Bypass -File scripts/dev.ps1 -Component dashboard -DryRun
powershell -ExecutionPolicy Bypass -File scripts/dev.ps1 -Component dashboard
powershell -ExecutionPolicy Bypass -File scripts/dev.ps1 -Component api -DryRun
powershell -ExecutionPolicy Bypass -File scripts/dev.ps1 -Component api
powershell -ExecutionPolicy Bypass -File scripts/dev.ps1 -Component collector -BuildOnly
powershell -ExecutionPolicy Bypass -File scripts/dev.ps1 -Component spark -BuildOnly
```

Script mặc định dùng profile `trong`, region `ap-southeast-1` và cluster
`wikipulse-demo` (có thể chọn bằng `-Profile`, `-Region`, `-Cluster`); vẫn kiểm tra
account và gateway demo. Script tạo tunnel SSM, chạy test dashboard, build context
gồm dashboard/shared, push ECR, cập nhật deployment theo digest có kiểm tra cạnh tranh,
chờ rollout và kiểm tra `/_stcore/health`. Image cũ được in ra để khôi phục khi cần.
Script hỗ trợ triển khai dashboard và API LIVE; với collector và Spark, `-BuildOnly`
chạy kiểm thử phù hợp, build và push image lên ECR, không thay workload. Script chưa
triển khai worker continuity hoặc cập nhật T_x. Với API, script kiểm `/health` và `/api/v1/activity`
cho hai wiki từ pod; nếu deployment dùng tag, nó chỉ triển khai khi digest của
ECR khớp với các pod đang Ready và dùng digest đó làm phương án rollback.
Thay API LIVE không cập nhật deployment publication riêng.
`-DryRun` chỉ mô tả các bước, không xác minh quyền hoặc kết nối AWS.
`-Canary` nhắm deployment kiểm thử đã có (`dashboard-local-20261201-canary` hoặc
`api-local-canary`),
phải đang chạy một replica và không được Service nào chọn; cần dừng canary sau thử.
Khi rollout/health lỗi sau đổi image, script thử khôi phục digest cũ với điều kiện
image hiện tại vẫn là image nó vừa triển khai; kiểm tra lại health sau khi khôi phục.
Nếu đã có người khác thay đổi deployment hoặc rollback lỗi, cần kiểm tra thủ công.
Không dùng CI/CD.

Tài khoản AWS hiện từ chối tạo Load Balancer. Demo dùng gateway EC2 một AZ
với HAProxy chuyển TCP 80/443 từ EIP sang NodePort Traefik 32080/32443;
gateway tạo bằng Terraform trong `gateway.tf`. Có thêm chi phí EC2 và đĩa. IP
backend được lấy khi lập Terraform plan: nếu node thay IP, cần lập plan/review
và apply lại; thay user-data sẽ thay gateway và gián đoạn truy cập. Gateway
không mở SSH; dùng SSM kiểm tra cloud-init và `systemctl is-active haproxy`.
Issuer và certificate được lưu trên Kubernetes; gateway không giữ khóa TLS.

Demo LIVE cô lập đang chạy với Kafka/Cassandra mới, một collector và một Spark;
không dùng dữ liệu lịch sử hoặc continuity PostgreSQL từ máy cũ. Manifest thực
đã render với tag ECR riêng được lưu tạm tại `artifacts/eks-tools/runtime-manifests.yaml`;
source overlay cố ý giữ collector/Spark `replicas: 0`. Apply lại overlay gốc sẽ
đưa hai deployment này về 0 và không tự gắn image ECR. Kafka/Cassandra dùng hai
PVC 50 GiB, Spark dùng PVC 100 GiB; `Retain` không tự xóa volume sau khi xóa PVC.

Overlay này bổ sung cấu hình LIVE và skeleton Kafka KRaft đơn, Cassandra đơn,
PostgreSQL đơn, Spark một driver và EBS gp3 vào Kubernetes skeleton hiện có.
`kubectl kustomize deploy/eks` chỉ render YAML; chưa kiểm chứng pod trên cluster.
Những thành phần đơn và một NAT gateway chỉ dùng demo, không phải HA production.

**Chưa dùng overlay này để cutover:** ingress/HTTPS mới có cấu hình, chưa nghiệm thu;
chưa có metric adapter,
HPA hoặc worker/committer continuity PostgreSQL. API đã có adapter PostgreSQL thử
nghiệm nhưng chưa được nghiệm thu hoặc kết nối trong overlay; publication/page index
lịch sử cũng chưa được mount. Trạng thái đầy đủ xem
[plan hạ tầng](../../docs/plans/trong-eks-continuity.md). Mọi service trong
overlay hiện là ClusterIP/headless; chưa có domain public. ECR image digest, IAM và
cert/domain phải được cấu hình trước khi chạy thực. Collector và Spark mặc định
`replicas: 0`: chỉ bật sau khi init-topics và init Cassandra hoàn thành, đã kiểm tra
topic có ba partition và retention bảy ngày. Kafka tắt tự tạo topic; job từ chối topic
có cấu hình cũ không khớp, không tự thay cấu hình hoặc xóa dữ liệu.

API startup probe cho phép 25 phút (300 lần × 5 giây) vì lần nạp publication 12 tháng
trên máy hiện tại từng mất khoảng 12 phút. Đây là giới hạn khởi động, không phải cam kết
hiệu năng; API được cấp tối đa 2 GiB vì quá trình nạp trên máy hiện tại đã dùng trên
1 GiB. Cần đo lại thời gian và memory trên EKS sau khi mount dữ liệu lịch sử.
API blue-green lịch sử riêng ở `history/api.json` dùng startup probe 90 phút,
CPU request/limit 500m/1500m, RAM 1536Mi/3Gi; liveness chỉ được bật sau khi
startup probe thành công. Đây là ngưỡng khởi đầu, không chứng minh đủ CPU/RAM hoặc
không OOM; kiểm tra sức chứa node, thời gian, OOMKilled và độ trễ LIVE khi triển khai.
Nếu vượt ngưỡng phải điều tra và điều chỉnh có kiểm chứng, không chuyển traffic chỉ
vì TCP/`/health` sẵn sàng. Init rehash chạy trước startup probe.

Điều kiện khi hoàn thiện rollout: EBS CSI đã sẵn sàng; cấp `wikipulse-runtime` secret
key `user-hash-salt` và `wikipulse-postgres` keys `username`, `password` bằng cơ chế
quản lý secret, không ghi credentials vào repo. Cấu hình image các Deployment thành
ECR digest đã build. Chạy `init-topics` và job init Cassandra theo đúng namespace trước
khi nghiệm thu LIVE. Topic mới có retention bảy ngày; lệnh `--if-not-exists` không sửa
retention của topic đã tồn tại, cần đối chiếu cấu hình topic thực tế.

PVC Kafka, Cassandra, PostgreSQL, Spark dùng gp3 mã hóa và reclaim `Retain`. Mặc định
50/50/100/100 GiB là cấu hình khởi đầu, phải đo kích thước dữ liệu, ước tính tăng trưởng
và điều chỉnh trước khi cấp. Spark dùng `file:///data` và `Recreate`, có một driver;
không chạy thêm driver dùng cùng checkpoint. PostgreSQL đang là đơn node, chưa có
backup/cutover hay API adapter được nghiệm thu. EBS trong một AZ không phải storage
chia sẻ an toàn để nhiều node cùng mở SQLite WAL.

```powershell
kubectl kustomize deploy/eks
terraform -chdir=deploy/kubernetes/terraform validate
```

Không apply LIVE hoặc chuyển data chỉ dựa vào render. Cần review producer/consumer,
storage, ownership, tính sẵn sàng của dependencies và kế hoạch phục hồi trước khi chạy.

## History staging và API song song

### Cấu hình publication đang phục vụ

`deploy/eks/history/publication` lưu bản cấu hình tương ứng với publication và
dashboard đang phục vụ, gồm Deployment, Service và code của ConfigMap proxy. Đây là bản
khôi phục **opt-in** với `replicas: 0`; lệnh render sau chỉ đọc cấu hình:

```powershell
kubectl kustomize deploy/eks/history/publication
```

Không apply trực tiếp lên deployment đang phục vụ: replicas bằng 0 sẽ dừng cả hai
dịch vụ. Cấu hình hiện ghim version, hash và thư mục loader trên PVC của phiên cũ;
không mặc định các đường dẫn này tồn tại sau khi dựng mới. Cần khôi phục hoặc
tải lại đúng version theo hướng dẫn history staging bên dưới, xác minh SHA,
receipt, node và quyền mount trước khi chọn thư mục. Khi thư mục loader thay đổi,
cập nhật `HISTORY_ENWIKI_SOURCE_DIR` và `HISTORY_VIWIKI_SOURCE_DIR` trong init
container của `serving.json`; version và SHA lấy từ ConfigMap selection. Tạo
ConfigMap code mới và Deployment
canary riêng, kiểm tra hai wiki và rollback trước khi chuyển traffic. ConfigMap
hiện hành là immutable; không sửa nó tại chỗ. Cấu hình này không phục vụ T_x LIVE.
Image API dùng cho init phải chứa phiên bản `history_eks_publication_copy` mới:
nó đọc và kiểm hash nguồn lại sau khi copy để phát hiện nguồn bị ghi lại. Bước
này tăng lượng đọc đĩa và không thay yêu cầu bảo đảm không có writer khác sửa
thư mục nguồn khi phục hồi.

Sau đợt chuyển ngày 2026-12-01, Service `private-publication-serving` chọn
deployment `private-publication-serving-v2`; deployment cũ cùng tên Service vẫn
chạy một replica để rollback nhanh. Không scale deployment cũ xuống trước khi có
phương án khôi phục đã kiểm chứng. Khi rollback selector, kiểm UID và
resourceVersion của Service và dùng JSON Patch có `test` selector hiện tại trước
khi thay sang `app=private-publication-serving`; xác nhận endpoints và hai wiki.
Deployment thực tế dùng ConfigMap `publication-recovery-v2-code`; bản khôi phục
trong repo tạo ConfigMap `private-publication-proxy-code-v2` với code tương đương
(khác thứ tự import). Hai tên này không tự thay thế nhau trên cluster.

Để dựng lại với các loader mới, lấy pod UID của từng Job **Complete** và giữ
đúng ConfigMap selection đã dùng tải. Cập nhật `SOURCE_DIR` thành tên
`<wiki>-<PUBLICATION_VERSION>-<POD_UID>` cho từng wiki; cập nhật các tham chiếu
ConfigMap `history-transfer-enwiki-v5`/`history-transfer-viwiki-v4` trong
`serving.json` nếu tên selection mới khác, đồng thời đồng bộ version trong
`HISTORY_PUBLICATIONS`. Cả init và API phải dùng image digest đã được kiểm thử,
không dùng digest cũ trong file làm bằng chứng có bản sửa mới. Render manifest,
tạo canary với tên và selector riêng; không chọn canary vào service công khai
trước khi đối chiếu API hai wiki và xác nhận đường rollback. Các tên và UID
trong file chỉ là mẫu của phiên đã nghiệm thu, không tự suy ra từ tên Job.
Các manifest và receipt pin của hai phiên đang dùng được lưu tại
`deploy/eks/history/publication/selection/<wiki>/`; chúng chỉ chứa hash, kích
thước và S3 VersionId, không chứa dữ liệu revision. Dùng các file này cùng
`bucket`, `prefix`, `version` và `manifest_sha256` trong receipt để tạo ConfigMap
selection theo bước 2 bên dưới. Không tự coi receipt là bằng chứng nguồn đầy đủ;
trước khi dùng phiên khác phải cung cấp manifest/receipt và hash tin cậy tương ứng.

`deploy/eks/history` là bộ manifest riêng, **không apply toàn bộ một lượt**:
job cần IAM và selection đáng tin cậy trước; API mới không được đưa vào service
`api` cũ cho đến khi kiểm tra nghiệp vụ hoàn tất. Render bằng
`kubectl kustomize deploy/eks/history`; bộ này chưa tự upload dữ liệu hoặc
chứng minh coverage/T_x. Hai PVC 40 GiB dùng gp3 `Retain`, tạo thêm chi phí và
đều `ReadWriteOnce`; EBS một AZ chỉ gắn vào một node tại một thời điểm. Cần
kiểm tra đủ dung lượng node và PVC để loader/API staging chạy song song với LIVE.

1. Chọn đúng **một** node trong AZ của EBS, còn đủ CPU/RAM, gắn nhãn
   `wikipulse.io/history-node=true` và kiểm tra chỉ có đúng một node mang nhãn
   này. Cả hai loader và API đều có nodeSelector đó; chưa có nhãn thì pod chờ,
   không được bỏ selector để khắc phục. Khi thay node, dừng API/loader, chờ EBS
   detach, chuyển nhãn sang đúng một node mới cùng AZ rồi kiểm tra attach.
   Apply `history/storage.json`; annotate service account `history-loader` với
   `eks.amazonaws.com/role-arn` từ Terraform output `history_reader_role_arn`.
   Role chỉ đọc `history/`. Build loader từ repo root bằng
   `docker build -f deploy/eks/history/Dockerfile -t wikipulse-history-loader:local .`,
   đẩy lên ECR rồi chọn image theo digest. Image chỉ có hai helper và boto3.
2. Tạo ConfigMap `history-transfer-enwiki` và `history-transfer-viwiki` mỗi cái
   gồm `PUBLICATION_VERSION`, `HISTORY_BUCKET`, `HISTORY_PREFIX`,
   `MANIFEST_SHA256`, `manifest.json`, `receipt.json`. Digest và version phải
   đến từ selection được kiểm chứng độc lập; receipt chứa S3 VersionId từng file.
   Không suy trusted digest bằng cách tin manifest vừa tải từ S3.
3. Apply **tuần tự từng Job** trong `history/loaders.json` sau khi thay placeholder
   image bằng digest đã build: đợi viwiki Complete và pod kết thúc rồi mới tạo
   enwiki; nếu lỗi, dừng bước sau để điều tra. Có thể tách hai item JSON khi
   apply, không apply trực tiếp cả `List` cùng lúc. Mỗi pod ghi vào thư mục mới
   `/history/<wiki>-<PUBLICATION_VERSION>-<POD_UID>`, tải sáu object bằng
   VersionId và SHA-256. Job có `backoffLimit=0`; nếu thất bại, giữ thư mục dở,
   tạo Job tên mới/pod mới với UID mới sau khi lưu log; không xóa thư mục dở
   hay snapshot đã chọn. Xác minh cả hai job
   hoàn thành và ghi lại pod UID của từng lần tải thành công.
4. Tạo ConfigMap `history-api-selection` với `ENWIKI_VERSION`, `VIWIKI_VERSION`,
   `ENWIKI_POD_UID`, `VIWIKI_POD_UID`, `ENWIKI_MANIFEST_SHA256`,
   `VIWIKI_MANIFEST_SHA256`, cùng hai JSON `HISTORY_PUBLICATIONS`,
   `HISTORY_PAGE_INDEXES`. Mỗi wiki phải trỏ
   đúng thư mục đã kiểm: publication ở `<directory>/publication`, index ở
   `<directory>/page-index.sqlite`, canonical ở `<directory>/canonical.sqlite`.
   Publication entry gồm `directory`, `version_id`, `dataset_kind=observed`.
   Không cấu hình `HISTORY_CONTINUITY_DATABASES` hoặc
   `HISTORY_CONTINUITY_POSTGRES_DSN` trong cả `wikipulse-config` lẫn selection:
   endpoint continuity v1 giữ 503. Để chọn thử snapshot v2, cấu hình thêm
   `HISTORY_FROZEN_SNAPSHOTS` và `HISTORY_FROZEN_SNAPSHOTS_SHA256` theo contract;
   selection và digest phải được bảo vệ độc lập, receipt của từng wiki phải
   khớp SHA và kích thước canonical đã transfer. Chỉ chọn wiki có receipt hợp lệ,
   không fence/conflict. Chưa bật runtime hay chuyển traffic nếu chưa đáp ứng
   các gate bất biến storage, latency và review trong contract.
5. Apply `history/api.json` sau khi thay **cả hai** placeholder image của init
   container và API bằng cùng digest API mới có `deploy.eks.history.check_selection`.
   API mới mount history read-only, scratch riêng và chỉ có service `api-history`;
   deployment giữ một replica và chạy Uvicorn `--workers 1`; giới hạn request
   frozen hiện là semaphore trong từng process, không được tăng workers/replicas
   khi chưa có cơ chế giới hạn dùng chung và review.
   Service LIVE `api` không đổi. Init mount manifest tin cậy read-only, kiểm marker,
   selection và SHA-256 của cả sáu file mỗi wiki lại ngay trước startup. Loader
   bắt buộc dùng pod UID mới và từ chối thư mục đã tồn tại; dừng mọi loader đã
   hoàn thành trước khi promote, không cấp writer khác vào PVC đang phục vụ. Các
   kiểm tra này chỉ chứng nhận byte; `/health` chỉ kiểm Cassandra. Trước khi chuyển traffic,
   kiểm publication, page index, canonical/continuity theo cả hai wiki qua API,
   giữ 503 khi fence tồn tại, đối chiếu kết quả local và lưu đường rollback.

Không apply trực tiếp placeholder image hay chuyển service dựa trên pod Ready;
kết thúc/dọn loader đang ghi trước khi đối chiếu, và kiểm checksum/version lại
nếu có thành phần khác có quyền ghi PVC. API snapshot chỉ trình bày T_x cố định.

## Ingress NLB, Elastic IP và Let's Encrypt (phương án gốc)

Các lệnh NLB bên dưới chỉ dùng khi AWS cho phép tạo Load Balancer; môi trường
demo hiện tại dùng gateway như mô tả ở đầu tài liệu. Traefik gateway được cài:

```powershell
& $helm upgrade --install traefik traefik/traefik --version 42.4.3 -n ingress `
  --set 'service.spec.type=NodePort' --set 'service.spec.externalTrafficPolicy=Cluster' `
  --set 'ports.web.nodePort=32080' --set 'ports.websecure.nodePort=32443' `
  --set 'deployment.replicas=2' --set 'ingressClass.enabled=true' --set 'ingressClass.name=traefik' --wait
```

Domain demo là `wikipulse.recruitai.io.vn`; DNS do nhà cung cấp ngoài AWS quản lý.
EKS control plane cần subnet ở hai AZ, nhưng workload và NLB của demo dùng một AZ.
NLB dùng EIP đầu tiên trong `ingress_eip_addresses`; người quản lý DNS cấu hình
**một bản ghi A** cho subdomain trỏ đến EIP đó; lấy giá trị từ Terraform output.
Phải đối chiếu Terraform output nếu tài nguyên được tạo lại. EIP này khác EIP NAT.
Traefik có hai pod nhưng cùng một AZ; đây không phải thiết kế HA. Chỉ dashboard 8501
được public; service API và database vẫn là ClusterIP. Streamlit WebSocket đi qua
Traefik; cần kiểm thử HTTP upgrade thực tế trước nghiệm thu.

Controller được chọn là Traefik chart `42.4.3`, thay vì Kubernetes ingress-nginx đã
ngừng bảo trì tháng 3/2026. AWS Load Balancer Controller chart `1.14.1` dùng app
`v2.14.1` và policy IAM cùng tag được lưu trong Terraform. cert-manager được ghim
`v1.21.3`. Cài Helm, cấu hình kubectl vào đúng cluster và chỉ tiếp tục sau khi kiểm
tra AWS account/region, Terraform outputs và security group. Các lệnh sau **chưa
được chạy trên cluster**:

```powershell
$helm = (Resolve-Path 'artifacts/eks-tools/windows-amd64/helm.exe').Path
$helmState = Join-Path (Get-Location).Path 'artifacts/eks-tools/helm-cache'
$env:HELM_CONFIG_HOME = Join-Path $helmState 'config'
$env:HELM_CACHE_HOME = Join-Path $helmState 'cache'
$env:HELM_DATA_HOME = Join-Path $helmState 'data'
& $helm version --short
$cluster = terraform -chdir=deploy/kubernetes/terraform output -raw cluster_name
$region = terraform -chdir=deploy/kubernetes/terraform output -raw region
$vpc = terraform -chdir=deploy/kubernetes/terraform output -raw vpc_id
$role = terraform -chdir=deploy/kubernetes/terraform output -raw lb_controller_role_arn
$subnets = terraform -chdir=deploy/kubernetes/terraform output -json ingress_public_subnet_ids | ConvertFrom-Json
$eips = terraform -chdir=deploy/kubernetes/terraform output -json ingress_eip_allocation_ids | ConvertFrom-Json
terraform -chdir=deploy/kubernetes/terraform output -json ingress_eip_addresses
# Dừng tại đây để người quản lý DNS tạo một bản ghi A trỏ tới EIP đầu tiên và kiểm tra DNS.
aws eks update-kubeconfig --profile trong --region $region --name $cluster
kubectl apply -f deploy/kubernetes/namespace.yaml
kubectl -n kube-system create serviceaccount aws-load-balancer-controller --dry-run=client -o yaml | kubectl apply -f -
kubectl -n kube-system annotate serviceaccount aws-load-balancer-controller "eks.amazonaws.com/role-arn=$role" --overwrite
& $helm repo add eks https://aws.github.io/eks-charts
& $helm repo add traefik https://traefik.github.io/charts
& $helm repo update
& $helm upgrade --install aws-load-balancer-controller eks/aws-load-balancer-controller --version 1.14.1 -n kube-system --set "clusterName=$cluster" --set "region=$region" --set "vpcId=$vpc" --set serviceAccount.create=false --set serviceAccount.name=aws-load-balancer-controller --wait
$values = Join-Path $env:TEMP 'wikipulse-traefik-values.json'
.\.venv\Scripts\python.exe deploy/eks/render-ingress-values.py --subnet $subnets[0] --eip $eips[0] | Set-Content -LiteralPath $values -Encoding utf8
if ($LASTEXITCODE -ne 0) { throw 'Cannot render ingress values' }
& $helm upgrade --install traefik traefik/traefik --version 42.4.3 -n ingress --create-namespace -f $values --wait
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.21.3/cert-manager.yaml
kubectl -n cert-manager rollout status deployment/cert-manager --timeout=300s
kubectl -n cert-manager rollout status deployment/cert-manager-webhook --timeout=300s
kubectl -n cert-manager rollout status deployment/cert-manager-cainjector --timeout=300s
kubectl apply -f deploy/eks/ingress.yaml
kubectl -n wikipulse wait --for=condition=Ready certificate/wikipulse-dashboard-tls --timeout=600s
```

Helm chuẩn bị cục bộ tại `artifacts/eks-tools/windows-amd64/helm.exe` là bản
3.21.4 cho Windows amd64, tải từ `get.helm.sh`. SHA-256 của archive đã đối chiếu
với [release chính thức](https://github.com/helm/helm/releases/tag/v3.21.4):
`268a7b98b313403055e4f31807aeaac529c90e1188acd7857ae3e960b0f67cce`.
Binary và Helm cache nằm trong `artifacts/`, không commit và không sửa PATH hệ thống;
khi chạy từ máy khác cần cài lại hoặc đổi `$helm` sang đường dẫn binary tương ứng.

NLB cần cổng **80** công khai cho ACME HTTP-01 và **443** cho HTTPS; solver sẽ
không thành công tới khi bản ghi A đã trỏ đúng và DNS lan truyền. Cấu hình
không được có A cũ, AAAA sai hoặc DNS proxy thay đổi đường đi của HTTP-01. Một AZ
không cung cấp HA. Cấu hình
không ghi email giả vào ACME; có thể bổ sung email liên hệ thật vào Issuer nếu có.
Không public endpoint HTTP thông thường: ingress dashboard chỉ lắng nghe websecure;
đường HTTP dùng cho challenge. Xác minh chứng chỉ, EIP, Dashboard và WebSocket
qua mạng ngoài. Ví dụ: `curl.exe -I https://wikipulse.recruitai.io.vn/` và kiểm tra
handshake `/_stcore/stream` nhận HTTP 101; health 200 không chứng minh WebSocket hoạt động.
