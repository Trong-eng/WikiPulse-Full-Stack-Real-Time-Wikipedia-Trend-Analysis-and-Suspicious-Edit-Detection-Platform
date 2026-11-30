# Nền EKS cho demo WikiPulse

Stack này tạo VPC hai AZ, public/private subnet, một NAT gateway, EKS control plane,
managed node group, ECR, EBS CSI, một ingress EIP và IAM cho AWS Load Balancer Controller.
Mặc định node group dùng hai `m7i-flex.large` trong một AZ; subnet control plane vẫn
ở hai AZ theo yêu cầu EKS. Kiểm tra quota, chi phí và tài nguyên thực trước khi apply.
Đây mới là nền hạ tầng; chưa cài controller, Let's Encrypt/DNS, metrics adapter, ứng dụng
hoặc dữ liệu thật. Policy controller là bản chính thức `v2.14.1`, SHA-256
`16f232c9d9f79366fe949c4550ad517a202380058a9e48d45a4e215044a20a6a`; nâng cấp
controller cần review lại policy. Hướng dẫn ingress tại [EKS README](../../eks/README.md).
Không dùng stack EC2 REPLAY tạm để thay thế. NAT, EKS, EC2 và EBS phát sinh chi phí;
node group, NAT và volume demo không phải thiết kế HA production.

Yêu cầu Terraform >= 1.5, AWS CLI đã cấu hình account/quyền/quota; kiểm tra region,
giá và state trước khi tạo. Biến `kubernetes_version` phải là phiên bản EKS hỗ trợ
trong region tại thời điểm triển khai. `api_allowed_cidrs` là các CIDR IPv4 tin cậy
để quản trị Kubernetes, không dùng `0.0.0.0/0`. Domain public của dashboard không
phụ thuộc vào việc mở rộng quyền truy cập API server Kubernetes.

Từ repo root, kiểm tra cấu hình mà không tạo tài nguyên:

```powershell
terraform -chdir=deploy/kubernetes/terraform init -backend=false -input=false
terraform -chdir=deploy/kubernetes/terraform fmt -check -recursive
terraform -chdir=deploy/kubernetes/terraform validate
```

Khi có quyền AWS và đã chọn cấu hình, tạo saved plan riêng để kiểm tra trước apply:

```powershell
terraform -chdir=deploy/kubernetes/terraform init -input=false
terraform -chdir=deploy/kubernetes/terraform plan -input=false `
  -var='kubernetes_version=<phiên-bản-EKS>' `
  -var='api_allowed_cidrs=["<IP-quản-trị>/32"]' `
  -out=wikipulse-eks.tfplan
terraform -chdir=deploy/kubernetes/terraform show wikipulse-eks.tfplan
```

Không commit state, saved plan hoặc credentials. Backend mặc định là local; bảo quản
state an toàn và không khởi tạo stack thứ hai trên cùng tên/region mà không đối chiếu.
Không destroy hoặc xóa volume chứa dữ liệu thật trước khi có backup và xác nhận dữ liệu.
Lệnh kiểm tra trên không chứng minh AWS account/quota, Kubernetes version hay cluster
đã hoạt động; các bước apply, Kustomize, domain và cutover được ghi trong plan hạ tầng.

## Bucket lịch sử và quyền đọc

Terraform khai báo bucket riêng, bật versioning, mã hóa SSE-S3 (`AES256`), chặn
public access, tắt ACL và không cho `force_destroy`. Tên bucket lấy từ cluster,
account và region; kiểm tra plan và bucket thực trước upload. IAM role chỉ cho
service account `wikipulse/history-loader` dùng IRSA, chỉ `ListBucket` với prefix
`history/` và `GetObject`/`GetObjectVersion` bên trong prefix đó; không cấp quyền
upload hay xóa cho pod. Upload bằng principal vận hành được cấp quyền riêng.

Sau khi apply plan đã được review, lấy tên bucket và role bằng
`terraform output -raw history_bucket_name` và
`terraform output -raw history_reader_role_arn`; annotate service account của
job tải dữ liệu bằng role ARN đó. Kubernetes manifest/job, cơ chế checksum và
upload/promotion là bước tích hợp riêng; khai báo Terraform không tự tạo job,
đưa dữ liệu lên S3 hay xác thực T_x. Versioning không làm key bất biến: manifest
phải ghi S3 `VersionId` và SHA-256 cho từng file, loader chỉ tải đúng version đó
và xác minh hash trước khi dùng. Không dùng multipart ETag làm SHA-256.

`terraform test` dùng mock provider, kiểm tra phiên bản hóa, mã hóa, các tùy chọn
chặn public và phạm vi quyền đọc; mock tests cần Terraform 1.7 trở lên, không thay
thế review plan và kiểm tra IAM/S3 trên AWS thật.

## Truy cập EKS private qua SSM gateway

`gateway_to_eks_api` chỉ cho gateway security group kết nối TCP 443 tới cluster
security group; không thêm CIDR Internet vào EKS API. Terraform plan phải được
review trước apply. Gateway cần SSM Online, private endpoint EKS bật, Session
Manager plugin, và người vận hành cần quyền SSM StartSession cũng như quyền
IAM/RBAC Kubernetes tương ứng. Kết nối SSM không thay thế xác thực Kubernetes.

Sau khi rule được áp dụng, mở port-forward trong một terminal riêng; thay giá trị
endpoint và instance bằng output AWS thực tế:

```powershell
$env:AWS_PROFILE = 'trong'
$clusterName = 'wikipulse-demo'
$region = 'ap-southeast-1'
$instance = '<gateway-instance-id>'
$endpoint = (aws eks describe-cluster --name $clusterName --region $region --query cluster.endpoint --output text)
$endpointHost = ([uri]$endpoint).Host
aws ssm start-session --target $instance --region $region `
  --document-name AWS-StartPortForwardingSessionToRemoteHost `
  --parameters "host=$endpointHost,portNumber=443,localPortNumber=16443"
```

Ở terminal khác, sao chép kubeconfig cũ sang file riêng và đổi server sang
localhost, giữ hostname gốc để TLS kiểm đúng chứng chỉ. Không tắt xác thực TLS.

```powershell
$env:AWS_PROFILE = 'trong'
Copy-Item artifacts/eks-tools/wikipulse-kubeconfig artifacts/eks-tools/wikipulse-ssm-kubeconfig
$env:KUBECONFIG = (Resolve-Path artifacts/eks-tools/wikipulse-ssm-kubeconfig).Path
$cluster = kubectl config view --minify -o 'jsonpath={.clusters[0].name}'
$endpoint = kubectl config view --minify -o 'jsonpath={.clusters[0].cluster.server}'
$endpointHost = ([uri]$endpoint).Host
kubectl config set-cluster $cluster --server=https://127.0.0.1:16443 "--tls-server-name=$endpointHost"
kubectl get nodes --request-timeout=10s
```

Giới hạn quyền SSM port-forward cho người vận hành được phép; principal có thể
dùng gateway như tuyến đến các host/port gateway kết nối được. Port local chỉ
dùng trong thời gian phiên SSM đang mở; đóng phiên sau thao tác. Phương án này
chưa thay đổi quyền truy cập public hiện hữu và cần kiểm chứng thực tế sau apply.
