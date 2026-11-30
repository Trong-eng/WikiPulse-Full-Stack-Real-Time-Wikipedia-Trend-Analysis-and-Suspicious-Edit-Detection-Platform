# Demo fallback when this AWS account cannot create an NLB. Backends are the
# current managed node IPs; refresh and apply again after node replacement.
data "aws_ssm_parameter" "gateway_ami" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

data "aws_instances" "gateway_nodes" {
  instance_state_names = ["running"]
  instance_tags = {
    "eks:nodegroup-name" = aws_eks_node_group.demo.node_group_name
  }
}

resource "aws_security_group" "gateway" {
  name   = "${var.cluster_name}-gateway"
  vpc_id = aws_vpc.main.id
  ingress {
    from_port   = 80
    to_port     = 80
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
  ingress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  tags = local.tags
}

resource "aws_security_group_rule" "gateway_to_nodes" {
  for_each                 = toset(["32080", "32443"])
  type                     = "ingress"
  from_port                = tonumber(each.value)
  to_port                  = tonumber(each.value)
  protocol                 = "tcp"
  security_group_id        = aws_eks_cluster.main.vpc_config[0].cluster_security_group_id
  source_security_group_id = aws_security_group.gateway.id
}

# Allow the SSM-managed gateway to reach the EKS private API. No new public
# ingress is added; Kubernetes authentication and authorization remain required.
resource "aws_security_group_rule" "gateway_to_eks_api" {
  type                     = "ingress"
  from_port                = 443
  to_port                  = 443
  protocol                 = "tcp"
  security_group_id        = aws_eks_cluster.main.vpc_config[0].cluster_security_group_id
  source_security_group_id = aws_security_group.gateway.id
  description              = "Gateway SSM tunnel to EKS private API"
}

resource "aws_iam_role" "gateway" {
  name               = "${var.cluster_name}-gateway"
  assume_role_policy = data.aws_iam_policy_document.node_assume.json
  tags               = local.tags
}

resource "aws_iam_role_policy_attachment" "gateway_ssm" {
  role       = aws_iam_role.gateway.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "gateway" {
  name = "${var.cluster_name}-gateway"
  role = aws_iam_role.gateway.name
}

resource "aws_instance" "gateway" {
  ami                         = data.aws_ssm_parameter.gateway_ami.value
  instance_type               = "m7i-flex.large"
  subnet_id                   = aws_subnet.public[0].id
  vpc_security_group_ids      = [aws_security_group.gateway.id]
  iam_instance_profile        = aws_iam_instance_profile.gateway.name
  user_data_replace_on_change = true
  user_data = templatefile("${path.module}/gateway-user-data.sh.tftpl", {
    node_ips = sort(data.aws_instances.gateway_nodes.private_ips)
  })
  metadata_options {
    http_tokens = "required"
  }
  root_block_device {
    encrypted   = true
    volume_size = 8
    volume_type = "gp3"
  }
  lifecycle {
    precondition {
      condition     = length(data.aws_instances.gateway_nodes.private_ips) > 0
      error_message = "Gateway needs at least one running EKS node."
    }
  }
  tags = merge(local.tags, { Name = "${var.cluster_name}-gateway" })
}

resource "aws_eip_association" "gateway" {
  instance_id   = aws_instance.gateway.id
  allocation_id = aws_eip.ingress[0].id
}
