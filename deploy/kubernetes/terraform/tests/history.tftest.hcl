mock_provider "aws" {
  mock_resource "aws_s3_bucket" {
    override_during = plan
    defaults = {
      id  = "history-test"
      arn = "arn:aws:s3:::history-test"
    }
  }
  mock_resource "aws_iam_openid_connect_provider" {
    override_during = plan
    defaults = {
      arn = "arn:aws:iam::123456789012:oidc-provider/oidc.eks.example"
      url = "https://oidc.eks.example"
    }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  mock_data "aws_availability_zones" {
    defaults = { names = ["ap-southeast-1a", "ap-southeast-1b"] }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_instances" {
    defaults = { private_ips = ["10.54.10.1"] }
  }
  mock_data "aws_ssm_parameter" {
    defaults = { value = "ami-0123456789abcdef0" }
  }
}

mock_provider "tls" {}

variables {
  kubernetes_version = "1.34"
  api_allowed_cidrs  = ["192.0.2.1/32"]
}

run "history_bucket_and_reader_are_private" {
  command = plan


  assert {
    condition     = aws_s3_bucket.history.force_destroy == false
    error_message = "History bucket must not be force-destroyed."
  }
  assert {
    condition = alltrue([
      aws_s3_bucket_public_access_block.history.block_public_acls,
      aws_s3_bucket_public_access_block.history.block_public_policy,
      aws_s3_bucket_public_access_block.history.ignore_public_acls,
      aws_s3_bucket_public_access_block.history.restrict_public_buckets,
    ])
    error_message = "History bucket must block all public access."
  }
  assert {
    condition     = aws_s3_bucket_versioning.history.versioning_configuration[0].status == "Enabled"
    error_message = "History object versioning must be enabled."
  }
  assert {
    condition     = one(one(aws_s3_bucket_server_side_encryption_configuration.history.rule).apply_server_side_encryption_by_default).sse_algorithm == "AES256"
    error_message = "History objects must use SSE-S3."
  }
  assert {
    condition = toset(flatten([
      for statement in jsondecode(aws_iam_role_policy.history_read.policy).Statement : statement.Action
    ])) == toset(["s3:ListBucket", "s3:GetObject", "s3:GetObjectVersion"])
    error_message = "History reader must only list and read objects."
  }
  assert {
    condition = one([
      for statement in jsondecode(aws_iam_role_policy.history_read.policy).Statement : statement
      if contains(statement.Action, "s3:ListBucket")
    ]).Condition.StringLike["s3:prefix"] == ["history", "history/*"]
    error_message = "Listing must be limited to the history prefix."
  }
  assert {
    condition = one([
      for statement in jsondecode(aws_iam_role_policy.history_read.policy).Statement : statement
      if contains(statement.Action, "s3:GetObject")
    ]).Resource == ["arn:aws:s3:::history-test/history/*"]
    error_message = "Object reads must be limited to the history prefix."
  }
  assert {
    condition     = one(aws_s3_bucket_ownership_controls.history.rule).object_ownership == "BucketOwnerEnforced"
    error_message = "The bucket owner must control objects without public ACLs."
  }
  assert {
    condition = (aws_security_group_rule.gateway_to_eks_api.type == "ingress" &&
      aws_security_group_rule.gateway_to_eks_api.protocol == "tcp" &&
      aws_security_group_rule.gateway_to_eks_api.from_port == 443 &&
      aws_security_group_rule.gateway_to_eks_api.to_port == 443 &&
    aws_security_group_rule.gateway_to_eks_api.cidr_blocks == null)
    error_message = "Gateway access to the private EKS API must be scoped to TCP 443 without a CIDR."
  }
}
