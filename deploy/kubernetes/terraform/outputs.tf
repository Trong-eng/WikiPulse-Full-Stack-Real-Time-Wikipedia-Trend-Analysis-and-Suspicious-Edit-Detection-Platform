output "cluster_name" {
  value = aws_eks_cluster.main.name
}

output "region" {
  value = var.region
}

output "vpc_id" {
  value = aws_vpc.main.id
}

output "cluster_endpoint" {
  value = aws_eks_cluster.main.endpoint
}

output "ecr_repositories" {
  value = { for name, repo in aws_ecr_repository.images : name => repo.repository_url }
}

output "private_subnet_ids" {
  value = aws_subnet.private[*].id
}

output "ingress_public_subnet_ids" {
  value = aws_subnet.public[*].id
}

output "ingress_eip_allocation_ids" {
  value = aws_eip.ingress[*].id
}

output "ingress_eip_addresses" {
  value = aws_eip.ingress[*].public_ip
}

output "lb_controller_role_arn" {
  value = aws_iam_role.lb_controller.arn
}

output "history_bucket_name" {
  value = aws_s3_bucket.history.id
}

output "history_reader_role_arn" {
  value = aws_iam_role.history_reader.arn
}
