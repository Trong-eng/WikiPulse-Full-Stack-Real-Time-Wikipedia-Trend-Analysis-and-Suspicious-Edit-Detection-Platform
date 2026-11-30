variable "region" {
  type    = string
  default = "ap-southeast-1"
}

variable "cluster_name" {
  type    = string
  default = "wikipulse-demo"
  validation {
    condition     = can(regex("^[a-zA-Z0-9][a-zA-Z0-9_-]{0,59}$", var.cluster_name))
    error_message = "cluster_name must be 1-60 alphanumeric, underscore or hyphen characters."
  }
}

variable "kubernetes_version" {
  description = "An EKS-supported Kubernetes version for the selected region."
  type        = string
}

variable "api_allowed_cidrs" {
  description = "Public CIDRs authorized to access the EKS API endpoint."
  type        = list(string)
  validation {
    condition     = length(var.api_allowed_cidrs) > 0 && alltrue([for c in var.api_allowed_cidrs : can(cidrhost(c, 0)) && c != "0.0.0.0/0"])
    error_message = "Provide at least one valid restricted CIDR; 0.0.0.0/0 is not allowed."
  }
}

variable "node_instance_types" {
  type    = list(string)
  default = ["m7i-flex.large"]
}

variable "node_desired_size" {
  type    = number
  default = 2
  validation {
    condition     = var.node_desired_size >= 2 && var.node_desired_size <= 4 && floor(var.node_desired_size) == var.node_desired_size
    error_message = "node_desired_size must be an integer between 2 and 4."
  }
}
