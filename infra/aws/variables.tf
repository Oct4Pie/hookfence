variable "region" {
  type        = string
  default     = "us-west-2"
  description = "AWS region for the deployment."
}

variable "name" {
  type        = string
  default     = "webhook-relay"
  description = "Resource prefix, unique in the AWS account and region."
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,22}[a-z0-9]$", var.name))
    error_message = "Use 3 to 24 lowercase letters, digits, and internal hyphens."
  }
}

variable "image" {
  type        = string
  description = "An already available ECS-compatible container image reference."
}

variable "certificate_arn" {
  type        = string
  description = "ARN of an issued ACM certificate for the public API hostname."
}

variable "api_keys_secret_arn" {
  type        = string
  description = "Existing Secrets Manager JSON secret with tenantKeys and adminKey fields. Values stay out of Terraform state."
}

variable "api_ingress_cidrs" {
  type        = set(string)
  description = "IPv4 CIDRs allowed to reach the HTTPS listener."
  default     = ["0.0.0.0/0"]
}
