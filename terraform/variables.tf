variable "project_name" {
  description = "Prefix for all resource names."
  type        = string
  default     = "fraud-lakehouse"
}

variable "aws_region" {
  description = "AWS region for the lakehouse."
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Environment tag (dev / staging / prod)."
  type        = string
  default     = "dev"
}

variable "redshift_node_type" {
  description = "Redshift node type. Use ra3.xlplus for real workloads."
  type        = string
  default     = "ra3.xlplus"
}

variable "redshift_number_of_nodes" {
  description = "Number of Redshift nodes."
  type        = number
  default     = 2
}
