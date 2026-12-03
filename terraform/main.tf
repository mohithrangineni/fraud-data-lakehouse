# Fraud Data Lakehouse — AWS skeleton (S3 / Glue / Redshift).
#
# PLACEHOLDER / PORTFOLIO SKELETON: nothing here is applied by the demo,
# and no real AWS account is needed to run the pipeline. To use it for
# real: set AWS credentials, review the TODOs, then `terraform init/plan/apply`.
# Default values are intentionally small/dev-sized.

provider "aws" {
  region = var.aws_region
}

locals {
  common_tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

# --- Raw + processed lakehouse zones (S3) -------------------------------
resource "aws_s3_bucket" "raw" {
  bucket = "${var.project_name}-raw-${var.environment}"
  tags   = merge(local.common_tags, { Zone = "raw" })
}

resource "aws_s3_bucket" "processed" {
  bucket = "${var.project_name}-processed-${var.environment}"
  tags   = merge(local.common_tags, { Zone = "processed" })
}

resource "aws_s3_bucket_versioning" "raw" {
  bucket = aws_s3_bucket.raw.id
  versioning_configuration { status = "Enabled" }
}

resource "aws_s3_bucket_versioning" "processed" {
  bucket = aws_s3_bucket.processed.id
  versioning_configuration { status = "Enabled" }
}

# TODO: add aws_s3_bucket_server_side_encryption_configuration (AES256/KMS)
# and aws_s3_bucket_lifecycle_configuration (raw -> Glacier after 90 days)
# before using this in production.

# --- Glue catalog: one database, crawlers over the two zones ------------
resource "aws_glue_catalog_database" "fraud" {
  name        = "${replace(var.project_name, "-", "_")}_db"
  description = "Fraud lakehouse catalog (raw + processed zones)."
}

resource "aws_glue_crawler" "raw" {
  name          = "${var.project_name}-raw-crawler"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.fraud.name
  s3_target {
    path = "s3://${aws_s3_bucket.raw.bucket}/"
  }
}

# --- IAM role for Glue (minimal; scope down before production use) ------
resource "aws_iam_role" "glue" {
  name = "${var.project_name}-glue-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
    }]
  })
  tags = local.common_tags
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# --- Redshift: analytics warehouse for the dbt marts --------------------
# TODO: replace the placeholder password with a Secrets Manager reference
# and put the cluster in private subnets before any real deployment.
resource "aws_redshift_cluster" "fraud" {
  cluster_identifier  = "${var.project_name}-${var.environment}"
  database_name       = "fraud_db"
  master_username     = "fraud_admin"
  master_password     = "CHANGE-ME-USE-SECRETS-MANAGER" # TODO: secrets manager
  node_type           = var.redshift_node_type
  number_of_nodes     = var.redshift_number_of_nodes
  publicly_accessible = false
  encrypted           = true
  tags                = local.common_tags
}
