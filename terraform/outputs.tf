output "raw_bucket" {
  description = "S3 bucket for the raw zone."
  value       = aws_s3_bucket.raw.bucket
}

output "processed_bucket" {
  description = "S3 bucket for the processed / partitioned zone."
  value       = aws_s3_bucket.processed.bucket
}

output "glue_database" {
  description = "Glue catalog database for the lakehouse."
  value       = aws_glue_catalog_database.fraud.name
}

output "redshift_endpoint" {
  description = "Redshift cluster endpoint for the dbt marts."
  value       = aws_redshift_cluster.fraud.endpoint
}
