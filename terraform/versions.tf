terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  # Remote state is intentionally NOT configured: this is a portfolio
  # skeleton. Uncomment and fill in an S3 backend before real use.
  # backend "s3" {
  #   bucket = "fraud-lakehouse-tfstate"
  #   key    = "fraud-lakehouse/terraform.tfstate"
  #   region = "us-east-1"
  # }
}
