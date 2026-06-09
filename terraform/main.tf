# =============================================================================
# Stripe Data Architecture - Terraform (AWS)
# Cloud deployment for production environment
# =============================================================================

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }

  backend "s3" {
    bucket = "stripe-data-terraform-state"
    key    = "infrastructure/terraform.tfstate"
    region = "eu-west-1"
  }
}

provider "aws" {
  region = var.aws_region
  default_tags {
    tags = {
      Project     = "stripe-data-architecture"
      Environment = var.environment
      ManagedBy   = "terraform"
    }
  }
}

# ---------------------------------------------------------------------------
# Variables
# ---------------------------------------------------------------------------

variable "aws_region" {
  default = "eu-west-1"
}

variable "environment" {
  default = "production"
}

variable "vpc_cidr" {
  default = "10.0.0.0/16"
}

# ---------------------------------------------------------------------------
# VPC & Networking
# ---------------------------------------------------------------------------

resource "aws_vpc" "main" {
  cidr_block           = var.vpc_cidr
  enable_dns_hostnames = true
  enable_dns_support   = true

  tags = { Name = "stripe-data-vpc" }
}

resource "aws_subnet" "private" {
  count             = 2
  vpc_id            = aws_vpc.main.id
  cidr_block        = cidrsubnet(var.vpc_cidr, 8, count.index)
  availability_zone = data.aws_availability_zones.available.names[count.index]

  tags = { Name = "stripe-private-${count.index}" }
}

resource "aws_subnet" "public" {
  count                   = 2
  vpc_id                  = aws_vpc.main.id
  cidr_block              = cidrsubnet(var.vpc_cidr, 8, count.index + 10)
  availability_zone       = data.aws_availability_zones.available.names[count.index]
  map_public_ip_on_launch = true

  tags = { Name = "stripe-public-${count.index}" }
}

data "aws_availability_zones" "available" {
  state = "available"
}

# ---------------------------------------------------------------------------
# RDS PostgreSQL (OLTP)
# ---------------------------------------------------------------------------

resource "aws_db_instance" "oltp" {
  identifier     = "stripe-oltp"
  engine         = "postgres"
  engine_version = "16.1"
  instance_class = "db.r6g.xlarge"

  allocated_storage     = 100
  max_allocated_storage = 500
  storage_type          = "gp3"
  storage_encrypted     = true  # AES-256

  db_name  = "stripe_oltp"
  username = "stripe_admin"
  password = var.db_password

  multi_az               = true  # High availability
  backup_retention_period = 30
  deletion_protection    = true

  # Enable logical replication for Debezium CDC
  parameter_group_name = aws_db_parameter_group.postgres_cdc.name

  vpc_security_group_ids = [aws_security_group.db.id]
  db_subnet_group_name   = aws_db_subnet_group.main.name

  tags = { Name = "stripe-oltp-primary" }
}

resource "aws_db_parameter_group" "postgres_cdc" {
  name   = "stripe-postgres-cdc"
  family = "postgres16"

  parameter {
    name  = "rds.logical_replication"
    value = "1"
  }

  parameter {
    name  = "max_replication_slots"
    value = "10"
  }

  parameter {
    name  = "max_wal_senders"
    value = "10"
  }
}

resource "aws_db_subnet_group" "main" {
  name       = "stripe-db-subnet"
  subnet_ids = aws_subnet.private[*].id
}

variable "db_password" {
  sensitive = true
}

# ---------------------------------------------------------------------------
# DocumentDB (MongoDB-compatible NoSQL)
# ---------------------------------------------------------------------------

resource "aws_docdb_cluster" "nosql" {
  cluster_identifier  = "stripe-nosql"
  engine              = "docdb"
  master_username     = "mongo_admin"
  master_password     = var.docdb_password
  storage_encrypted   = true
  deletion_protection = true

  vpc_security_group_ids = [aws_security_group.db.id]
  db_subnet_group_name   = aws_docdb_subnet_group.main.name

  tags = { Name = "stripe-nosql" }
}

resource "aws_docdb_cluster_instance" "nosql" {
  count              = 2
  identifier         = "stripe-nosql-${count.index}"
  cluster_identifier = aws_docdb_cluster.nosql.id
  instance_class     = "db.r6g.large"
}

resource "aws_docdb_subnet_group" "main" {
  name       = "stripe-docdb-subnet"
  subnet_ids = aws_subnet.private[*].id
}

variable "docdb_password" {
  sensitive = true
}

# ---------------------------------------------------------------------------
# MSK (Managed Kafka)
# ---------------------------------------------------------------------------

resource "aws_msk_cluster" "streaming" {
  cluster_name           = "stripe-streaming"
  kafka_version          = "3.6.0"
  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type   = "kafka.m5.large"
    client_subnets  = aws_subnet.private[*].id
    security_groups = [aws_security_group.kafka.id]

    storage_info {
      ebs_storage_info {
        volume_size = 100
      }
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  tags = { Name = "stripe-kafka" }
}

# ---------------------------------------------------------------------------
# MWAA (Managed Airflow)
# ---------------------------------------------------------------------------

resource "aws_mwaa_environment" "airflow" {
  name               = "stripe-airflow"
  airflow_version    = "2.8.1"
  environment_class  = "mw1.medium"
  execution_role_arn = aws_iam_role.airflow.arn

  source_bucket_arn    = aws_s3_bucket.airflow_dags.arn
  dag_s3_path          = "dags/"

  network_configuration {
    security_group_ids = [aws_security_group.airflow.id]
    subnet_ids         = aws_subnet.private[*].id
  }

  tags = { Name = "stripe-airflow" }
}

resource "aws_s3_bucket" "airflow_dags" {
  bucket = "stripe-airflow-dags-${data.aws_caller_identity.current.account_id}"
  tags   = { Name = "stripe-airflow-dags" }
}

data "aws_caller_identity" "current" {}

resource "aws_iam_role" "airflow" {
  name = "stripe-airflow-execution"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "airflow-env.amazonaws.com" }
    }]
  })
}

# ---------------------------------------------------------------------------
# Security Groups
# ---------------------------------------------------------------------------

resource "aws_security_group" "db" {
  name   = "stripe-db-sg"
  vpc_id = aws_vpc.main.id

  ingress {
    from_port       = 5432
    to_port         = 5432
    protocol        = "tcp"
    security_groups = [aws_security_group.airflow.id, aws_security_group.kafka.id]
  }

  ingress {
    from_port       = 27017
    to_port         = 27017
    protocol        = "tcp"
    security_groups = [aws_security_group.airflow.id, aws_security_group.kafka.id]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "kafka" {
  name   = "stripe-kafka-sg"
  vpc_id = aws_vpc.main.id

  ingress {
    from_port   = 9092
    to_port     = 9098
    protocol    = "tcp"
    cidr_blocks = [var.vpc_cidr]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "airflow" {
  name   = "stripe-airflow-sg"
  vpc_id = aws_vpc.main.id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------

output "rds_endpoint" {
  value = aws_db_instance.oltp.endpoint
}

output "docdb_endpoint" {
  value = aws_docdb_cluster.nosql.endpoint
}

output "msk_brokers" {
  value = aws_msk_cluster.streaming.bootstrap_brokers_tls
}
