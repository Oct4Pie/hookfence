mock_provider "aws" {
  override_during = plan

  mock_data "aws_availability_zones" {
    defaults = { names = ["us-west-2a", "us-west-2b"] }
  }

  mock_resource "aws_elasticache_replication_group" {
    defaults = { primary_endpoint_address = "relay.example.cache.amazonaws.com" }
  }

  mock_resource "aws_db_instance" {
    defaults = {
      endpoint = "relay.example.rds.amazonaws.com:5432"
      master_user_secret = [{
        secret_arn = "arn:aws:secretsmanager:us-west-2:123456789012:secret:mock-rds"
      }]
    }
  }
}

variables {
  image               = "example.invalid/relay:mock"
  certificate_arn     = "arn:aws:acm:us-west-2:123456789012:certificate/00000000-0000-0000-0000-000000000000"
  api_keys_secret_arn = "arn:aws:secretsmanager:us-west-2:123456789012:secret:mock-relay"
}

run "database_connections_verify_identity" {
  command = plan

  assert {
    condition = alltrue([
      for task in aws_ecs_task_definition.relay : one([
        for entry in jsondecode(task.container_definitions)[0].environment : entry.value
        if entry.name == "DB_URL"
      ]) == "jdbc:postgresql://relay.example.rds.amazonaws.com:5432/relay?sslmode=verify-full&sslrootcert=/app/rds-ca.pem"
    ])
    error_message = "API and worker tasks must verify the RDS hostname using the bundled AWS trust roots."
  }
}
