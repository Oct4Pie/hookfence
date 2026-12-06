resource "aws_db_subnet_group" "relay" {
  name       = local.name
  subnet_ids = aws_subnet.private[*].id
}

resource "aws_db_instance" "relay" {
  identifier                  = local.name
  engine                      = "postgres"
  engine_version              = "16"
  instance_class              = "db.t4g.micro"
  allocated_storage           = 20
  storage_type                = "gp3"
  storage_encrypted           = true
  backup_retention_period     = 7
  db_name                     = "relay"
  username                    = "relay"
  manage_master_user_password = true
  db_subnet_group_name        = aws_db_subnet_group.relay.name
  vpc_security_group_ids      = [aws_security_group.postgres.id]
  publicly_accessible         = false
  deletion_protection         = true
  skip_final_snapshot         = false
  final_snapshot_identifier   = "${local.name}-final"
}

resource "aws_elasticache_subnet_group" "relay" {
  name       = local.name
  subnet_ids = aws_subnet.private[*].id
}

resource "aws_elasticache_replication_group" "relay" {
  replication_group_id       = local.name
  description                = "Shared webhook endpoint rate quotas"
  engine                     = "redis"
  engine_version             = "7.1"
  node_type                  = "cache.t4g.micro"
  num_cache_clusters         = 2
  automatic_failover_enabled = true
  multi_az_enabled           = true
  at_rest_encryption_enabled = true
  transit_encryption_enabled = true
  subnet_group_name          = aws_elasticache_subnet_group.relay.name
  security_group_ids         = [aws_security_group.redis.id]
}
