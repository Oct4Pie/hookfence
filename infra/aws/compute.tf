resource "aws_ecs_cluster" "relay" {
  name = local.name
}

resource "aws_cloudwatch_log_group" "relay" {
  name              = "/ecs/${local.name}"
  retention_in_days = 30
}

resource "aws_iam_role" "execution" {
  name = "${local.name}-execution"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "execution" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "secrets" {
  role = aws_iam_role.execution.name
  name = "relay-secrets"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "secretsmanager:GetSecretValue"
      Resource = [var.api_keys_secret_arn, aws_db_instance.relay.master_user_secret[0].secret_arn]
    }]
  })
}

resource "aws_lb" "relay" {
  name               = local.name
  load_balancer_type = "application"
  security_groups    = [aws_security_group.alb.id]
  subnets            = aws_subnet.public[*].id
}

resource "aws_lb_target_group" "api" {
  name        = "${local.name}-api"
  vpc_id      = aws_vpc.relay.id
  port        = 8080
  protocol    = "HTTP"
  target_type = "ip"
  health_check {
    port = "8081"
    path = "/actuator/health/readiness"
  }
}

resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.relay.arn
  port              = 443
  protocol          = "HTTPS"
  certificate_arn   = var.certificate_arn
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.api.arn
  }
}

locals {
  services = { api = 2, worker = 2 }
  database_secret = [{
    name      = "DB_PASSWORD"
    valueFrom = "${aws_db_instance.relay.master_user_secret[0].secret_arn}:password::"
  }]
  api_secrets = [
    { name = "RELAY_TENANT_KEYS", valueFrom = "${var.api_keys_secret_arn}:tenantKeys::" },
    { name = "RELAY_ADMIN_KEY", valueFrom = "${var.api_keys_secret_arn}:adminKey::" }
  ]
}

resource "aws_ecs_task_definition" "relay" {
  for_each                 = local.services
  family                   = "${local.name}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 512
  memory                   = 1024
  execution_role_arn       = aws_iam_role.execution.arn

  container_definitions = jsonencode([{
    name      = "relay"
    image     = var.image
    essential = true
    user      = "10001:10001"
    portMappings = [
      for port in(each.key == "api" ? [8080, 8081] : [8081]) : { containerPort = port, protocol = "tcp" }
    ]
    stopTimeout = 45
    healthCheck = {
      command     = ["CMD-SHELL", "bash -ec \"exec 3<>/dev/tcp/127.0.0.1/8081; printf 'GET /actuator/health/liveness HTTP/1.1\\r\\nHost: localhost\\r\\nConnection: close\\r\\n\\r\\n' >&3; grep -q '^HTTP/1.1 200' <&3\""]
      interval    = 15
      timeout     = 5
      retries     = 3
      startPeriod = 45
    }
    environment = [
      { name = "DB_URL", value = "jdbc:postgresql://${aws_db_instance.relay.endpoint}/relay?sslmode=verify-full&sslrootcert=/app/rds-ca.pem" },
      { name = "DB_USER", value = aws_db_instance.relay.username },
      { name = "REDIS_URL", value = "rediss://${aws_elasticache_replication_group.relay.primary_endpoint_address}:6379" },
      { name = "RELAY_API_ENABLED", value = tostring(each.key == "api") },
      { name = "RELAY_WORKERS", value = each.key == "api" ? "0" : "4" }
    ]
    secrets = concat(local.database_secret, each.key == "api" ? local.api_secrets : [])
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.relay.name
        awslogs-region        = var.region
        awslogs-stream-prefix = each.key
      }
    }
  }])
}

resource "aws_ecs_service" "relay" {
  for_each        = local.services
  name            = each.key
  cluster         = aws_ecs_cluster.relay.id
  task_definition = aws_ecs_task_definition.relay[each.key].arn
  launch_type     = "FARGATE"
  desired_count   = each.value

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  network_configuration {
    subnets         = aws_subnet.private[*].id
    security_groups = [aws_security_group.tasks.id]
  }
  dynamic "load_balancer" {
    for_each = each.key == "api" ? [1] : []
    content {
      target_group_arn = aws_lb_target_group.api.arn
      container_name   = "relay"
      container_port   = 8080
    }
  }

  depends_on = [aws_lb_listener.https, aws_iam_role_policy.secrets, aws_iam_role_policy_attachment.execution]
}
