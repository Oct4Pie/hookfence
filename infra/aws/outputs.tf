output "load_balancer_dns_name" {
  description = "Create a DNS alias for the hostname on the supplied ACM certificate."
  value       = aws_lb.relay.dns_name
}

output "load_balancer_zone_id" {
  description = "Hosted zone ID for a Route 53 alias."
  value       = aws_lb.relay.zone_id
}

output "ecs_cluster" {
  description = "ECS cluster containing the API and worker services."
  value       = aws_ecs_cluster.relay.name
}
