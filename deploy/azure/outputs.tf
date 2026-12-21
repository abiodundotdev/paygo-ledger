output "servicebus_namespace" {
  description = "Set as ServiceBus__FullyQualifiedNamespace on the deployment."
  value       = "${azurerm_servicebus_namespace.this.name}.servicebus.windows.net"
}

output "workload_identity_client_id" {
  description = "Annotate the service account with azure.workload.identity/client-id."
  value       = azurerm_user_assigned_identity.app.client_id
}

output "application_insights_connection_string" {
  value     = azurerm_application_insights.this.connection_string
  sensitive = true
}

output "postgres_host" {
  value = azurerm_postgresql_flexible_server.this.fqdn
}

output "aks_cluster" {
  value = azurerm_kubernetes_cluster.this.name
}
