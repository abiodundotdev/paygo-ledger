# Azure environment for paygo-ledger: AKS with workload identity, Azure Service Bus (topics and this service's subscriptions),
# PostgreSQL Flexible Server, Log Analytics and workspace-based Application Insights.
terraform {
  required_version = ">= 1.6"
  required_providers {
    azurerm = { source = "hashicorp/azurerm", version = "~> 4.0" }
  }
}

provider "azurerm" {
  features {}
  subscription_id = var.subscription_id
}

locals {
  name            = "paygo-ledger-${var.environment}"
  topics          = ["mobile-money.payments", "paygo.device-state", "paygo.ledger-events"]
  consumed_topics = ["mobile-money.payments"]
  tags            = { service = "paygo-ledger", environment = var.environment }
}

resource "azurerm_resource_group" "this" {
  name     = "rg-${local.name}"
  location = var.location
  tags     = local.tags
}

resource "azurerm_log_analytics_workspace" "this" {
  name                = "log-${local.name}"
  location            = azurerm_resource_group.this.location
  resource_group_name = azurerm_resource_group.this.name
  sku                 = "PerGB2018"
  retention_in_days   = 30
  tags                = local.tags
}

resource "azurerm_application_insights" "this" {
  name                = "appi-${local.name}"
  location            = azurerm_resource_group.this.location
  resource_group_name = azurerm_resource_group.this.name
  workspace_id        = azurerm_log_analytics_workspace.this.id
  application_type    = "web"
  tags                = local.tags
}

# ---------- messaging ----------
resource "azurerm_servicebus_namespace" "this" {
  name                = "sb-${local.name}"
  location            = azurerm_resource_group.this.location
  resource_group_name = azurerm_resource_group.this.name
  sku                 = "Standard"
  local_auth_enabled  = false # managed identity only, no connection strings
  tags                = local.tags
}

resource "azurerm_servicebus_topic" "topics" {
  for_each                                = toset(local.topics)
  name                                    = each.value
  namespace_id                            = azurerm_servicebus_namespace.this.id
  requires_duplicate_detection            = true # MessageId = event id, so an outbox re-publish is dropped
  duplicate_detection_history_time_window = "PT10M"
  partitioning_enabled                    = true
}

resource "azurerm_servicebus_subscription" "consumer" {
  for_each                             = toset(local.consumed_topics)
  name                                 = "paygo-ledger"
  topic_id                             = azurerm_servicebus_topic.topics[each.value].id
  max_delivery_count                   = 5 # then Service Bus moves the message to the dead-letter queue
  lock_duration                        = "PT1M"
  dead_lettering_on_message_expiration = true
}

# ---------- database ----------
resource "azurerm_postgresql_flexible_server" "this" {
  name                          = "psql-${local.name}"
  location                      = azurerm_resource_group.this.location
  resource_group_name           = azurerm_resource_group.this.name
  version                       = "16"
  sku_name                      = var.postgres_sku
  storage_mb                    = 32768
  backup_retention_days         = 14
  administrator_login           = var.postgres_admin
  administrator_password        = var.postgres_password
  public_network_access_enabled = false
  zone                          = "1"
  tags                          = local.tags
}

resource "azurerm_postgresql_flexible_server_database" "this" {
  name      = replace("paygo-ledger", "-", "_")
  server_id = azurerm_postgresql_flexible_server.this.id
}

# ---------- Kubernetes ----------
resource "azurerm_kubernetes_cluster" "this" {
  name                      = "aks-${local.name}"
  location                  = azurerm_resource_group.this.location
  resource_group_name       = azurerm_resource_group.this.name
  dns_prefix                = local.name
  oidc_issuer_enabled       = true
  workload_identity_enabled = true
  tags                      = local.tags

  default_node_pool {
    name                 = "system"
    vm_size              = var.node_vm_size
    auto_scaling_enabled = true
    min_count            = 2
    max_count            = 5
    zones                = ["1", "2", "3"]
  }

  identity { type = "SystemAssigned" }

  oms_agent { log_analytics_workspace_id = azurerm_log_analytics_workspace.this.id }
}

# The pod signs in to Service Bus as this identity through AKS workload identity: no secrets in the cluster.
resource "azurerm_user_assigned_identity" "app" {
  name                = "id-${local.name}"
  location            = azurerm_resource_group.this.location
  resource_group_name = azurerm_resource_group.this.name
}

resource "azurerm_federated_identity_credential" "app" {
  name                = "fic-${local.name}"
  resource_group_name = azurerm_resource_group.this.name
  parent_id           = azurerm_user_assigned_identity.app.id
  audience            = ["api://AzureADTokenExchange"]
  issuer              = azurerm_kubernetes_cluster.this.oidc_issuer_url
  subject             = "system:serviceaccount:${var.k8s_namespace}:paygo-ledger"
}

resource "azurerm_role_assignment" "sender" {
  scope                = azurerm_servicebus_namespace.this.id
  role_definition_name = "Azure Service Bus Data Sender"
  principal_id         = azurerm_user_assigned_identity.app.principal_id
}

resource "azurerm_role_assignment" "receiver" {
  scope                = azurerm_servicebus_namespace.this.id
  role_definition_name = "Azure Service Bus Data Receiver"
  principal_id         = azurerm_user_assigned_identity.app.principal_id
}
