variable "subscription_id" {
  type        = string
  description = "Azure subscription to deploy into."
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "location" {
  type    = string
  default = "westeurope"
}

variable "k8s_namespace" {
  type    = string
  default = "default"
}

variable "node_vm_size" {
  type    = string
  default = "Standard_D2s_v5"
}

variable "postgres_sku" {
  type    = string
  default = "B_Standard_B1ms"
}

variable "postgres_admin" {
  type    = string
  default = "appadmin"
}

variable "postgres_password" {
  type      = string
  sensitive = true
}
