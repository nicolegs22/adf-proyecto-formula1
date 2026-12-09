variable "subscription_id" {
  description = "ID de la suscripcion de Azure (az account show --query id -o tsv)"
  type        = string
}

variable "location" {
  description = "Region permitida por Azure for Students"
  type        = string
  default     = "brazilsouth"
}

variable "project" {
  description = "Prefijo para nombrar los recursos"
  type        = string
  default     = "f1"
}

variable "sql_admin_user" {
  type    = string
  default = "sqladminf1"
}

variable "sql_admin_password" {
  description = "Minimo 8 caracteres, con mayusculas, minusculas, numeros y simbolos"
  type        = string
  sensitive   = true
}

variable "sql_sku" {
  description = "Basic es el mas barato; S0 es mas rapido para los dataflows"
  type        = string
  default     = "S0"
}

variable "data_dir" {
  description = "Carpeta donde estan los CSV (relativa a la carpeta terraform)"
  type        = string
  default     = "../data"
}

variable "sql_location" {
  description = "Region para Azure SQL (brazilsouth no permite SQL en Azure for Students)"
  type        = string
  default     = "spaincentral"
}
