variable "project_id" {
  description = "ID del proyecto de GCP (puede ser el mismo de P1)"
  type        = string
}

variable "region" {
  description = "Región de Pub/Sub, BigQuery, el bucket y Dataflow. Debe coincidir con la de P1 para cruzar el precio del cobre"
  type        = string
  default     = "southamerica-west1"
}

variable "desarrollador" {
  description = "Correo de tu cuenta de Google; podrá impersonar la cuenta de servicio y lanzar jobs de Dataflow"
  type        = string
}

variable "dataset" {
  description = "Dataset de BigQuery del proyecto"
  type        = string
  default     = "mineria"
}

variable "dias_particion_raw" {
  description = "Días que se guardan las particiones de raw_eventos (controla el costo de almacenamiento)"
  type        = number
  default     = 30
}
