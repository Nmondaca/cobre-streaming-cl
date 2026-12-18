output "suscripcion_sensores" {
  description = "Valor para --suscripcion del pipeline"
  value       = google_pubsub_subscription.sensores_pipeline.id
}

output "topico_sensores" {
  description = "Tópico donde publica el simulador"
  value       = google_pubsub_topic.topicos["sensores"].id
}

output "topico_alertas" {
  description = "Valor para --topico_alertas del pipeline"
  value       = google_pubsub_topic.topicos["alertas"].id
}

output "suscripcion_alertas" {
  description = "Valor para --suscripcion del notificador"
  value       = google_pubsub_subscription.alertas_notificador.id
}

output "bucket_dataflow" {
  description = "Bucket de staging y temporales de Dataflow"
  value       = google_storage_bucket.dataflow.name
}

output "sa_pipeline" {
  description = "Cuenta de servicio de los workers de Dataflow"
  value       = google_service_account.pipeline.email
}
