locals {
  apis = [
    "pubsub.googleapis.com",
    "bigquery.googleapis.com",
    "storage.googleapis.com",
    "dataflow.googleapis.com",
    "compute.googleapis.com", # los workers de Dataflow son VMs de Compute Engine
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
  ]

  # Tablas que escribe el pipeline. El esquema vive en esquemas/<tabla>.json.
  tablas = {
    raw_eventos = {
      descripcion  = "Todas las lecturas válidas, deduplicadas por event_id en el pipeline"
      particion    = { tipo = "HOUR", campo = "ts_evento" }
      clustering   = ["equipo_id", "sensor"]
      expira_en_ms = var.dias_particion_raw * 24 * 3600 * 1000
    }
    agg_sensores_1min = {
      descripcion  = "Un panel por ventana de 1 min, equipo y sensor (ON_TIME y LATE). Leer v_agg_sensores_1min"
      particion    = { tipo = "DAY", campo = "ventana_inicio" }
      clustering   = ["equipo_id", "sensor"]
      expira_en_ms = null
    }
    alertas = {
      descripcion  = "Alertas de anomalía (umbral y z-score)"
      particion    = { tipo = "DAY", campo = "ts" }
      clustering   = ["equipo_id"]
      expira_en_ms = null
    }
    eventos_invalidos = {
      descripcion  = "Dead-letter queue: mensajes que no pasaron la validación del esquema"
      particion    = { tipo = "DAY", campo = "ts_ingesta" }
      clustering   = null
      expira_en_ms = var.dias_particion_raw * 24 * 3600 * 1000
    }
  }

  topicos = toset(["sensores", "alertas"])
}

resource "google_project_service" "apis" {
  for_each           = toset(local.apis)
  service            = each.value
  disable_on_destroy = false
}

# --- Pub/Sub ----------------------------------------------------------------

resource "google_pubsub_topic" "topicos" {
  for_each = local.topicos
  name     = each.key

  message_storage_policy {
    allowed_persistence_regions = [var.region]
  }

  depends_on = [google_project_service.apis]
}

resource "google_pubsub_subscription" "sensores_pipeline" {
  name                       = "sensores-pipeline"
  topic                      = google_pubsub_topic.topicos["sensores"].id
  ack_deadline_seconds       = 60
  message_retention_duration = "86400s" # 1 día: si el job se detiene, se puede retomar

  expiration_policy {
    ttl = "" # no expira por inactividad
  }
}

resource "google_pubsub_subscription" "alertas_notificador" {
  name                       = "alertas-notificador"
  topic                      = google_pubsub_topic.topicos["alertas"].id
  ack_deadline_seconds       = 30
  message_retention_duration = "86400s"

  expiration_policy {
    ttl = ""
  }

  retry_policy {
    minimum_backoff = "10s"
    maximum_backoff = "300s"
  }
}

# --- BigQuery ---------------------------------------------------------------

resource "google_bigquery_dataset" "mineria" {
  dataset_id                 = var.dataset
  description                = "P2: sensores de la faena simulada (streaming) y modelos dbt"
  location                   = var.region
  delete_contents_on_destroy = true

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_dataset" "dbt_dev" {
  dataset_id                 = "${var.dataset}_dbt_dev"
  description                = "P2: dbt en desarrollo local"
  location                   = var.region
  delete_contents_on_destroy = true

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_table" "tablas" {
  for_each            = local.tablas
  dataset_id          = google_bigquery_dataset.mineria.dataset_id
  table_id            = each.key
  description         = each.value.descripcion
  schema              = file("${path.module}/esquemas/${each.key}.json")
  clustering          = each.value.clustering
  deletion_protection = false

  time_partitioning {
    type          = each.value.particion.tipo
    field         = each.value.particion.campo
    expiration_ms = each.value.expira_en_ms
  }
}

# Vistas que compensan la entrega at-least-once y combinan los paneles de cada ventana.
resource "google_bigquery_table" "v_raw_eventos" {
  dataset_id          = google_bigquery_dataset.mineria.dataset_id
  table_id            = "v_raw_eventos"
  description         = "raw_eventos sin duplicados residuales (una fila por event_id)"
  deletion_protection = false

  view {
    use_legacy_sql = false
    query          = <<-SQL
      select * except (rn)
      from (
        select *, row_number() over (partition by event_id order by ts_ingesta) as rn
        from `${var.project_id}.${var.dataset}.raw_eventos`
      )
      where rn = 1
    SQL
  }

  depends_on = [google_bigquery_table.tablas]
}

resource "google_bigquery_table" "v_agg_sensores_1min" {
  dataset_id          = google_bigquery_dataset.mineria.dataset_id
  table_id            = "v_agg_sensores_1min"
  description         = "Una fila por ventana, equipo y sensor: suma los paneles ON_TIME y LATE"
  deletion_protection = false

  view {
    use_legacy_sql = false
    query          = <<-SQL
      with paneles as (
        -- Un mismo panel puede escribirse dos veces si se reintenta un lote
        select * except (rn)
        from (
          select *,
            row_number() over (
              partition by ventana_inicio, equipo_id, sensor, momento_panel, indice_panel
              order by ts_emision
            ) as rn
          from `${var.project_id}.${var.dataset}.agg_sensores_1min`
        )
        where rn = 1
      )
      select
        ventana_inicio,
        any_value(ventana_fin) as ventana_fin,
        equipo_id,
        sensor,
        sum(n_eventos) as n_eventos,
        safe_divide(sum(suma), sum(n_eventos)) as promedio,
        min(minimo) as minimo,
        max(maximo) as maximo,
        sum(n_tardios) as n_tardios,
        count(*) as n_paneles,
        max(ts_emision) as ultima_emision
      from paneles
      group by ventana_inicio, equipo_id, sensor
    SQL
  }

  depends_on = [google_bigquery_table.tablas]
}

resource "google_bigquery_table" "v_alertas" {
  dataset_id          = google_bigquery_dataset.mineria.dataset_id
  table_id            = "v_alertas"
  description         = "alertas sin duplicados (una fila por alerta_id)"
  deletion_protection = false

  view {
    use_legacy_sql = false
    query          = <<-SQL
      select * except (rn)
      from (
        select *, row_number() over (partition by alerta_id order by ts_deteccion) as rn
        from `${var.project_id}.${var.dataset}.alertas`
      )
      where rn = 1
    SQL
  }

  depends_on = [google_bigquery_table.tablas]
}

# --- Dataflow ---------------------------------------------------------------

resource "google_storage_bucket" "dataflow" {
  name                        = "${var.project_id}-mineria-dataflow"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true

  lifecycle_rule {
    condition { age = 7 }
    action { type = "Delete" }
  }

  depends_on = [google_project_service.apis]
}

resource "google_service_account" "pipeline" {
  account_id   = "sa-mineria-pipeline"
  display_name = "P2: pipeline de streaming (Dataflow workers)"

  depends_on = [google_project_service.apis]
}

resource "google_project_iam_member" "pipeline_dataflow_worker" {
  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = google_service_account.pipeline.member
}

resource "google_pubsub_subscription_iam_member" "pipeline_lee_sensores" {
  for_each     = toset(["roles/pubsub.subscriber", "roles/pubsub.viewer"])
  subscription = google_pubsub_subscription.sensores_pipeline.name
  role         = each.value
  member       = google_service_account.pipeline.member
}

resource "google_pubsub_topic_iam_member" "pipeline_publica_alertas" {
  topic  = google_pubsub_topic.topicos["alertas"].name
  role   = "roles/pubsub.publisher"
  member = google_service_account.pipeline.member
}

resource "google_bigquery_dataset_iam_member" "pipeline_escribe" {
  dataset_id = google_bigquery_dataset.mineria.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.pipeline.member
}

resource "google_storage_bucket_iam_member" "pipeline_temp" {
  bucket = google_storage_bucket.dataflow.name
  role   = "roles/storage.objectAdmin"
  member = google_service_account.pipeline.member
}

# El desarrollador lanza y detiene jobs que corren como la cuenta de servicio
resource "google_project_iam_member" "dev_dataflow" {
  project = var.project_id
  role    = "roles/dataflow.developer"
  member  = "user:${var.desarrollador}"
}

resource "google_service_account_iam_member" "dev_usa_sa" {
  for_each           = toset(["roles/iam.serviceAccountUser", "roles/iam.serviceAccountTokenCreator"])
  service_account_id = google_service_account.pipeline.name
  role               = each.value
  member             = "user:${var.desarrollador}"
}
