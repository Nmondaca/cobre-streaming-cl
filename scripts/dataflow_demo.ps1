# Demo acotada en Dataflow: lanza el job, deja correr el simulador contra Pub/Sub real y DETIENE
# todo al terminar. Requiere `terraform apply` previo y `gcloud auth application-default login`.
#
#   .\scripts\dataflow_demo.ps1 -Proyecto mi-proyecto -Minutos 20
#
# Costo aproximado: 1 worker n1-standard-1 en streaming (~USD 0,10–0,15 por hora) + Pub/Sub y
# streaming inserts de BigQuery (centavos para este volumen).
param(
    [Parameter(Mandatory = $true)][string]$Proyecto,
    [string]$Region = "southamerica-west1",
    [int]$Minutos = 20
)
$ErrorActionPreference = "Stop"
$job = "mineria-streaming-demo"
$bucket = "gs://$Proyecto-mineria-dataflow"
$sa = "sa-mineria-pipeline@$Proyecto.iam.gserviceaccount.com"
Remove-Item Env:PUBSUB_EMULATOR_HOST -ErrorAction SilentlyContinue

Write-Host "Lanzando $job en Dataflow ($Region)..."
uv run python -m pipeline.streaming_pipeline `
    --runner=DataflowRunner --project=$Proyecto --region=$Region --job_name=$job `
    --temp_location="$bucket/temp" --staging_location="$bucket/staging" `
    --service_account_email=$sa --max_num_workers=1 --machine_type=n1-standard-1 `
    --streaming --fuente=pubsub `
    --suscripcion="projects/$Proyecto/subscriptions/sensores-pipeline" `
    --topico_alertas="projects/$Proyecto/topics/alertas" `
    --salida=bigquery --proyecto_bq=$Proyecto --dataset=mineria `
    --save_main_session=false --setup_file=./setup.py

try {
    Write-Host "Simulando $Minutos minutos contra Pub/Sub real..."
    uv run python -m simulator.main --salida pubsub --proyecto $Proyecto --topico sensores `
        --duracion-min $Minutos
}
finally {
    Write-Host "Deteniendo el job (drain) para no seguir pagando..."
    $id = gcloud dataflow jobs list --project=$Proyecto --region=$Region --status=active `
        --filter="name=$job" --format="value(id)"
    if ($id) { gcloud dataflow jobs drain $id --project=$Proyecto --region=$Region }
    Write-Host "Verifica en la consola que no quede ningún job activo."
}
