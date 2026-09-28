<#
.SYNOPSIS
PowerShell automation script for UPI Transaction Lakehouse Pipeline
Targets: up, down, seed, run-dag, backfill, test, bench, lint, status
#>

param (
    [Parameter(Position=0, Mandatory=$true)]
    [ValidateSet("up", "down", "seed", "run-dag", "backfill", "test", "bench", "lint", "status")]
    [string]$Target
)

$ErrorActionPreference = "Stop"

$dockerBin = "C:\Users\athar\AppData\Local\Programs\DockerDesktop\resources\bin"
if ($env:Path -notlike "*$dockerBin*") {
    $env:Path = "$dockerBin;$env:Path"
}

switch ($Target) {
    "up" {
        Write-Host "Bringing up Lakehouse stack via Docker Compose..." -ForegroundColor Green
        docker compose up -d
        Write-Host "Services started. Use '.\scripts\run.ps1 status' to check health." -ForegroundColor Cyan
    }
    "down" {
        Write-Host "Tearing down Lakehouse stack..." -ForegroundColor Yellow
        docker compose down -v
    }
    "status" {
        docker compose ps
    }
    "seed" {
        Write-Host "Seeding OLTP PostgreSQL database..." -ForegroundColor Green
        docker compose exec airflow-scheduler python src/seeder.py
    }
    "run-dag" {
        Write-Host "Unpausing and triggering DAG upi_daily_lakehouse..." -ForegroundColor Green
        docker compose exec airflow-scheduler airflow dags unpause upi_daily_lakehouse
        docker compose exec airflow-scheduler airflow dags trigger upi_daily_lakehouse
    }
    "backfill" {
        Write-Host "Backfilling DAG upi_daily_lakehouse (2026-09-01 to 2026-09-03)..." -ForegroundColor Green
        docker compose exec airflow-scheduler airflow dags backfill upi_daily_lakehouse --start-date 2026-09-01 --end-date 2026-09-03 --reset-dagruns --yes
    }
    "test" {
        Write-Host "Running pytest suite inside Airflow container..." -ForegroundColor Green
        docker compose exec airflow-scheduler pytest tests/ -v
    }
    "bench" {
        Write-Host "Executing partition pruning benchmark inside Airflow container..." -ForegroundColor Green
        docker compose exec airflow-scheduler python benchmarks/partition_pruning.py
    }
    "lint" {
        Write-Host "Running ruff linter inside Airflow container..." -ForegroundColor Green
        docker compose exec airflow-scheduler ruff check .
    }
}
