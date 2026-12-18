# ==============================================================================
# infra/deploy_azure.ps1
# Deploys the FleetPulse Azure Lakehouse into an isolated Resource Group using
# Azure CLI + Bicep. Run `az group delete` after testing for ₹0 ongoing charges!
# ==============================================================================

param(
    [string]$ResourceGroup = "rg-fleetpulse-lakehouse-dev",
    [string]$Location      = "centralindia"
)

$ErrorActionPreference = "Stop"

Write-Host "1. Verifying Azure CLI login session..."
az account show --output table

Write-Host "2. Creating Resource Group '$ResourceGroup' in '$Location'..."
az group create --name $ResourceGroup --location $Location --output table

Write-Host "3. Validating Bicep template (what-if preview)..."
az deployment group what-if `
    --resource-group $ResourceGroup `
    --template-file "$PSScriptRoot/main.bicep" `
    --parameters "$PSScriptRoot/parameters.dev.json"

Write-Host "4. Provisioning ADLS Gen2, Key Vault, Event Hubs, ADF & Databricks..."
az deployment group create `
    --resource-group $ResourceGroup `
    --template-file "$PSScriptRoot/main.bicep" `
    --parameters "$PSScriptRoot/parameters.dev.json" `
    --output json

Write-Host ""
Write-Host "Deployment complete! IMPORTANT COST SAFETY COMMAND:"
Write-Host "When you finish practicing in the Azure Portal, delete everything in 1 command:"
Write-Host "  az group delete --name $ResourceGroup --yes --no-wait"
