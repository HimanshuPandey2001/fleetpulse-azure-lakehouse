// ============================================================================
// infra/main.bicep
// Declarative Infrastructure-as-Code (IaC) for FleetPulse Azure Lakehouse:
//   - ADLS Gen2 (`isHnsEnabled: true`) + Medallion Containers + Lifecycle Tiering
//   - Azure Key Vault (RBAC-enabled, zero access policies)
//   - Azure Event Hubs Namespace + `eh-iot-telemetry` + ADLS Capture + Consumer Group
//   - Azure Data Factory v2 (System-Assigned Managed Identity)
//   - Azure Databricks Premium Workspace + Unity Catalog Access Connector
//   - Least-Privilege RBAC Role Assignments (Storage Blob Data Contributor,
//     Key Vault Secrets User, Azure Event Hubs Data Receiver)
// ============================================================================

@description('Deployment environment suffix (dev, uat, prod)')
@allowed([
  'dev'
  'uat'
  'prod'
])
param environmentName string = 'dev'

@description('Primary Azure region for all Lakehouse resources')
param location string = resourceGroup().location

@description('Short workload prefix')
param projectPrefix string = 'fleetpulse'

var uniqueSuffix = substring(uniqueString(resourceGroup().id), 0, 5)
var storageAccountName = toLower('st${projectPrefix}${environmentName}${uniqueSuffix}')
var keyVaultName = 'kv-${projectPrefix}-${environmentName}-${uniqueSuffix}'
var eventHubNamespaceName = 'ehns-${projectPrefix}-${environmentName}-${uniqueSuffix}'
var dataFactoryName = 'adf-${projectPrefix}-${environmentName}-${uniqueSuffix}'
var databricksWorkspaceName = 'dbw-${projectPrefix}-${environmentName}'
var databricksAccessConnectorName = 'dbac-${projectPrefix}-${environmentName}'
var managedResourceGroupId = subscriptionResourceId(
  'Microsoft.Resources/resourceGroups',
  'rg-${databricksWorkspaceName}-managed'
)

// Built-in Azure RBAC Role Definition GUIDs
var storageBlobDataContributorRole = subscriptionResourceId(
  'Microsoft.Authorization/roleDefinitions',
  'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
)
var keyVaultSecretsUserRole = subscriptionResourceId(
  'Microsoft.Authorization/roleDefinitions',
  '4633458b-17de-408a-b874-0445c86b69e6'
)
var eventHubsDataReceiverRole = subscriptionResourceId(
  'Microsoft.Authorization/roleDefinitions',
  'a638d3c7-ab3a-418d-83e6-5f17a39d4fde'
)

// 1. Azure Data Lake Storage Gen2 (Hierarchical Namespace Enabled)
resource adlsStorage 'Microsoft.Storage/storageAccounts@2023-01-01' = {
  name: storageAccountName
  location: location
  sku: {
    name: environmentName == 'prod' ? 'Standard_ZRS' : 'Standard_LRS'
  }
  kind: 'StorageV2'
  properties: {
    isHnsEnabled: true
    minimumTlsVersion: 'TLS1_2'
    allowBlobPublicAccess: false
    supportsHttpsTrafficOnly: true
    accessTier: 'Hot'
  }
}

resource blobServices 'Microsoft.Storage/storageAccounts/blobServices@2023-01-01' = {
  parent: adlsStorage
  name: 'default'
}

var medallionContainers = [
  'landing'
  'bronze'
  'silver'
  'gold'
  'checkpoints'
]

resource containers 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-01-01' = [
  for c in medallionContainers: {
    parent: blobServices
    name: c
    properties: {
      publicAccess: 'None'
    }
  }
]

// FinOps Cost Optimization: Auto-tier raw Bronze & Landing blobs to Cool/Archive
resource adlsLifecyclePolicy 'Microsoft.Storage/storageAccounts/managementPolicies@2023-01-01' = {
  parent: adlsStorage
  name: 'default'
  properties: {
    policy: {
      rules: [
        {
          enabled: true
          name: 'tier-raw-landing-and-bronze'
          type: 'Lifecycle'
          definition: {
            actions: {
              baseBlob: {
                tierToCool: {
                  daysAfterModificationGreaterThan: 30
                }
                tierToArchive: {
                  daysAfterModificationGreaterThan: 180
                }
              }
            }
            filters: {
              blobTypes: [
                'blockBlob'
              ]
              prefixMatch: [
                'landing/'
                'bronze/eh_capture/'
              ]
            }
          }
        }
      ]
    }
  }
}

// 2. Azure Key Vault (Modern Azure RBAC Authorization)
resource keyVault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: keyVaultName
  location: location
  properties: {
    sku: {
      family: 'A'
      name: 'standard'
    }
    tenantId: subscription().tenantId
    enableRbacAuthorization: true
    enableSoftDelete: true
    softDeleteRetentionInDays: 7
  }
}

// 3. Azure Event Hubs Namespace + Reefer IoT Stream + ADLS Capture
resource eventHubNamespace 'Microsoft.EventHub/namespaces@2022-10-01-preview' = {
  name: eventHubNamespaceName
  location: location
  sku: {
    name: 'Standard'
    tier: 'Standard'
    capacity: 1
  }
  properties: {
    isAutoInflateEnabled: true
    maximumThroughputUnits: 4
    minimumTlsVersion: '1.2'
  }
}

resource iotEventHub 'Microsoft.EventHub/namespaces/eventhubs@2022-10-01-preview' = {
  parent: eventHubNamespace
  name: 'eh-iot-telemetry'
  dependsOn: [
    containers
  ]
  properties: {
    messageRetentionInDays: 7
    partitionCount: 2
    captureDescription: {
      enabled: true
      encoding: 'Avro'
      intervalInSeconds: 300
      sizeLimitInBytes: 104857600
      skipEmptyArchives: true
      destination: {
        name: 'EventHubArchive.AzureBlockBlob'
        properties: {
          storageAccountResourceId: adlsStorage.id
          blobContainer: 'bronze'
          archiveNameFormat: 'eh_capture/{Namespace}/{EventHub}/partition={PartitionId}/{Year}/{Month}/{Day}/{Hour}_{Minute}_{Second}'
        }
      }
    }
  }
}

resource databricksConsumerGroup 'Microsoft.EventHub/namespaces/eventhubs/consumergroups@2022-10-01-preview' = {
  parent: iotEventHub
  name: 'cg-databricks-bronze'
  properties: {
    userMetadata: 'Structured Streaming Bronze micro-batch consumer group'
  }
}

// 4. Azure Data Factory v2 with System-Assigned Managed Identity
resource dataFactory 'Microsoft.DataFactory/factories@2018-06-01' = {
  name: dataFactoryName
  location: location
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    publicNetworkAccess: 'Enabled'
  }
}

// 5. Azure Databricks Premium Workspace + Unity Catalog Access Connector
resource databricksAccessConnector 'Microsoft.Databricks/accessConnectors@2023-05-01' = {
  name: databricksAccessConnectorName
  location: location
  identity: {
    type: 'SystemAssigned'
  }
  properties: {}
}

resource databricksWorkspace 'Microsoft.Databricks/workspaces@2023-02-01' = {
  name: databricksWorkspaceName
  location: location
  sku: {
    name: 'premium'
  }
  properties: {
    managedResourceGroupId: managedResourceGroupId
    parameters: {
      enableNoPublicIp: {
        value: true
      }
    }
  }
}

// 6. Least-Privilege RBAC Role Assignments (Passwordless Managed Identities)
resource adfBlobContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(adlsStorage.id, dataFactory.id, 'StorageBlobDataContributor')
  scope: adlsStorage
  properties: {
    roleDefinitionId: storageBlobDataContributorRole
    principalId: dataFactory.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource adfKeyVaultReader 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(keyVault.id, dataFactory.id, 'KeyVaultSecretsUser')
  scope: keyVault
  properties: {
    roleDefinitionId: keyVaultSecretsUserRole
    principalId: dataFactory.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource databricksBlobContributor 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(adlsStorage.id, databricksAccessConnector.id, 'StorageBlobDataContributor')
  scope: adlsStorage
  properties: {
    roleDefinitionId: storageBlobDataContributorRole
    principalId: databricksAccessConnector.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

resource databricksEventHubReceiver 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  name: guid(eventHubNamespace.id, databricksAccessConnector.id, 'EventHubsDataReceiver')
  scope: eventHubNamespace
  properties: {
    roleDefinitionId: eventHubsDataReceiverRole
    principalId: databricksAccessConnector.identity.principalId
    principalType: 'ServicePrincipal'
  }
}

output adlsAccountName string = adlsStorage.name
output adlsDfsEndpoint string = adlsStorage.properties.primaryEndpoints.dfs
output keyVaultUri string = keyVault.properties.vaultUri
output dataFactoryName string = dataFactory.name
output eventHubNamespace string = eventHubNamespace.name
output databricksWorkspaceUrl string = databricksWorkspace.properties.workspaceUrl
