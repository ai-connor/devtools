// Strands Factory on Azure: Container Apps (agent + sandbox), Blob Storage, Cosmos DB, Key Vault.
//
//   az group create -n strandly-rg -l eastus2
//   az deployment group create -g strandly-rg -f deploy/azure/main.bicep \
//     -p agentImage=<acr>.azurecr.io/strandly-agent:latest sandboxImage=<acr>.azurecr.io/strandly-sandbox:latest \
//        registryServer=<acr>.azurecr.io runtimeToken=$(openssl rand -hex 32) sandboxToken=$(openssl rand -hex 32) \
//        configJson=@config.json
//
// `configJson` is the same JSON object a Secrets Manager config secret holds (model keys, GitHub token,
// ...). It is stored in Key Vault and merged under the process environment at start-up.

targetScope = 'resourceGroup'

@description('Prefix for resource names (3-12 lowercase letters or digits).')
@minLength(3)
@maxLength(12)
param name string = 'strandly'
param location string = resourceGroup().location
param agentImage string
param sandboxImage string
@description('Container registry host the images are pulled from, e.g. myacr.azurecr.io. The identity gets AcrPull when registryId is set.')
param registryServer string
@description('Resource id of the registry, to grant the app identity AcrPull. Leave empty if the registry is public or already granted.')
param registryId string = ''
@secure()
param runtimeToken string
@secure()
param sandboxToken string
@secure()
@description('JSON object of config keys (STRANDLY_GITHUB_TOKEN, ANTHROPIC_API_KEY, ...).')
param configJson string = '{}'
@description('Harness model string, e.g. anthropic/claude-sonnet-5-5 or openai/<azure-openai-deployment>.')
param model string = 'anthropic/claude-sonnet-5-5'
param tables array = [
  'strandly-run-ledger'
  'strandly-work-products'
  'strandly-session-titles'
  'strandly-schedules'
]

var suffix = uniqueString(resourceGroup().id)
var storageName = take('${name}${suffix}', 24)
var vaultName = take('${name}-kv-${suffix}', 24)
var cosmosName = take('${name}-cosmos-${suffix}', 44)
var sessionContainer = 'strandly-sessions'

resource identity 'Microsoft.ManagedIdentity/userAssignedIdentities@2023-01-31' = {
  name: '${name}-id'
  location: location
}

resource logs 'Microsoft.OperationalInsights/workspaces@2023-09-01' = {
  name: '${name}-logs'
  location: location
  properties: { sku: { name: 'PerGB2018' }, retentionInDays: 30 }
}

resource env 'Microsoft.App/managedEnvironments@2024-03-01' = {
  name: '${name}-env'
  location: location
  properties: {
    appLogsConfiguration: {
      destination: 'log-analytics'
      logAnalyticsConfiguration: {
        customerId: logs.properties.customerId
        sharedKey: logs.listKeys().primarySharedKey
      }
    }
  }
}

// ---- state ------------------------------------------------------------------------------------

resource storage 'Microsoft.Storage/storageAccounts@2023-05-01' = {
  name: storageName
  location: location
  sku: { name: 'Standard_LRS' }
  kind: 'StorageV2'
  properties: { minimumTlsVersion: 'TLS1_2', allowBlobPublicAccess: false, supportsHttpsTrafficOnly: true }
}

resource blobService 'Microsoft.Storage/storageAccounts/blobServices@2023-05-01' = {
  parent: storage
  name: 'default'
}

resource sessions 'Microsoft.Storage/storageAccounts/blobServices/containers@2023-05-01' = {
  parent: blobService
  name: sessionContainer
}

resource fileService 'Microsoft.Storage/storageAccounts/fileServices@2023-05-01' = {
  parent: storage
  name: 'default'
}

resource workspaceShare 'Microsoft.Storage/storageAccounts/fileServices/shares@2023-05-01' = {
  parent: fileService
  name: 'sandbox-workspace'
  properties: { shareQuota: 100 }
}

resource cosmos 'Microsoft.DocumentDB/databaseAccounts@2024-05-15' = {
  name: cosmosName
  location: location
  kind: 'GlobalDocumentDB'
  properties: {
    databaseAccountOfferType: 'Standard'
    locations: [ { locationName: location, failoverPriority: 0 } ]
    capabilities: [ { name: 'EnableServerless' } ]
    consistencyPolicy: { defaultConsistencyLevel: 'Session' }
    disableLocalAuth: true
  }
}

resource cosmosDb 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases@2024-05-15' = {
  parent: cosmos
  name: 'strandly'
  properties: { resource: { id: 'strandly' } }
}

resource cosmosTables 'Microsoft.DocumentDB/databaseAccounts/sqlDatabases/containers@2024-05-15' = [for t in tables: {
  parent: cosmosDb
  name: t
  properties: {
    resource: {
      id: t
      partitionKey: { paths: [ '/pk' ], kind: 'Hash' }
    }
  }
}]

resource vault 'Microsoft.KeyVault/vaults@2023-07-01' = {
  name: vaultName
  location: location
  properties: {
    tenantId: subscription().tenantId
    sku: { family: 'A', name: 'standard' }
    enableRbacAuthorization: true
    enableSoftDelete: true
  }
}

resource configSecret 'Microsoft.KeyVault/vaults/secrets@2023-07-01' = {
  parent: vault
  name: 'strandly-config'
  properties: { value: configJson }
}

// ---- access: the apps' identity holds only what each store needs ----------------------------

var roleKeyVaultSecretsUser = '4633458b-17de-408a-b874-0445c86b69e6'
var roleBlobDataContributor = 'ba92f5b4-2d11-453d-a403-e96b0029c9fe'
var roleAcrPull = '7f951dda-4ed3-4680-a7ca-43fe172d538d'
var cosmosDataContributor = '00000000-0000-0000-0000-000000000002'

resource kvAccess 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: vault
  name: guid(vault.id, identity.id, roleKeyVaultSecretsUser)
  properties: {
    principalId: identity.properties.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleKeyVaultSecretsUser)
  }
}

resource blobAccess 'Microsoft.Authorization/roleAssignments@2022-04-01' = {
  scope: storage
  name: guid(storage.id, identity.id, roleBlobDataContributor)
  properties: {
    principalId: identity.properties.principalId
    principalType: 'ServicePrincipal'
    roleDefinitionId: subscriptionResourceId('Microsoft.Authorization/roleDefinitions', roleBlobDataContributor)
  }
}

resource cosmosAccess 'Microsoft.DocumentDB/databaseAccounts/sqlRoleAssignments@2024-05-15' = {
  parent: cosmos
  name: guid(cosmos.id, identity.id, cosmosDataContributor)
  properties: {
    principalId: identity.properties.principalId
    roleDefinitionId: '${cosmos.id}/sqlRoleDefinitions/${cosmosDataContributor}'
    scope: cosmos.id
  }
}

module acrPull 'acr-pull.bicep' = if (!empty(registryId)) {
  name: 'acr-pull'
  params: { registryId: registryId, principalId: identity.properties.principalId, roleId: roleAcrPull }
}

// ---- compute ---------------------------------------------------------------------------------

resource workspaceStorage 'Microsoft.App/managedEnvironments/storages@2024-03-01' = {
  parent: env
  name: 'workspace'
  properties: {
    azureFile: {
      accountName: storage.name
      accountKey: storage.listKeys().keys[0].value
      shareName: workspaceShare.name
      accessMode: 'ReadWrite'
    }
  }
}

var registries = empty(registryServer) ? [] : [ { server: registryServer, identity: identity.id } ]

// The sandbox runs the model's commands. Internal ingress only: reachable from the agent, not the internet.
resource sandboxApp 'Microsoft.App/containerApps@2024-03-01' = {
  name: '${name}-sandbox'
  location: location
  identity: { type: 'UserAssigned', userAssignedIdentities: { '${identity.id}': {} } }
  properties: {
    managedEnvironmentId: env.id
    configuration: {
      ingress: { external: false, targetPort: 8080, transport: 'http' }
      registries: registries
      secrets: [ { name: 'sandbox-token', value: sandboxToken } ]
    }
    template: {
      containers: [ {
        name: 'sandbox'
        image: sandboxImage
        resources: { cpu: json('2.0'), memory: '4Gi' }
        env: [ { name: 'STRANDLY_SANDBOX_TOKEN', secretRef: 'sandbox-token' } ]
        volumeMounts: [ { volumeName: 'workspace', mountPath: '/mnt/workspace' } ]
      } ]
      // One replica: sessions are directories on the share, and the reaper expects to own it.
      scale: { minReplicas: 1, maxReplicas: 1 }
      volumes: [ { name: 'workspace', storageType: 'AzureFile', storageName: workspaceStorage.name } ]
    }
  }
  dependsOn: [ acrPull ]
}

resource agentApp 'Microsoft.App/containerApps@2024-03-01' = {
  name: '${name}-agent'
  location: location
  identity: { type: 'UserAssigned', userAssignedIdentities: { '${identity.id}': {} } }
  properties: {
    managedEnvironmentId: env.id
    configuration: {
      // External so the portal, CLI, Slack and GitHub ingress can call it; every route but /ping
      // needs the bearer token (platform/auth.py).
      ingress: { external: true, targetPort: 8080, transport: 'http' }
      registries: registries
      secrets: [
        { name: 'runtime-token', value: runtimeToken }
        { name: 'sandbox-token', value: sandboxToken }
      ]
    }
    template: {
      containers: [ {
        name: 'agent'
        image: agentImage
        resources: { cpu: json('1.0'), memory: '2Gi' }
        env: [
          { name: 'STRANDLY_PLATFORM', value: 'azure' }
          { name: 'AZURE_CLIENT_ID', value: identity.properties.clientId }
          { name: 'STRANDLY_KEY_VAULT_URL', value: vault.properties.vaultUri }
          { name: 'STRANDLY_AZURE_STORAGE_ACCOUNT_URL', value: storage.properties.primaryEndpoints.blob }
          { name: 'STRANDLY_SESSION_BUCKET', value: sessionContainer }
          { name: 'STRANDLY_COSMOS_ENDPOINT', value: cosmos.properties.documentEndpoint }
          { name: 'STRANDLY_COSMOS_DATABASE', value: 'strandly' }
          { name: 'STRANDLY_RUN_LEDGER_TABLE', value: 'strandly-run-ledger' }
          { name: 'STRANDLY_WORK_PRODUCT_TABLE', value: 'strandly-work-products' }
          { name: 'STRANDLY_SCHEDULES_TABLE', value: 'strandly-schedules' }
          { name: 'STRANDLY_RUNTIME_ARN', value: 'https://${name}-agent.${env.properties.defaultDomain}' }
          { name: 'STRANDLY_SANDBOX_URL', value: 'https://${sandboxApp.properties.configuration.ingress.fqdn}' }
          { name: 'STRANDLY_SANDBOX_TOKEN', secretRef: 'sandbox-token' }
          { name: 'STRANDLY_RUNTIME_TOKEN', secretRef: 'runtime-token' }
          { name: 'STRANDLY_MODEL', value: model }
        ]
        probes: [ { type: 'Liveness', httpGet: { path: '/ping', port: 8080 }, periodSeconds: 20 } ]
      } ]
      scale: { minReplicas: 1, maxReplicas: 3, rules: [ { name: 'http', http: { metadata: { concurrentRequests: '10' } } } ] }
    }
  }
  dependsOn: [ kvAccess, blobAccess, cosmosAccess, acrPull ]
}

// The scheduler: there is no EventBridge Scheduler here, so a Container Apps Job on a one-minute cron
// runs one tick (ops/schedules/tick.py) that fires the jobs that are due from the Cosmos jobs table,
// through the agent's own HTTP API. Fires are at about one-minute granularity.
@description('Run the scheduler job (fires scheduled jobs every minute).')
param schedulerEnabled bool = true

resource schedulerJob 'Microsoft.App/jobs@2024-03-01' = if (schedulerEnabled) {
  name: '${name}-scheduler'
  location: location
  identity: { type: 'UserAssigned', userAssignedIdentities: { '${identity.id}': {} } }
  properties: {
    environmentId: env.id
    configuration: {
      triggerType: 'Schedule'
      replicaTimeout: 120
      replicaRetryLimit: 0
      scheduleTriggerConfig: { cronExpression: '* * * * *', parallelism: 1, replicaCompletionCount: 1 }
      registries: registries
      secrets: [ { name: 'runtime-token', value: runtimeToken } ]
    }
    template: {
      containers: [ {
        name: 'scheduler'
        image: agentImage
        command: [ 'python', '-m', 'strandly.ops.schedules.tick', '--once' ]
        resources: { cpu: json('0.5'), memory: '1Gi' }
        env: [
          { name: 'STRANDLY_PLATFORM', value: 'azure' }
          { name: 'AZURE_CLIENT_ID', value: identity.properties.clientId }
          { name: 'STRANDLY_KEY_VAULT_URL', value: vault.properties.vaultUri }
          { name: 'STRANDLY_COSMOS_ENDPOINT', value: cosmos.properties.documentEndpoint }
          { name: 'STRANDLY_COSMOS_DATABASE', value: 'strandly' }
          { name: 'STRANDLY_SCHEDULES_TABLE', value: 'strandly-schedules' }
          { name: 'STRANDLY_RUNTIME_ARN', value: 'https://${agentApp.properties.configuration.ingress.fqdn}' }
          { name: 'STRANDLY_RUNTIME_TOKEN', secretRef: 'runtime-token' }
        ]
      } ]
    }
  }
  dependsOn: [ kvAccess, cosmosAccess, acrPull ]
}

output agentUrl string = 'https://${agentApp.properties.configuration.ingress.fqdn}'
output keyVaultUrl string = vault.properties.vaultUri
output storageAccount string = storage.name
output cosmosEndpoint string = cosmos.properties.documentEndpoint
