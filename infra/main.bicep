targetScope = 'resourceGroup'

@description('Región de todos los recursos; debe tener Databricks serverless y almacenamiento por defecto')
param ubicacion string = resourceGroup().location

@description('Prefijo corto para los nombres de los recursos')
@maxLength(8)
param prefijo string = 'lima'

@description('Crea el job de Container Apps que corre el simulador')
param desplegarSimulador bool = false

@description('Imagen pública del simulador, por ejemplo ghcr.io/<usuario>/lima-transit-simulador:latest')
param imagenSimulador string = ''

@description('Minutos que corre el simulador en cada ventana')
@minValue(1)
@maxValue(120)
param duracionMinutos int = 60

@description('Buses simulados por corredor')
@minValue(1)
@maxValue(30)
param busesPorCorredor int = 7

var sufijo = uniqueString(resourceGroup().id)
var nombreTopico = 'posiciones-buses'

resource namespace 'Microsoft.EventHub/namespaces@2026-01-01' = {
  name: 'ehns-${prefijo}-${sufijo}'
  location: ubicacion
  sku: {
    name: 'Standard'
    tier: 'Standard'
    capacity: 1
  }
}

resource topico 'Microsoft.EventHub/namespaces/eventhubs@2026-01-01' = {
  parent: namespace
  name: nombreTopico
  properties: {
    partitionCount: 2
    messageRetentionInDays: 1
  }
}

resource grupoDatabricks 'Microsoft.EventHub/namespaces/eventhubs/consumergroups@2026-01-01' = {
  parent: topico
  name: 'databricks'
}

resource reglaEnvio 'Microsoft.EventHub/namespaces/eventhubs/authorizationRules@2026-01-01' = {
  parent: topico
  name: 'simulador-envio'
  properties: {
    rights: [
      'Send'
    ]
  }
}

resource reglaEscucha 'Microsoft.EventHub/namespaces/eventhubs/authorizationRules@2026-01-01' = {
  parent: topico
  name: 'databricks-escucha'
  properties: {
    rights: [
      'Listen'
    ]
  }
}

resource databricks 'Microsoft.Databricks/workspaces@2026-01-01' = {
  name: 'dbw-${prefijo}-transit'
  location: ubicacion
  sku: {
    name: 'premium'
  }
  properties: {
    computeMode: 'Serverless'
  }
}

resource registros 'Microsoft.OperationalInsights/workspaces@2022-10-01' = if (desplegarSimulador) {
  name: 'log-${prefijo}-${sufijo}'
  location: ubicacion
  properties: {
    sku: {
      name: 'PerGB2018'
    }
    retentionInDays: 30
  }
}

resource entorno 'Microsoft.App/managedEnvironments@2026-01-01' = if (desplegarSimulador) {
  name: 'cae-${prefijo}-transit'
  location: ubicacion
  properties: {
    appLogsConfiguration: {
      destination: 'log-analytics'
      logAnalyticsConfiguration: {
        customerId: registros!.properties.customerId
        sharedKey: registros!.listKeys().primarySharedKey
      }
    }
    workloadProfiles: [
      {
        name: 'Consumption'
        workloadProfileType: 'Consumption'
      }
    ]
  }
}

resource simulador 'Microsoft.App/jobs@2026-01-01' = if (desplegarSimulador) {
  name: 'job-${prefijo}-simulador'
  location: ubicacion
  properties: {
    environmentId: entorno!.id
    workloadProfileName: 'Consumption'
    configuration: {
      triggerType: 'Manual'
      replicaTimeout: (duracionMinutos + 10) * 60
      replicaRetryLimit: 0
      manualTriggerConfig: {
        parallelism: 1
        replicaCompletionCount: 1
      }
      secrets: [
        {
          name: 'conexion-envio'
          value: reglaEnvio.listKeys().primaryConnectionString
        }
      ]
    }
    template: {
      containers: [
        {
          name: 'simulador'
          image: imagenSimulador
          resources: {
            cpu: json('0.25')
            memory: '0.5Gi'
          }
          env: [
            {
              name: 'DESTINO'
              value: 'kafka'
            }
            {
              name: 'EVENTHUB_CONNECTION_STRING'
              secretRef: 'conexion-envio'
            }
            {
              name: 'EVENTHUB_TOPICO'
              value: nombreTopico
            }
            {
              name: 'DURACION_MIN'
              value: string(duracionMinutos)
            }
            {
              name: 'BUSES_POR_CORREDOR'
              value: string(busesPorCorredor)
            }
          ]
        }
      ]
    }
  }
}

output workspaceUrl string = databricks.properties.workspaceUrl
output ehNamespace string = namespace.name
output ehTopico string = topico.name
output reglaEscucha string = reglaEscucha.name
output reglaEnvio string = reglaEnvio.name
output grupoConsumidor string = grupoDatabricks.name
output jobSimulador string = desplegarSimulador ? simulador!.name : ''
