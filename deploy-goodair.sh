#!/bin/bash
# ============================================================
# GOODAIR — Déploiement Azure COMPLET ET PROPRE
# Coût estimé : ~10-15€/mois
#
# Services :
#   - Azure Database for PostgreSQL Flexible (~7€/mois)
#   - Azure Functions Python (~0€ plan consommation)
#   - Azure Storage Gen2 bronze/silver/gold (~1€/mois)
#   - Azure Key Vault (~1€/mois)
#   - Application Insights (gratuit)
# ============================================================

set -e

echo "🚀 Déploiement GoodAir Azure..."
echo "💰 Coût estimé : ~10-15€/mois"
echo ""

# ============================================================
# CONFIGURATION
# ============================================================
RESOURCE_GROUP="goodair-rg"
LOCATION="francecentral"
STORAGE_ACCOUNT="goodair61479"
KEYVAULT_NAME="goodair-kv-74578"
FUNCTIONS_NAME="goodair-etl-$(shuf -i 10000-99999 -n 1)"
POSTGRES_SERVER="goodair-pg-26074"
POSTGRES_DB="goodairdb"
POSTGRES_USER="goodairadmin"
POSTGRES_PASSWORD="POSTGRES_PASSWORD_HERE"

AQICN_KEY="AQICN_TOKEN_HERE"
OPENWEATHER_KEY="OWM_API_KEY_HERE"

# ============================================================
# ÉTAPE 1 — Connexion Azure
# ============================================================
echo "📋 Étape 1 : Connexion Azure..."
SUBSCRIPTION_ID=$(az account show --query id -o tsv)
echo "✅ Connecté — Subscription: $SUBSCRIPTION_ID"

# ============================================================
# ÉTAPE 2 — Resource Group
# ============================================================
echo ""
echo "📋 Étape 2 : Resource Group..."
az group create \
  --name $RESOURCE_GROUP \
  --location $LOCATION
echo "✅ Resource Group: $RESOURCE_GROUP"

# ============================================================
# ÉTAPE 3 — Data Lake Storage Gen2
# ============================================================
echo ""
echo "📋 Étape 3 : Data Lake Storage Gen2..."
az storage account create \
  --name $STORAGE_ACCOUNT \
  --resource-group $RESOURCE_GROUP \
  --location $LOCATION \
  --sku Standard_LRS \
  --kind StorageV2 \
  --enable-hierarchical-namespace true \
  --allow-blob-public-access false

STORAGE_CONNECTION=$(az storage account show-connection-string \
  --name $STORAGE_ACCOUNT \
  --resource-group $RESOURCE_GROUP \
  --query connectionString -o tsv)

echo "✅ Conteneurs déjà créés manuellement"
echo "✅ Data Lake: $STORAGE_ACCOUNT (bronze/silver/gold)"

# ============================================================
# ÉTAPE 4 — PostgreSQL Flexible Server
# ============================================================
echo ""
echo "📋 Étape 4 : PostgreSQL Flexible Server..."
if az postgres flexible-server show --name $POSTGRES_SERVER --resource-group $RESOURCE_GROUP &>/dev/null; then
    echo "✅ PostgreSQL déjà existant: $POSTGRES_HOST"
else
    az postgres flexible-server create \
      --name $POSTGRES_SERVER \
      --resource-group $RESOURCE_GROUP \
      --location $LOCATION \
      --admin-user $POSTGRES_USER \
      --admin-password "$POSTGRES_PASSWORD" \
      --sku-name Standard_B1ms \
      --tier Burstable \
      --storage-size 32 \
      --version 15 \
      --yes

    az postgres flexible-server db create \
      --resource-group $RESOURCE_GROUP \
      --server-name $POSTGRES_SERVER \
      --database-name $POSTGRES_DB

    az postgres flexible-server firewall-rule create \
      --resource-group $RESOURCE_GROUP \
      --name $POSTGRES_SERVER \
      --rule-name AllowAzureServices \
      --start-ip-address 0.0.0.0 \
      --end-ip-address 0.0.0.0
fi
POSTGRES_HOST="$POSTGRES_SERVER.postgres.database.azure.com"
echo "✅ PostgreSQL: $POSTGRES_HOST"

# ============================================================
# ÉTAPE 5 — Key Vault
# ============================================================
echo ""
echo "📋 Étape 5 : Key Vault..."
if az keyvault show --name $KEYVAULT_NAME --resource-group $RESOURCE_GROUP &>/dev/null; then
    echo "✅ Key Vault déjà existant: $KEYVAULT_NAME"
else
    az keyvault create \
      --name $KEYVAULT_NAME \
      --resource-group $RESOURCE_GROUP \
      --location $LOCATION \
      --sku standard
fi

az keyvault secret set --vault-name $KEYVAULT_NAME --name "AQICN-TOKEN"       --value "$AQICN_KEY"
az keyvault secret set --vault-name $KEYVAULT_NAME --name "OWM-API-KEY"        --value "$OPENWEATHER_KEY"
az keyvault secret set --vault-name $KEYVAULT_NAME --name "POSTGRES-HOST"      --value "$POSTGRES_HOST"
az keyvault secret set --vault-name $KEYVAULT_NAME --name "POSTGRES-DB"        --value "$POSTGRES_DB"
az keyvault secret set --vault-name $KEYVAULT_NAME --name "POSTGRES-USER"      --value "$POSTGRES_USER"
az keyvault secret set --vault-name $KEYVAULT_NAME --name "POSTGRES-PASSWORD"  --value "$POSTGRES_PASSWORD"
az keyvault secret set --vault-name $KEYVAULT_NAME --name "STORAGE-CONNECTION" --value "$STORAGE_CONNECTION"
echo "✅ Key Vault: $KEYVAULT_NAME (7 secrets)"

# ============================================================
# ÉTAPE 6 — Azure Functions
# ============================================================
echo ""
echo "📋 Étape 6 : Azure Functions..."
az functionapp create \
  --name $FUNCTIONS_NAME \
  --resource-group $RESOURCE_GROUP \
  --consumption-plan-location $LOCATION \
  --runtime python \
  --runtime-version 3.11 \
  --functions-version 4 \
  --os-type linux \
  --storage-account $STORAGE_ACCOUNT

az functionapp config appsettings set \
  --name $FUNCTIONS_NAME \
  --resource-group $RESOURCE_GROUP \
  --settings \
    "AQICN_TOKEN=$AQICN_KEY" \
    "OWM_API_KEY=$OPENWEATHER_KEY" \
    "POSTGRES_HOST=$POSTGRES_HOST" \
    "POSTGRES_PORT=5432" \
    "POSTGRES_DB=$POSTGRES_DB" \
    "POSTGRES_USER=${POSTGRES_USER}" \
    "POSTGRES_PASSWORD=$POSTGRES_PASSWORD" \
    "AZURE_STORAGE_CONNECTION_STRING=$STORAGE_CONNECTION"

az monitor app-insights component create \
  --app $FUNCTIONS_NAME \
  --location $LOCATION \
  --resource-group $RESOURCE_GROUP \
  --kind web 2>/dev/null || true

echo "✅ Azure Functions: $FUNCTIONS_NAME"

# ============================================================
# RÉSUMÉ FINAL
# ============================================================
echo ""
echo "============================================================"
echo "✅ DÉPLOIEMENT GOODAIR TERMINÉ !"
echo "============================================================"
echo ""
echo "📦 RESSOURCES CRÉÉES :"
echo "  Resource Group  : $RESOURCE_GROUP"
echo "  Data Lake       : $STORAGE_ACCOUNT (bronze/silver/gold)"
echo "  PostgreSQL      : $POSTGRES_HOST"
echo "  Key Vault       : $KEYVAULT_NAME"
echo "  Azure Functions : $FUNCTIONS_NAME"
echo ""
echo "🔑 CONNEXION POSTGRESQL :"
echo "  Host     : $POSTGRES_HOST"
echo "  Port     : 5432"
echo "  Database : $POSTGRES_DB"
echo "  User     : $POSTGRES_USER"
echo "  Password : $POSTGRES_PASSWORD"
echo ""
echo "💰 COÛT ESTIMÉ : ~10-15€/mois"
echo ""
echo "📋 PROCHAINES ÉTAPES :"
echo "  1. Exécuter init_database.sql sur $POSTGRES_HOST"
echo "  2. Mettre à jour local.settings.json avec POSTGRES_HOST=$POSTGRES_HOST"
echo "  3. Déployer le code :"
echo "     func azure functionapp publish $FUNCTIONS_NAME"
echo "============================================================"