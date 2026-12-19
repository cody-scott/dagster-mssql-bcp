#!/bin/bash
# Installs the Microsoft ODBC driver 18 and mssql-tools18 (sqlcmd, bcp) on Debian or Ubuntu.
set -euo pipefail

. /etc/os-release
KEYRING=/usr/share/keyrings/microsoft-prod.gpg

sudo apt-get update
sudo apt-get install -y curl gnupg

echo "Installing MSSQL drivers and tools for ${ID} ${VERSION_ID}"
curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | sudo gpg --dearmor --yes -o "${KEYRING}"
# Microsoft's prod.list already points at the keyring above via signed-by.
curl -fsSL "https://packages.microsoft.com/config/${ID}/${VERSION_ID}/prod.list" | sudo tee /etc/apt/sources.list.d/microsoft-prod.list

sudo apt-get update
sudo ACCEPT_EULA=Y apt-get install -y msodbcsql18 mssql-tools18 unixodbc-dev
