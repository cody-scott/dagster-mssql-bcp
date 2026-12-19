#!/bin/bash

READY=0
for i in $(seq 1 60); do
	if DBSTATUS=$(/opt/mssql-tools18/bin/sqlcmd -C -h -1 -S $TARGET_DB__HOST,$TARGET_DB__PORT -U $TARGET_DB__USERNAME -P $TARGET_DB__PASSWORD -Q "SET NOCOUNT ON; Select SUM(state) from sys.databases" 2>/dev/null); then
		DBSTATUS="${DBSTATUS//[[:space:]]/}"
		if [[ "$DBSTATUS" == "0" ]]; then
			READY=1
			break
		fi
	fi
	sleep 1
done

if [[ $READY -ne 1 ]]; then
	echo "SQL Server took more than 60 seconds to start up or one or more databases are not in an ONLINE state"
	exit 1
fi

echo "Database is up and running"

/opt/mssql-tools18/bin/sqlcmd -C -S $TARGET_DB__HOST,$TARGET_DB__PORT -U $TARGET_DB__USERNAME -P $TARGET_DB__PASSWORD -Q "CREATE DATABASE staging"
/opt/mssql-tools18/bin/sqlcmd -C -S $TARGET_DB__HOST,$TARGET_DB__PORT -U $TARGET_DB__USERNAME -P $TARGET_DB__PASSWORD -Q "CREATE DATABASE $TARGET_DB__DATABASE"
