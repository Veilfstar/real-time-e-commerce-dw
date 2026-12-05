#!/bin/bash
set -euo pipefail

tenant=${ECOMMERCE_BACKUP_TENANT:?}
if [[ ! "$tenant" =~ ^[a-z_][a-z0-9_-]{0,30}$ ]]; then
    echo 'Invalid backup tenant system user' >&2
    exit 1
fi
if ! id "$tenant" >/dev/null 2>&1; then
    useradd --create-home "$tenant"
fi
install -d -m 0700 -o "$tenant" -g "$(id -gn "$tenant")" "$ECOMMERCE_BACKUP_DIR"

state=/var/lib/ecommerce-scheduler
if [[ ! -f "$state/dolphinscheduler.mv.db" ]]; then
    staging=$(mktemp -d "$state/init.XXXXXXXX")
    "$JAVA_HOME/bin/java" -Xmx128m -cp 'libs/master-server/*' org.h2.tools.RunScript \
        -url "jdbc:h2:file:$staging/dolphinscheduler;MODE=MySQL;DATABASE_TO_LOWER=true" \
        -user sa -script conf/sql/dolphinscheduler_h2.sql
    mv "$staging/dolphinscheduler.mv.db" "$state/dolphinscheduler.mv.db"
    rmdir "$staging"
fi

exec /bin/bash ./bin/start.sh
