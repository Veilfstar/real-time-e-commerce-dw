#!/bin/sh
set -eu

source_dir=$1
classes=$(mktemp -d)
trap 'rm -rf -- "$classes"' EXIT
javac -source 8 -target 8 -proc:none -cp 'libs/alert-server/*:libs/master-server/*' \
    -d "$classes" "$source_dir/PluginParamsTransfer.java"
for service in alert-server api-server master-server worker-server; do
    archive="libs/$service/dolphinscheduler-spi-3.2.2.jar"
    test -f "$archive"
    jar uf "$archive" -C "$classes" org/apache/dolphinscheduler/spi/params
done
