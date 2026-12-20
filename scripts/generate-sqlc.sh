#!/bin/sh
set -eu

mkdir -p .bin
go build -o .bin/sqlc-gen-zombiezen github.com/delaneyj/toolbelt/sqlc-gen-zombiezen
go run github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1 generate
