#!/usr/bin/env bash
# FR-7. Usage: scripts/reconcile.sh            (strict: expects consumers drained)
#              RECON_EXPECT_QUIESCED=false scripts/reconcile.sh   (while a run is in progress)
cd "$(dirname "$0")/.."
exec docker compose --profile tools run --rm --build reconciliation
