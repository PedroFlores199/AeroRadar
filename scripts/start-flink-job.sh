set -eu
checkpoint="${RESTORE_CHECKPOINT:-}"
if [ -z "$checkpoint" ]; then
  checkpoint=$(find /checkpoints -mindepth 3 -maxdepth 3 -type f -name _metadata -printf '%T@ %p\n' | sort -nr | head -n 1 | cut -d' ' -f2-)
fi
if [ -n "$checkpoint" ]; then
  printf 'Restaurando AeroRadar desde el checkpoint retenido: %s\n' "$checkpoint"
  exec /docker-entrypoint.sh standalone-job --job-classname es.pedroflores.aero.flink.AirspaceJob --fromSavepoint "$checkpoint"
fi
exec /docker-entrypoint.sh standalone-job --job-classname es.pedroflores.aero.flink.AirspaceJob
