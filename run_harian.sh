#!/bin/bash
# Jalankan pipeline harian (dipanggil oleh scheduler: cron di Mac/Linux).
# Exit code != 0 berarti ada langkah yang gagal (detail di ops.run_log dan ops.alerts).
cd "$(dirname "$0")"
mkdir -p logs
echo "=== $(date '+%Y-%m-%d %H:%M:%S') mulai ===" >> logs/pipeline.log
.venv/bin/python pipeline.py >> logs/pipeline.log 2>&1
STATUS=$?
echo "=== $(date '+%Y-%m-%d %H:%M:%S') selesai, exit code $STATUS ===" >> logs/pipeline.log
exit $STATUS
