#!/bin/sh
set -eu
echo "Use unique Idempotency-Key values and run concurrent POST /api/v1/orders requests."
echo "Afterward verify available_quantity >= 0 and successful orders <= initial stock."
