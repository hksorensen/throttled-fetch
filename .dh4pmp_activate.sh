#!/usr/bin/env bash
cd /Users/fvb832/Documents/dh4pmp/packages/throttled-fetch
conda activate throttled_fetch
if [ -f .dh4pmp_setup.sh ]; then
    bash .dh4pmp_setup.sh
fi
