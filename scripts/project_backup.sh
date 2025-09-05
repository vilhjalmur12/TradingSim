#!/bin/bash

# Usage: ./backup.sh /path/to/source /path/to/destination exclude_folder_name

SRC="$1"
DEST="$2"
EXCLUDE="$3"

if [ -z "$SRC" ] || [ -z "$DEST" ] || [ -z "$EXCLUDE" ]; then
    echo "Usage: $0 <source_dir> <backup_dir> <exclude_folder>"
    exit 1
fi

# Run rsync with exclude
rsync -av --progress --exclude="$EXCLUDE" "$SRC"/ "$DEST"/

