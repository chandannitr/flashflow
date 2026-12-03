#!/usr/bin/env bash
# Export Mermaid diagrams from docs/architecture.md to SVG/PNG
# Requires: mermaid-cli (npm install -g @mermaid-js/mermaid-cli)

set -euo pipefall

ARCH_FILE="docs/architecture.md"
OUT_DIR="docs/architecture-diagrams"
mkdir -p "$OUT_DIR"

# Extract mermaid blocks and render each
block_num=0
in_block=false
diagram=""

while IFS= read -r line; do
    if [[ "$line" =~ ^\`\`\`mermaid ]]; then
        in_block=true
        diagram=""
        ((block_num++))
    elif [[ "$line" =~ ^\`\`\`$ ]] && [[ "$in_block" == true ]]; then
        in_block=false
        # Write diagram to temp file
        tmp=$(mktemp --suffix=.mmd)
        echo "$diagram" > "$tmp"

        # Render to SVG
        mmdc -i "$tmp" -o "$OUT_DIR/diagram-$block_num.svg" -b transparent 2>/dev/null || {
            echo "Warning: Failed to render diagram $block_num (mermaid-cli not installed?)"
        }

        # Render to PNG (requires puppeteer)
        mmdc -i "$tmp" -o "$OUT_DIR/diagram-$block_num.png" -b transparent 2>/dev/null || true

        rm -f "$tmp"
        echo "Exported diagram $block_num to $OUT_DIR/"
    elif [[ "$in_block" == true ]]; then
        diagram+="$line"$'\n'
    fi
done < "$ARCH_FILE"

echo "Done. Diagrams in $OUT_DIR/"
ls -la "$OUT_DIR/"