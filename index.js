{
  "$schema": "./node_modules/wrangler/config-schema.json",
  "name": "ai-boat",
  "main": "src/index.js",
  "compatibility_date": "2026-04-07",
  "durable_objects": {
    "bindings": [{ "name": "FEED_HUB", "class_name": "FeedHub" }]
  },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["FeedHub"] }],
  "vars": {
    "ALLOWED_ORIGIN": "https://YOURNAME.github.io",
    "UPSTOX_PLUS": "false"
  },
  "observability": { "enabled": true }
}
