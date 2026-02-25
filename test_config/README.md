# Test Configuration

This config uses mock servers and local files to test all 5 source types.

## Sources

1. **REST API** - JSONPlaceholder mock API
2. **CSV URL** - Sample CSV from public URL
3. **Local File** - Local JSON file (included)
4. **GraphQL** - Mock GraphQL endpoint (optional)
5. **WebSocket** - Echo test (optional)

## Running Tests

```bash
# Full test (with real APIs)
python data_pipeline.py test_config.json ./test_output

# Expected: <15 seconds, 1000+ records
```
