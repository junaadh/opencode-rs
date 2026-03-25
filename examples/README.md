# Examples

- `basic.rs`: health check + project/session/command listing.
- `events.rs`: subscribe to global and scoped SSE streams.

Run from project root:

```bash
OPEN_CODE_URL=http://127.0.0.1:53393 cargo run --example basic
OPEN_CODE_URL=http://127.0.0.1:53393 cargo run --example events
```
