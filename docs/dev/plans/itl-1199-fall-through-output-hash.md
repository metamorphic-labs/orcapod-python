# Fall-through output hashes (ITL-1199)

- Reproduce a downstream cache miss using placeholders from a fresh session. Cover the sync row, async row, and channel paths with two data-tag columns in both orders.
- Record the hash of the emitted row, including its fall-through columns. Preserve the result-store UUID and computed flag from the stored function output, and batch any output hashing that requires fetching values.
- Verify the regression against the original implementation, then run the affected suites and locked hash fixtures before publishing.
