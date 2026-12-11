# Native thread limits for Ray workers

- Add `RayExecutor(native_threads_per_worker=N)` with a positive integer limit. Pass the native thread variables through Ray's task runtime environment and preserve the job's other settings. Keep the setting when cloning an executor with `with_options()`.
- Use a real Ray worker to verify the effective environment through both public execution methods, including with an existing Ray session. Cover the default and different limits in the same session.
- Document the Ray setting and the process-wide controls for local work. Keep the default and dependencies as they are.
