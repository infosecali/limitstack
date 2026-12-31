# Change history

## 0.2.0

- Accept `(limiter, cost)` pairs in `admit`, for services that charge some requests more than others. The whole cost is reserved in one step, separately for each limiter.
- Queue new callers behind a caller that already waits on the same limiter, so that low costs cannot keep overtaking a high one there. A caller that needs several limiters, each kept full by other callers, can still wait for a long time.

## 0.1.0

Initial independent release of `limitstack` derived from [Tasklane 0.1.0](https://github.com/jpwm2/tasklane/commit/3256ac0490e10f6fecceaf04f70c00247f2018ed). The original MIT license remains in [LICENSE](LICENSE).

- Add shared rolling-window and concurrency budgets through `Limiter` and `admit`.
- Accept `global_limiter`, `group_limiter` and `call_limiter` on lanes and top-level scheduling functions. Retain local worker counts and smooth pacing.
- Support monotonic scope-level cooldowns for service retry guidance.
- Bound the internal result queue, preserve input cancellation, propagate unexpected worker failures and correct progress accounting.
- Include HTTPX and aiohttp examples, local 429 integration tests, load probes and a guide to HTTP throttling.

To migrate, change imports from `tasklane` to `limitstack` and select explicit shared limiters where separate calls must consume a common quota. A slow stream consumer now blocks producers once the result buffer fills. Per-invocation limits remain independent.
