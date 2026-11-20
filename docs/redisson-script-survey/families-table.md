# 结构族结论表（collect.py 机械生成，勿手改）

| 族名(id) | 方法 | 版本段 | 键数 | channel 参数位置 | publish 来源 | 成员 tag 数 |
|---|---|---|---|---|---|---|
| redisson-force-unlock-2keys-literal-publish | forceUnlockAsync | 3.1.0 .. 3.21.3 | 2 | KEYS[2] | redis.call('publish', KEYS[2], ARGV[1]) | 105 |
| redisson-force-unlock-2keys-dynamic-publish | forceUnlockAsync | 3.22.0 .. 3.52.0 | 2 | KEYS[2] | redis.call(ARGV[2], KEYS[2], ARGV[1]) | 49 |
| redisson-unlock-inner-2keys-exists-branch-literal-publish | unlockInnerAsync | 3.2.0 .. 3.10.5 | 2 | KEYS[2] | redis.call('publish', KEYS[2], ARGV[1]) ;; redis.call('publish', KEYS[2], ARGV[1]) | 44 |
| redisson-unlock-inner-2keys-literal-publish | unlockInnerAsync | 3.10.6 .. 3.21.3 | 2 | KEYS[2] | redis.call('publish', KEYS[2], ARGV[1]) | 60 |
| redisson-unlock-inner-2keys-dynamic-publish | unlockInnerAsync | 3.22.0 .. 3.23.5 | 2 | KEYS[2] | redis.call(ARGV[4], KEYS[2], ARGV[1]) | 8 |
| redisson-unlock-inner-3keys-dynamic-publish | unlockInnerAsync | 3.24.0 .. 3.52.0 | 3 | KEYS[2] | redis.call(ARGV[4], KEYS[2], ARGV[1]) | 41 |
| redisson-try-lock-inner-1keys-exists-branch-hset-two-branch | tryLockInnerAsync | 3.1.0 .. 3.12.2 | 1 | - |  | 57 |
| redisson-try-lock-inner-1keys-exists-branch-two-branch | tryLockInnerAsync | 3.12.3 .. 3.18.1 | 1 | - |  | 38 |
| redisson-try-lock-inner-1keys-exists-branch-or-merged | tryLockInnerAsync | 3.19.0 .. 3.52.0 | 1 | - |  | 59 |
