package lock

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

var luaRelease = redis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
end
return 0
`)

type RedisLock struct {
	client *redis.Client
	ttl    time.Duration
	tokens map[string]string
}

func New(client *redis.Client, ttl time.Duration) *RedisLock {
	return &RedisLock{
		client: client,
		ttl:    ttl,
		tokens: make(map[string]string),
	}
}

func (l *RedisLock) Acquire(ctx context.Context, key string) (bool, error) {
	token := uuid.New().String()
	ok, err := l.client.SetNX(ctx, key, token, l.ttl).Result()
	if err != nil {
		return false, fmt.Errorf("acquire lock %q: %w", key, err)
	}
	if ok {
		l.tokens[key] = token
	}
	return ok, nil
}

// Release só deleta o lock se o token for o mesmo que foi usado na aquisição,
// evitando apagar um lock pertencente a outro processo após expiração.
func (l *RedisLock) Release(ctx context.Context, key string) error {
	token, ok := l.tokens[key]
	if !ok {
		return fmt.Errorf("release lock %q: lock not held by this instance", key)
	}
	err := luaRelease.Run(ctx, l.client, []string{key}, token).Err()
	if err != nil && err != redis.Nil {
		return fmt.Errorf("release lock %q: %w", key, err)
	}
	delete(l.tokens, key)
	return nil
}
