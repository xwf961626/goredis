package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/go-redis/redis/v8"
	"log"
	"time"
)

const Nil = redis.Nil

type MessageHandler func(ctx context.Context, data []byte) error
type Queue interface {
	Publish(ctx context.Context, queue string, data any) error
	Subscribe(ctx context.Context, topic string, handler MessageHandler) error
}

type Client struct {
	rdb    *redis.Client
	prefix string
}

func (rc *Client) XPublish(ctx context.Context, queue string, data any) error {
	// 使用 XAdd 向 Stream 中添加消息
	_, err := rc.XAdd(ctx, queue, data)
	if err != nil {
		return fmt.Errorf("failed to publish message: %v", err)
	}
	return nil
}

func (rc *Client) XSubscribe(ctx context.Context, topic string, handler MessageHandler) error {
	defer func() {
		fmt.Println("Redis stream 已退出！！")
	}()
	lastID := "0"
	for {
		ctx := ctx
		result, err := rc.XRead(ctx, topic, lastID)
		if err != nil {
			fmt.Printf("❌ failed to read from stream: %v\n", err)
			time.Sleep(time.Second) // 防止频繁重试
			continue                // 不退出循环，继续重试
		}

		for _, stream := range result {
			for _, message := range stream.Messages {
				str, ok := message.Values["message"].(string)
				if !ok {
					fmt.Printf("⚠️ 无效的 message 值: %+v\n", message.Values)
					continue
				}

				if err := handler(ctx, []byte(str)); err != nil {
					fmt.Printf("⚠️ handler 处理消息失败: %v\n", err)
					// 不 return，记录错误继续下一个
					continue
				}

				if _, err := rc.XDel(ctx, topic, message.ID).Result(); err != nil {
					fmt.Printf("⚠️ failed to delete message: %v\n", err)
					continue
				}

				lastID = message.ID
			}
		}

		// 如果没有新消息，可以适当 sleep 一下避免空转
		time.Sleep(200 * time.Millisecond)
	}
}

func (rc *Client) getKey(key string) string {
	return fmt.Sprintf("%s%s", rc.prefix, key)
}

func (rc *Client) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) *redis.StatusCmd {
	return rc.rdb.Set(ctx, rc.getKey(key), value, expiration)
}

func (rc *Client) Get(ctx context.Context, key string) *redis.StringCmd {
	return rc.rdb.Get(ctx, rc.getKey(key))
}

func (rc *Client) HGetAll(ctx context.Context, key string) *redis.StringStringMapCmd {
	return rc.rdb.HGetAll(ctx, rc.getKey(key))
}

func (rc *Client) SMembers(ctx context.Context, key string) *redis.StringSliceCmd {
	return rc.rdb.SMembers(ctx, rc.getKey(key))
}
func (rc *Client) SAdd(ctx context.Context, key string, members ...interface{}) *redis.IntCmd {
	return rc.rdb.SAdd(ctx, rc.getKey(key), members...)
}
func (rc *Client) Del(ctx context.Context, keys ...string) *redis.IntCmd {
	keyWithPrefix := make([]string, len(keys))
	for i, key := range keys {
		keyWithPrefix[i] = rc.getKey(key)
	}
	return rc.rdb.Del(ctx, keyWithPrefix...)
}

func (rc *Client) XAdd(ctx context.Context, queue string, data any) (string, error) {
	marshal, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	queue = rc.getKey(queue)
	return rc.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: queue, // Stream 名称,
		Values: map[string]interface{}{"message": string(marshal)},
	}).Result()
}

func (rc *Client) XRead(ctx context.Context, topic, lastID string) ([]redis.XStream, error) {
	log.Println("rc => ", rc)
	topic = rc.getKey(topic)
	return rc.rdb.XRead(ctx, &redis.XReadArgs{
		Streams: []string{topic, lastID},
		Block:   0, // 阻塞等待新消息
		Count:   1, // 每次读取一条消息
	}).Result()
}

func (rc *Client) XDel(ctx context.Context, stream string, ids ...string) *redis.IntCmd {
	stream = rc.getKey(stream)
	return rc.rdb.XDel(ctx, stream, ids...)
}

func (rc *Client) HSet(ctx context.Context, key string, values ...interface{}) *redis.IntCmd {
	key = rc.getKey(key)
	return rc.rdb.HSet(ctx, key, values...)
}

func (rc *Client) HGet(ctx context.Context, key string, field string) *redis.StringCmd {
	key = rc.getKey(key)
	return rc.rdb.HGet(ctx, key, field)
}

func (rc *Client) Exists(ctx context.Context, key string) *redis.IntCmd {
	return rc.rdb.Exists(ctx, rc.getKey(key))
}

func (rc *Client) Expire(ctx context.Context, key string, duration time.Duration) *redis.BoolCmd {
	return rc.rdb.Expire(ctx, rc.getKey(key), duration)
}

func (rc *Client) SRandMember(ctx context.Context, key string) *redis.StringCmd {
	return rc.rdb.SRandMember(ctx, rc.getKey(key))
}

func (rc *Client) SetNX(ctx context.Context, key string, s interface{}, duration time.Duration) *redis.BoolCmd {
	return rc.rdb.SetNX(ctx, rc.getKey(key), s, duration)
}

func (rc *Client) Close() error {
	return rc.rdb.Close()
}

func (rc *Client) Type(ctx context.Context, key string) *redis.StatusCmd {
	key = rc.getKey(key)
	return rc.rdb.Type(ctx, key)
}

func (rc *Client) HIncrBy(ctx context.Context, key string, sprint string, i int64) *redis.IntCmd {
	key = rc.getKey(key)
	return rc.rdb.HIncrBy(ctx, key, sprint, i)
}

func (rc *Client) HLen(ctx context.Context, key string) *redis.IntCmd {
	key = rc.getKey(key)
	return rc.rdb.HLen(ctx, key)
}

func (rc *Client) HDel(ctx context.Context, key string, fields ...string) *redis.IntCmd {
	key = rc.getKey(key)
	return rc.rdb.HDel(ctx, key, fields...)
}

func (rc *Client) Incr(ctx context.Context, key string) *redis.IntCmd {
	key = rc.getKey(key)
	return rc.rdb.Incr(ctx, key)
}

func (rc *Client) HKeys(ctx context.Context, key string) *redis.StringSliceCmd {
	key = rc.getKey(key)
	return rc.rdb.HKeys(ctx, key)
}

type ZRangeBy struct {
	Min, Max      string
	Offset, Count int64
}

func (rc *Client) ZRangeByScoreWithScores(ctx context.Context, key string, r *ZRangeBy) *redis.ZSliceCmd {
	key = rc.getKey(key)
	return rc.rdb.ZRangeByScoreWithScores(ctx, key, &redis.ZRangeBy{Min: r.Min, Max: r.Max, Offset: r.Offset, Count: r.Count})
}

func (rc *Client) ZScore(ctx context.Context, key string, member string) *redis.FloatCmd {
	key = rc.getKey(key)
	return rc.rdb.ZScore(ctx, key, member)
}

type PrefixedPipeliner struct {
	prefix string
	pipe   redis.Pipeliner
}

func (p PrefixedPipeliner) key(key string) string {
	return fmt.Sprintf("%s:%s", p.prefix, key)
}

// ------- 包装 Redis 命令：自动加前缀 -------

func (p PrefixedPipeliner) Del(ctx context.Context, keys ...string) *redis.IntCmd {
	prefixed := make([]string, len(keys))
	for i, k := range keys {
		prefixed[i] = p.key(k)
	}
	return p.pipe.Del(ctx, prefixed...)
}

func (p PrefixedPipeliner) ZRem(ctx context.Context, key string, members ...interface{}) *redis.IntCmd {
	return p.pipe.ZRem(ctx, p.key(key), members...)
}

func (p PrefixedPipeliner) Incr(ctx context.Context, key string) *redis.IntCmd {
	return p.pipe.Incr(ctx, p.key(key))
}

func (p PrefixedPipeliner) Set(ctx context.Context, key string, value interface{}, period time.Duration) *redis.StatusCmd {
	return p.pipe.Set(ctx, p.key(key), value, period)
}

func (p PrefixedPipeliner) Exec(ctx context.Context) ([]redis.Cmder, error) {
	return p.pipe.Exec(ctx)
}

func (rc *Client) Pipelined(ctx context.Context, fn func(PrefixedPipeliner) error) ([]redis.Cmder, error) {
	return rc.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		return fn(PrefixedPipeliner{
			prefix: rc.prefix,
			pipe:   pipe,
		})
	})
}

func (rc *Client) ZRem(ctx context.Context, key string, members ...interface{}) *redis.IntCmd {
	key = rc.getKey(key)
	return rc.rdb.ZRem(ctx, key, members...)
}

type Z struct {
	Score  float64
	Member interface{}
}

func (rc *Client) ZAdd(ctx context.Context, key string, members ...*Z) *redis.IntCmd {
	zs := make([]*redis.Z, len(members))
	for i, m := range members {
		zs[i] = &redis.Z{
			Score:  m.Score,
			Member: m.Member,
		}
	}
	key = rc.getKey(key)
	return rc.rdb.ZAdd(ctx, key, zs...)
}

func (rc *Client) RPush(ctx context.Context, key string, values ...interface{}) *redis.IntCmd {
	key = rc.getKey(key)
	return rc.rdb.RPush(ctx, key, values...)
}

func (rc *Client) BLPop(ctx context.Context, timeout time.Duration, keys ...string) *redis.StringSliceCmd {
	prefixed := make([]string, len(keys))
	for i, k := range keys {
		prefixed[i] = rc.getKey(k)
	}
	return rc.rdb.BLPop(ctx, timeout, prefixed...)
}

func (rc *Client) LPush(ctx context.Context, key string, values ...interface{}) *redis.IntCmd {
	key = rc.getKey(key)
	return rc.rdb.LPush(ctx, key, values...)
}

func (rc *Client) Publish(ctx context.Context, channel string, message interface{}) *redis.IntCmd {
	channel = rc.getKey(channel)
	return rc.rdb.Publish(ctx, channel, message)
}

func (rc *Client) Subscribe(ctx context.Context, channels ...string) *redis.PubSub {
	prefixed := make([]string, len(channels))
	for i, k := range channels {
		prefixed[i] = rc.getKey(k)
	}
	return rc.rdb.Subscribe(ctx, prefixed...)
}

func (rc *Client) TxPipeline() PrefixedPipeliner {
	pipe := rc.rdb.TxPipeline()
	return PrefixedPipeliner{
		prefix: rc.prefix,
		pipe:   pipe,
	}
}

func (rc *Client) Scan(ctx context.Context, cursor uint64, match string, count int64) *redis.ScanCmd {
	return rc.rdb.Scan(ctx, cursor, match, count)
}

func NewClient(c *Options) *Client {
	rdb := redis.NewClient(&redis.Options{
		Addr:         c.Addr,
		Username:     c.Username,
		Password:     c.Password,
		WriteTimeout: c.WriteTimeout,
		ReadTimeout:  c.ReadTimeout,
	})
	return &Client{
		rdb:    rdb,
		prefix: c.Prefix,
	}
}
