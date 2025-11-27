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

func (c *Client) XPublish(ctx context.Context, queue string, data any) error {
	// 使用 XAdd 向 Stream 中添加消息
	_, err := c.XAdd(ctx, queue, data)
	if err != nil {
		return fmt.Errorf("failed to publish message: %v", err)
	}
	return nil
}

func (c *Client) Ping(ctx context.Context) error {
	if _, err := c.rdb.Ping(ctx).Result(); err != nil {
		return err
	}
	return nil
}

func (c *Client) GetClient() *redis.Client {
	return c.rdb
}

func (c *Client) XSubscribe(ctx context.Context, topic string, handler MessageHandler) error {
	defer func() {
		fmt.Println("Redis stream 已退出！！")
	}()
	lastID := "0"
	for {
		ctx := ctx
		result, err := c.XRead(ctx, topic, lastID)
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

				if _, err := c.XDel(ctx, topic, message.ID).Result(); err != nil {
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

func (c *Client) getKey(key string) string {
	return fmt.Sprintf("%s%s", c.prefix, key)
}

func (c *Client) Set(ctx context.Context, key string, value interface{}, expiration time.Duration) *redis.StatusCmd {
	return c.rdb.Set(ctx, c.getKey(key), value, expiration)
}

func (c *Client) Get(ctx context.Context, key string) *redis.StringCmd {
	return c.rdb.Get(ctx, c.getKey(key))
}

func (c *Client) HGetAll(ctx context.Context, key string) *redis.StringStringMapCmd {
	return c.rdb.HGetAll(ctx, c.getKey(key))
}

func (c *Client) SMembers(ctx context.Context, key string) *redis.StringSliceCmd {
	return c.rdb.SMembers(ctx, c.getKey(key))
}
func (c *Client) SAdd(ctx context.Context, key string, members ...interface{}) *redis.IntCmd {
	return c.rdb.SAdd(ctx, c.getKey(key), members...)
}
func (c *Client) Del(ctx context.Context, keys ...string) *redis.IntCmd {
	keyWithPrefix := make([]string, len(keys))
	for i, key := range keys {
		keyWithPrefix[i] = c.getKey(key)
	}
	return c.rdb.Del(ctx, keyWithPrefix...)
}

func (c *Client) XAdd(ctx context.Context, queue string, data any) (string, error) {
	marshal, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	queue = c.getKey(queue)
	return c.rdb.XAdd(ctx, &redis.XAddArgs{
		Stream: queue, // Stream 名称,
		Values: map[string]interface{}{"message": string(marshal)},
	}).Result()
}

func (c *Client) XRead(ctx context.Context, topic, lastID string) ([]redis.XStream, error) {
	log.Println("rc => ", c)
	topic = c.getKey(topic)
	return c.rdb.XRead(ctx, &redis.XReadArgs{
		Streams: []string{topic, lastID},
		Block:   0, // 阻塞等待新消息
		Count:   1, // 每次读取一条消息
	}).Result()
}

func (c *Client) XDel(ctx context.Context, stream string, ids ...string) *redis.IntCmd {
	stream = c.getKey(stream)
	return c.rdb.XDel(ctx, stream, ids...)
}

func (c *Client) HSet(ctx context.Context, key string, values ...interface{}) *redis.IntCmd {
	key = c.getKey(key)
	return c.rdb.HSet(ctx, key, values...)
}

func (c *Client) HGet(ctx context.Context, key string, field string) *redis.StringCmd {
	key = c.getKey(key)
	return c.rdb.HGet(ctx, key, field)
}

func (c *Client) Exists(ctx context.Context, key string) *redis.IntCmd {
	return c.rdb.Exists(ctx, c.getKey(key))
}

func (c *Client) Expire(ctx context.Context, key string, duration time.Duration) *redis.BoolCmd {
	return c.rdb.Expire(ctx, c.getKey(key), duration)
}

func (c *Client) SRandMember(ctx context.Context, key string) *redis.StringCmd {
	return c.rdb.SRandMember(ctx, c.getKey(key))
}

func (c *Client) SetNX(ctx context.Context, key string, s interface{}, duration time.Duration) *redis.BoolCmd {
	return c.rdb.SetNX(ctx, c.getKey(key), s, duration)
}

func (c *Client) Close() error {
	return c.rdb.Close()
}

func (c *Client) Type(ctx context.Context, key string) *redis.StatusCmd {
	key = c.getKey(key)
	return c.rdb.Type(ctx, key)
}

func (c *Client) HIncrBy(ctx context.Context, key string, sprint string, i int64) *redis.IntCmd {
	key = c.getKey(key)
	return c.rdb.HIncrBy(ctx, key, sprint, i)
}

func (c *Client) HLen(ctx context.Context, key string) *redis.IntCmd {
	key = c.getKey(key)
	return c.rdb.HLen(ctx, key)
}

func (c *Client) HDel(ctx context.Context, key string, fields ...string) *redis.IntCmd {
	key = c.getKey(key)
	return c.rdb.HDel(ctx, key, fields...)
}

func (c *Client) Incr(ctx context.Context, key string) *redis.IntCmd {
	key = c.getKey(key)
	return c.rdb.Incr(ctx, key)
}

func (c *Client) HKeys(ctx context.Context, key string) *redis.StringSliceCmd {
	key = c.getKey(key)
	return c.rdb.HKeys(ctx, key)
}

type ZRangeBy struct {
	Min, Max      string
	Offset, Count int64
}

func (c *Client) ZRangeByScoreWithScores(ctx context.Context, key string, r *ZRangeBy) *redis.ZSliceCmd {
	key = c.getKey(key)
	return c.rdb.ZRangeByScoreWithScores(ctx, key, &redis.ZRangeBy{Min: r.Min, Max: r.Max, Offset: r.Offset, Count: r.Count})
}

func (c *Client) ZScore(ctx context.Context, key string, member string) *redis.FloatCmd {
	key = c.getKey(key)
	return c.rdb.ZScore(ctx, key, member)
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

func (c *Client) Pipelined(ctx context.Context, fn func(PrefixedPipeliner) error) ([]redis.Cmder, error) {
	return c.rdb.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		return fn(PrefixedPipeliner{
			prefix: c.prefix,
			pipe:   pipe,
		})
	})
}

func (c *Client) ZRem(ctx context.Context, key string, members ...interface{}) *redis.IntCmd {
	key = c.getKey(key)
	return c.rdb.ZRem(ctx, key, members...)
}

type Z struct {
	Score  float64
	Member interface{}
}

func (c *Client) ZAdd(ctx context.Context, key string, members ...*Z) *redis.IntCmd {
	zs := make([]*redis.Z, len(members))
	for i, m := range members {
		zs[i] = &redis.Z{
			Score:  m.Score,
			Member: m.Member,
		}
	}
	key = c.getKey(key)
	return c.rdb.ZAdd(ctx, key, zs...)
}

func (c *Client) RPush(ctx context.Context, key string, values ...interface{}) *redis.IntCmd {
	key = c.getKey(key)
	return c.rdb.RPush(ctx, key, values...)
}

func (c *Client) BLPop(ctx context.Context, timeout time.Duration, keys ...string) *redis.StringSliceCmd {
	prefixed := make([]string, len(keys))
	for i, k := range keys {
		prefixed[i] = c.getKey(k)
	}
	return c.rdb.BLPop(ctx, timeout, prefixed...)
}

func (c *Client) LPush(ctx context.Context, key string, values ...interface{}) *redis.IntCmd {
	key = c.getKey(key)
	return c.rdb.LPush(ctx, key, values...)
}

func (c *Client) Publish(ctx context.Context, channel string, message interface{}) *redis.IntCmd {
	channel = c.getKey(channel)
	return c.rdb.Publish(ctx, channel, message)
}

func (c *Client) Subscribe(ctx context.Context, channels ...string) *redis.PubSub {
	prefixed := make([]string, len(channels))
	for i, k := range channels {
		prefixed[i] = c.getKey(k)
	}
	return c.rdb.Subscribe(ctx, prefixed...)
}

func (c *Client) TxPipeline() PrefixedPipeliner {
	pipe := c.rdb.TxPipeline()
	return PrefixedPipeliner{
		prefix: c.prefix,
		pipe:   pipe,
	}
}

func (c *Client) Scan(ctx context.Context, cursor uint64, match string, count int64) *redis.ScanCmd {
	return c.rdb.Scan(ctx, cursor, match, count)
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
