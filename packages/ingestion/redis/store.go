package redis

import (
	"context"

	goredis "github.com/redis/go-redis/v9"
)

// latestScript is atomic and compares (event_ts_us, seq, event_id) so replays
// and out-of-order events never overwrite a newer value.
const latestScript = `
local key = KEYS[1]
local ets = tonumber(ARGV[1])
local seq = tonumber(ARGV[2])
local eid = ARGV[3]
local cur = redis.call('HMGET', key, 'event_ts_us', 'seq', 'event_id')
if cur[1] then
  local cts = tonumber(cur[1])
  local cseq = tonumber(cur[2])
  local cid = cur[3] or ''
  if cts > ets or (cts == ets and (cseq > seq or (cseq == seq and cid >= eid))) then
    return 0
  end
end
redis.call('HSET', key,
  'event_id', eid,
  'event_ts_us', ARGV[1],
  'seq', ARGV[2],
  'ingest_ts_us', ARGV[4],
  'entity_id', ARGV[5],
  'event_type', ARGV[6],
  'schema_version', ARGV[7],
  'payload', ARGV[8],
  'source', ARGV[9])
return 1
`

type redisStore struct {
	client goredis.UniversalClient
}

func NewRedisStore(client goredis.UniversalClient) Store {
	return &redisStore{client: client}
}

func (s *redisStore) Update(ctx context.Context, key string, event LatestEvent) (bool, error) {
	result, err := s.client.Eval(ctx, latestScript, []string{key},
		event.EventTSUS,
		event.Seq,
		event.EventID,
		event.IngestTSUS,
		event.EntityID,
		event.EventType,
		event.SchemaVersion,
		event.Payload,
		event.Source,
	).Int()
	if err != nil {
		return false, err
	}
	return result == 1, nil
}

func (s *redisStore) Ping(ctx context.Context) error { return s.client.Ping(ctx).Err() }
func (s *redisStore) Close() error                   { return s.client.Close() }
