package redisdelayqueue

import (
	"embed"

	"github.com/redis/go-redis/v9"
)

//go:embed scripts/*.lua
var luaFS embed.FS

func mustLoadScript(name string) *redis.Script {
	data, err := luaFS.ReadFile("scripts/" + name)
	if err != nil {
		panic("redisdelayqueue: failed to load " + name + ": " + err.Error())
	}
	return redis.NewScript(string(data))
}

var (
	addScript     = mustLoadScript("add.lua")
	consumeScript = mustLoadScript("consume.lua")
	ackScript     = mustLoadScript("ack.lua")
	nackScript    = mustLoadScript("nack.lua")
	reapScript    = mustLoadScript("reap.lua")
	replayScript  = mustLoadScript("replay.lua")
	cleanScript   = mustLoadScript("clean.lua")
)
