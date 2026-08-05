package kvraft

import (
	"crypto/rand"
	"math/big"
	"raft-scheduler/labrpc"
	"sync"
	"sync/atomic"
	"time"
)

type Clerk struct {
	// 服务器列表
	servers []*labrpc.ClientEnd
	// 客户端 ID
	clientId int64
	// 序列号
	seqId int64
	// leader 节点ID
	leaderId int
}

// ==================== clientId 生成器 ====================
//
// 64bit 布局：
//   [63:32] timestamp(32bit) — Unix 秒
//   [31:10] random(22bit)    — 每秒重新采样
//   [ 9: 0] counter(10bit)   — 同秒内 [0,1023] 回绕

var (
	clientIdMu      sync.Mutex
	clientIdLastSec int64
	clientIdRand    int64
	clientIdCounter int64
)

func genClientId() int64 {
	clientIdMu.Lock()
	defer clientIdMu.Unlock()

	now := time.Now().Unix()

	if now != clientIdLastSec {
		clientIdLastSec = now
		clientIdRand = randBits(22)
		clientIdCounter = 0
	} else {
		clientIdCounter++
		// 每秒最多生成 1024 个 clientId
		// 超过后，重新采样随机数
		if clientIdCounter >= 1024 {
			clientIdRand = randBits(22)
			clientIdCounter = 0
		}
		// 在每秒内产生43亿个 clientId，必然会发生碰撞。
	}

	return (now << 32) | (clientIdRand << 10) | clientIdCounter
}

func randBits(bits uint) int64 {
	max := big.NewInt(1)
	max.Lsh(max, bits)
	n, _ := rand.Int(rand.Reader, max)
	return n.Int64()
}

func MakeClerk(servers []*labrpc.ClientEnd) *Clerk {
	return &Clerk{
		servers:  servers,
		clientId: genClientId(),
		seqId:    0,
		leaderId: 0,
	}
}

func (ck *Clerk) nextSeq() int64 {
	return atomic.AddInt64(&ck.seqId, 1)
}

// ==================== Get ====================

// Get 向 KV 集群发起一次读操作，返回 key 对应的 value。
//
// 流程：
//  1. 生成递增的 SeqId，与服务端重复请求去重
//  2. 向当前猜测的 leader 节点发送 Get RPC
//  3. 根据响应决定下一步：
//     - OK: 返回 value
//     - ErrNoKey: key 不存在，返回空串
//     - ErrWrongLeader: 当前节点不是 leader，轮转到下一个节点重试
//     - ErrTimeout: 请求超时，不轮转，用相同 SeqId 继续重试同一节点
//     （因为请求可能已被 leader 提交，只是响应丢失，重试依赖于 dupTable 幂等）
//  4. RPC 调用彻底失败（网络断开），轮转到下一个节点
func (ck *Clerk) Get(key string) string {
	seq := ck.nextSeq()
	args := &GetArgs{
		Key:      key,
		ClientId: ck.clientId,
		SeqId:    seq,
	}

	for {
		reply := &GetReply{}
		ok := ck.servers[ck.leaderId].Call("KVServer.Get", args, reply)
		// 接到响应后，根据错误码判断下一步操作
		if ok {
			switch reply.Err {
			case OK:
				return reply.Value
			case ErrNoKey:
				return ""
			case ErrWrongLeader:
				// 明确告知不是 leader，换下一台
				ck.leaderId = (ck.leaderId + 1) % len(ck.servers)
			case ErrTimeout:
				// 若该 server 其实不是 leader，它会返回 ErrWrongLeader，届时再换。
			}
		} else {
			// RPC 彻底失败（网络断开），才轮转
			ck.leaderId = (ck.leaderId + 1) % len(ck.servers)
		}
	}
}

// ==================== PutAppend ====================

func (ck *Clerk) PutAppend(key string, value string, op string) {
	seq := ck.nextSeq()
	args := &PutAppendArgs{
		Key:      key,
		Value:    value,
		Op:       op,
		ClientId: ck.clientId,
		SeqId:    seq,
	}

	for {
		reply := &PutAppendReply{}
		ok := ck.servers[ck.leaderId].Call("KVServer.PutAppend", args, reply)

		if ok {
			switch reply.Err {
			case OK:
				return
			case ErrWrongLeader:
				ck.leaderId = (ck.leaderId + 1) % len(ck.servers)
			case ErrTimeout:
				// 同上：超时用相同 SeqId 重试，dupTable 保证不重复执行
			}
		} else {
			ck.leaderId = (ck.leaderId + 1) % len(ck.servers)
		}
	}
}

func (ck *Clerk) Put(key string, value string) {
	ck.PutAppend(key, value, "Put")
}

func (ck *Clerk) Append(key string, value string) {
	ck.PutAppend(key, value, "Append")
}
