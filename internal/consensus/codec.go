package consensus

import (
	"fmt"

	"google.golang.org/grpc/encoding"
	"google.golang.org/protobuf/encoding/protowire"
)

// ProtoWireCodecName is the gRPC codec name using standard Protobuf binary wire format
// matching api/proto/raft.proto field numbers identically.
const ProtoWireCodecName = "proto"

func init() {
	encoding.RegisterCodec(protoWireCodec{})
}

type protoWireCodec struct{}

type wireMarshaler interface {
	MarshalProto() []byte
	UnmarshalProto(b []byte) error
}

func (protoWireCodec) Marshal(v any) ([]byte, error) {
	m, ok := v.(wireMarshaler)
	if !ok {
		return nil, fmt.Errorf("consensus: type %T does not implement wireMarshaler", v)
	}
	return m.MarshalProto(), nil
}

func (protoWireCodec) Unmarshal(data []byte, v any) error {
	m, ok := v.(wireMarshaler)
	if !ok {
		return fmt.Errorf("consensus: type %T does not implement wireMarshaler", v)
	}
	return m.UnmarshalProto(data)
}

func (protoWireCodec) Name() string {
	return ProtoWireCodecName
}

// --- helpers ---

func appendVarintField(b []byte, num protowire.Number, v int64) []byte {
	if v == 0 {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, uint64(v))
}

func appendBoolField(b []byte, num protowire.Number, v bool) []byte {
	if !v {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, protowire.EncodeBool(v))
}

func appendBytesField(b []byte, num protowire.Number, v []byte) []byte {
	if len(v) == 0 {
		return b
	}
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

func appendMsgField(b []byte, num protowire.Number, msg []byte) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, msg)
}

func copyBytes(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

// --- LogEntry ---

func (e *LogEntry) MarshalProto() []byte {
	var b []byte
	b = appendVarintField(b, 1, e.Term)
	b = appendBytesField(b, 2, e.Command)
	return b
}

func (e *LogEntry) UnmarshalProto(b []byte) error {
	*e = LogEntry{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1:
			if typ != protowire.VarintType {
				return fmt.Errorf("LogEntry.term: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			e.Term = int64(v)
			b = b[m:]
		case 2:
			if typ != protowire.BytesType {
				return fmt.Errorf("LogEntry.command: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			e.Command = copyBytes(v)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}

// --- PersistedState ---

func (s *PersistedState) MarshalProto() []byte {
	var b []byte
	b = appendVarintField(b, 1, s.CurrentTerm)
	b = appendVarintField(b, 2, s.VotedFor)
	b = appendVarintField(b, 3, s.LastIncludedIndex)
	b = appendVarintField(b, 4, s.LastIncludedTerm)
	for i := range s.Log {
		b = appendMsgField(b, 5, s.Log[i].MarshalProto())
	}
	return b
}

func (s *PersistedState) UnmarshalProto(b []byte) error {
	*s = PersistedState{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1, 2, 3, 4:
			if typ != protowire.VarintType {
				return fmt.Errorf("PersistedState.%d: unexpected wire type %d", num, typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			switch num {
			case 1:
				s.CurrentTerm = int64(v)
			case 2:
				s.VotedFor = int64(v)
			case 3:
				s.LastIncludedIndex = int64(v)
			case 4:
				s.LastIncludedTerm = int64(v)
			}
			b = b[m:]
		case 5:
			if typ != protowire.BytesType {
				return fmt.Errorf("PersistedState.log: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			var entry LogEntry
			if err := entry.UnmarshalProto(v); err != nil {
				return err
			}
			s.Log = append(s.Log, entry)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}

// --- RequestVote ---

func (a *RequestVoteArgs) MarshalProto() []byte {
	var b []byte
	b = appendVarintField(b, 1, a.Term)
	b = appendVarintField(b, 2, a.CandidateID)
	b = appendVarintField(b, 3, a.LastLogIndex)
	b = appendVarintField(b, 4, a.LastLogTerm)
	return b
}

func (a *RequestVoteArgs) UnmarshalProto(b []byte) error {
	*a = RequestVoteArgs{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1, 2, 3, 4:
			if typ != protowire.VarintType {
				return fmt.Errorf("RequestVoteArgs.%d: unexpected wire type %d", num, typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			switch num {
			case 1:
				a.Term = int64(v)
			case 2:
				a.CandidateID = int64(v)
			case 3:
				a.LastLogIndex = int64(v)
			case 4:
				a.LastLogTerm = int64(v)
			}
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}

func (r *RequestVoteReply) MarshalProto() []byte {
	var b []byte
	b = appendVarintField(b, 1, r.Term)
	b = appendBoolField(b, 2, r.VoteGranted)
	return b
}

func (r *RequestVoteReply) UnmarshalProto(b []byte) error {
	*r = RequestVoteReply{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1:
			if typ != protowire.VarintType {
				return fmt.Errorf("RequestVoteReply.term: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Term = int64(v)
			b = b[m:]
		case 2:
			if typ != protowire.VarintType {
				return fmt.Errorf("RequestVoteReply.vote_granted: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.VoteGranted = protowire.DecodeBool(v)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}

// --- AppendEntries ---

func (a *AppendEntriesArgs) MarshalProto() []byte {
	var b []byte
	b = appendVarintField(b, 1, a.Term)
	b = appendVarintField(b, 2, a.LeaderID)
	b = appendVarintField(b, 3, a.PrevLogIndex)
	b = appendVarintField(b, 4, a.PrevLogTerm)
	for i := range a.Entries {
		b = appendMsgField(b, 5, a.Entries[i].MarshalProto())
	}
	b = appendVarintField(b, 6, a.LeaderCommit)
	return b
}

func (a *AppendEntriesArgs) UnmarshalProto(b []byte) error {
	*a = AppendEntriesArgs{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1, 2, 3, 4, 6:
			if typ != protowire.VarintType {
				return fmt.Errorf("AppendEntriesArgs.%d: unexpected wire type %d", num, typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			switch num {
			case 1:
				a.Term = int64(v)
			case 2:
				a.LeaderID = int64(v)
			case 3:
				a.PrevLogIndex = int64(v)
			case 4:
				a.PrevLogTerm = int64(v)
			case 6:
				a.LeaderCommit = int64(v)
			}
			b = b[m:]
		case 5:
			if typ != protowire.BytesType {
				return fmt.Errorf("AppendEntriesArgs.entries: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			var entry LogEntry
			if err := entry.UnmarshalProto(v); err != nil {
				return err
			}
			a.Entries = append(a.Entries, entry)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}

func (r *AppendEntriesReply) MarshalProto() []byte {
	var b []byte
	b = appendVarintField(b, 1, r.Term)
	b = appendBoolField(b, 2, r.Success)
	b = appendVarintField(b, 3, r.ConflictTerm)
	b = appendVarintField(b, 4, r.ConflictIndex)
	return b
}

func (r *AppendEntriesReply) UnmarshalProto(b []byte) error {
	*r = AppendEntriesReply{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1, 3, 4:
			if typ != protowire.VarintType {
				return fmt.Errorf("AppendEntriesReply.%d: unexpected wire type %d", num, typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			switch num {
			case 1:
				r.Term = int64(v)
			case 3:
				r.ConflictTerm = int64(v)
			case 4:
				r.ConflictIndex = int64(v)
			}
			b = b[m:]
		case 2:
			if typ != protowire.VarintType {
				return fmt.Errorf("AppendEntriesReply.success: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Success = protowire.DecodeBool(v)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}

// --- InstallSnapshot ---

func (a *InstallSnapshotArgs) MarshalProto() []byte {
	var b []byte
	b = appendVarintField(b, 1, a.Term)
	b = appendVarintField(b, 2, a.LeaderID)
	b = appendVarintField(b, 3, a.LastIncludedIndex)
	b = appendVarintField(b, 4, a.LastIncludedTerm)
	b = appendBytesField(b, 5, a.Data)
	return b
}

func (a *InstallSnapshotArgs) UnmarshalProto(b []byte) error {
	*a = InstallSnapshotArgs{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1, 2, 3, 4:
			if typ != protowire.VarintType {
				return fmt.Errorf("InstallSnapshotArgs.%d: unexpected wire type %d", num, typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			switch num {
			case 1:
				a.Term = int64(v)
			case 2:
				a.LeaderID = int64(v)
			case 3:
				a.LastIncludedIndex = int64(v)
			case 4:
				a.LastIncludedTerm = int64(v)
			}
			b = b[m:]
		case 5:
			if typ != protowire.BytesType {
				return fmt.Errorf("InstallSnapshotArgs.data: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			a.Data = copyBytes(v)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}

func (r *InstallSnapshotReply) MarshalProto() []byte {
	var b []byte
	b = appendVarintField(b, 1, r.Term)
	return b
}

func (r *InstallSnapshotReply) UnmarshalProto(b []byte) error {
	*r = InstallSnapshotReply{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		switch num {
		case 1:
			if typ != protowire.VarintType {
				return fmt.Errorf("InstallSnapshotReply.term: unexpected wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			r.Term = int64(v)
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	return nil
}
