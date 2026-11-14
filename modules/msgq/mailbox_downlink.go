package msgq

import (
	"context"
	"time"

	txmetrics "github.com/ngnl47/tx/metrics"
	msgqpb "github.com/ngnl47/tx/modules/msgq/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const mailboxBoundMetadata = "tx-mailbox-bound"

// 沿用 Agent 即时合写的五帧预算；大消息单独发送，避免合包突破 gRPC 单消息大小限制。
const downlinkBatchMessages = 5
const downlinkBatchBytes = 64 << 10

// Downlink 只向一个已接纳的 RoleID/SID/CID 发送下行，业务 Ack 仍通过控制流裁剪邮箱。
//
//	确认控制接入 → 单次绑定数据流 → 返回绑定 Header
//	├─ 读取邮箱已有消息（最多五条）→ stream.Send → 继续读取
//	└─ 任一流结束：撤销数据绑定；异常经控制流通知 Agent 关闭当前接入
//
// 数据发送没有应用队列，慢客户端由本流的 HTTP/2 窗口背压。
// 控制取消时 Handler 先返回，让 gRPC 结束阻塞的 Send；取消本身不代替 Agent 的解除接入确认。
func (s *mailboxService) Downlink(request *msgqpb.SessionHeader, stream grpc.ServerStreamingServer[msgqpb.DownlinkResponse]) error {
	header := headerFromProto(request)
	if err := header.validateConnection(); err != nil {
		return mailboxStatusError(err)
	}
	s.attachmentsMu.Lock()
	active := s.attachments[header]
	s.attachmentsMu.Unlock()
	if active == nil {
		return mailboxStatusError(ErrSessionChanged)
	}
	select {
	case <-active.opened:
	case <-active.ctx.Done():
		return mailboxStatusError(active.ctx.Err())
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	if active.openErr != nil {
		return mailboxStatusError(active.openErr)
	}
	if !active.bound.CompareAndSwap(false, true) {
		return mailboxStatusError(ErrSessionChanged)
	}
	var result error
	defer func() {
		// CLOSE/TERMINATE 已取消接入时不再发送异常，避免干扰主动退出确认。
		if active.ctx.Err() == nil {
			active.cancel()
			active.control.respond(header, msgqpb.MailboxStreamResponse_KIND_ERROR, result)
		}
	}()
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	resultCh := make(chan error, 1)
	go func() { resultCh <- s.sendDownlink(ctx, active, stream) }()
	select {
	case result = <-resultCh:
	case <-active.ctx.Done():
		result = active.ctx.Err()
	case <-stream.Context().Done():
		result = stream.Context().Err()
	}
	return mailboxStatusError(result)
}

func (s *mailboxService) sendDownlink(ctx context.Context, active *streamAttachment, stream grpc.ServerStreamingServer[msgqpb.DownlinkResponse]) error {
	if err := active.ctx.Err(); err != nil {
		return err
	}
	current, err := s.mailbox.touch(ctx, active.header)
	if err != nil {
		return err
	}
	current.mu.Lock()
	_, err = current.checkConnection(active.header)
	current.mu.Unlock()
	if err != nil {
		return err
	}
	if err := stream.SendHeader(metadata.Pairs(mailboxBoundMetadata, "1")); err != nil {
		return err
	}
	var samples uint64
	for {
		batch, err := s.mailbox.FetchSome(ctx, FetchSomeRequest{Header: active.header, Max: downlinkBatchMessages})
		if err != nil {
			return err
		}
		for first := 0; first < len(batch.Messages); {
			response := &msgqpb.DownlinkResponse{}
			bytes := 0
			for first < len(batch.Messages) {
				message := batch.Messages[first]
				if len(response.Messages) > 0 && bytes+len(message.Payload) > downlinkBatchBytes {
					break
				}
				response.Messages = append(response.Messages, fetchResultToProto(message))
				bytes += len(message.Payload)
				first++
			}
			samples++
			if samples&63 == 0 {
				started := time.Now()
				err = stream.Send(response)
				txmetrics.RecordMailboxSend(time.Since(started))
			} else {
				err = stream.Send(response)
			}
			if err != nil {
				return err
			}
		}
	}
}
